// Package imagestore copies Shoko images into an S3-compatible bucket and hands
// out presigned links to them. Silo only downloads artwork from public
// addresses, so a Shoko server on a private network cannot be fetched
// directly; a bucket with a public endpoint can.
package imagestore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// LinkLifetime is how long a presigned link stays valid. Silo caches an image
// as soon as it resolves the link, and resolves stored paths again when it
// needs them, so a week, the longest S3 allows, is plenty.
const LinkLifetime = 7 * 24 * time.Hour

// The bucket is listed in steps of listStep keys, the most S3 returns at once.
// The first freeListSteps run right away. After that a step is only worth its
// cost while images are still being checked one by one, so each takes
// checksPerListStep more checks. maxListSteps bounds the memory a very large
// bucket can take.
const (
	listStep          = 1000
	freeListSteps     = 5
	checksPerListStep = 10
	maxListSteps      = 100
	listStepRequests  = 10
	listStepTimeout   = time.Minute
)

// copyTimeout bounds one copy, which goes on when its callers have given up.
const copyTimeout = 2 * time.Minute

// Config names the bucket. Objects are written with path-style addressing,
// which Garage, MinIO and AWS all accept.
type Config struct {
	Endpoint        string
	Region          string
	Bucket          string
	Prefix          string
	AccessKeyID     string
	SecretAccessKey string
}

// Source downloads one image from Shoko.
type Source func(ctx context.Context, imageID string) ([]byte, string, error)

// Store copies each image once and remembers which ones the bucket holds.
type Store struct {
	client *minio.Client
	bucket string
	prefix string
	source Source

	// background ends when the store is closed.
	background context.Context
	stop       context.CancelFunc

	mu      sync.Mutex
	present map[string]bool
	pending map[string]*upload
	// checks counts the images looked up one by one. listing is set while the
	// bucket is being listed, and listed once there is nothing more to list or
	// listing failed. listSteps counts the steps started, and listedTo, used
	// only by the running step, is the last key seen.
	checks    int
	listing   bool
	listed    bool
	listSteps int
	listedTo  string
}

type upload struct {
	done chan struct{}
	err  error
}

func New(cfg Config, source Source) (*Store, error) {
	if source == nil {
		return nil, errors.New("imagestore: image source is required")
	}
	endpoint, err := url.Parse(strings.TrimSpace(cfg.Endpoint))
	if err != nil || endpoint.Host == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") {
		return nil, errors.New("imagestore: endpoint must be an http or https URL")
	}
	if endpoint.Path != "" && endpoint.Path != "/" {
		return nil, errors.New("imagestore: endpoint must not have a path")
	}
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("imagestore: bucket is required")
	}
	region := strings.TrimSpace(cfg.Region)
	if region == "" {
		region = "us-east-1"
	}
	options := &minio.Options{
		Creds:        credentials.NewStaticV4(strings.TrimSpace(cfg.AccessKeyID), strings.TrimSpace(cfg.SecretAccessKey), ""),
		Secure:       endpoint.Scheme == "https",
		Region:       region,
		BucketLookup: minio.BucketLookupPath,
		// Silo waits on image resolution, so a failing bucket must not hold it
		// up with long retries; Silo asks again later.
		MaxRetries: 1,
	}
	client, err := minio.New(endpoint.Host, options)
	if err != nil {
		return nil, fmt.Errorf("imagestore: %w", err)
	}
	background, stop := context.WithCancel(context.Background())
	return &Store{
		client:     client,
		bucket:     strings.TrimSpace(cfg.Bucket),
		prefix:     strings.Trim(strings.TrimSpace(cfg.Prefix), "/"),
		source:     source,
		background: background,
		stop:       stop,
		present:    make(map[string]bool),
		pending:    make(map[string]*upload),
	}, nil
}

// Close stops listing the bucket. Calls to URL still work.
func (s *Store) Close() {
	s.stop()
}

// Check confirms the bucket exists and the key can reach it.
func (s *Store) Check(ctx context.Context) error {
	exists, err := s.client.BucketExists(ctx, s.bucket)
	if err != nil {
		return fmt.Errorf("imagestore: cannot reach bucket %q: %w", s.bucket, err)
	}
	if !exists {
		return fmt.Errorf("imagestore: bucket %q does not exist", s.bucket)
	}
	return nil
}

// URL copies the image into the bucket if it is not there yet and returns a
// presigned link to it.
func (s *Store) URL(ctx context.Context, imageID string) (string, error) {
	key := s.key(imageID)
	if err := s.ensure(ctx, key, imageID); err != nil {
		return "", err
	}
	link, err := s.client.PresignedGetObject(ctx, s.bucket, key, LinkLifetime, nil)
	if err != nil {
		return "", fmt.Errorf("imagestore: presign %s: %w", key, err)
	}
	return link.String(), nil
}

func (s *Store) key(imageID string) string {
	key := "shoko/" + imageID
	if s.prefix != "" {
		key = s.prefix + "/" + key
	}
	return key
}

// nextListStep reports whether the bucket should be listed further now, and
// counts the step if so. The caller holds s.mu.
func (s *Store) nextListStep() bool {
	if s.listed || s.listSteps >= min(maxListSteps, freeListSteps+s.checks/checksPerListStep) {
		return false
	}
	s.listSteps++
	return true
}

// list remembers images the bucket already holds, so that after a restart they
// need not be checked one by one. Like that check, it only looks at whether
// the object exists. If the bucket cannot be listed, images are checked one by
// one as before.
func (s *Store) list() {
	for {
		more := s.listStep()
		s.mu.Lock()
		s.listed = !more
		if !s.nextListStep() {
			s.listing = false
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
	}
}

// listStep lists up to listStep keys after the last one seen, and reports
// whether there may be more.
func (s *Store) listStep() bool {
	ctx, cancel := context.WithTimeout(s.background, listStepTimeout)
	defer cancel()
	// The client follows empty pages by itself, without end if the server
	// keeps sending them, so the requests of a step are bounded here.
	requests := 0
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GetConn: func(string) {
		if requests++; requests > listStepRequests {
			cancel()
		}
	}})
	prefix := s.key("")
	keys := 0
	for object := range s.client.ListObjectsIter(ctx, s.bucket, minio.ListObjectsOptions{
		Prefix: prefix, Recursive: true, StartAfter: s.listedTo, MaxKeys: listStep,
	}) {
		// Keys come in order, so one that is not after the last means the
		// server is repeating itself.
		if object.Err != nil || !strings.HasPrefix(object.Key, prefix) || object.Key <= s.listedTo {
			return false
		}
		s.listedTo = object.Key
		s.mu.Lock()
		s.present[object.Key] = true
		s.mu.Unlock()
		if keys++; keys == listStep {
			return true
		}
	}
	return false
}

// ensure uploads key once. Concurrent requests for the same image wait for the
// first upload instead of starting their own.
func (s *Store) ensure(ctx context.Context, key, imageID string) error {
	s.mu.Lock()
	if s.present[key] {
		s.mu.Unlock()
		return nil
	}
	current, running := s.pending[key]
	if !running {
		// A canceled batch still asks for its remaining images.
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return err
		}
		current = &upload{done: make(chan struct{})}
		s.pending[key] = current
		s.checks++
		if !s.listing && s.nextListStep() {
			s.listing = true
			go s.list()
		}
		// The shared upload must not end because the first caller gave up.
		go s.upload(context.WithoutCancel(ctx), current, key, imageID)
	}
	s.mu.Unlock()
	select {
	case <-current.done:
		return current.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) upload(ctx context.Context, current *upload, key, imageID string) {
	ctx, cancel := context.WithTimeout(ctx, copyTimeout)
	defer cancel()
	current.err = s.copy(ctx, key, imageID)
	s.mu.Lock()
	delete(s.pending, key)
	if current.err == nil {
		s.present[key] = true
	}
	s.mu.Unlock()
	close(current.done)
}

func (s *Store) copy(ctx context.Context, key, imageID string) error {
	if _, err := s.client.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{}); err == nil {
		return nil
	} else if minio.ToErrorResponse(err).Code != "NoSuchKey" && minio.ToErrorResponse(err).StatusCode != http.StatusNotFound {
		return fmt.Errorf("imagestore: check %s: %w", key, err)
	}
	data, contentType, err := s.source(ctx, imageID)
	if err != nil {
		return err
	}
	_, err = s.client.PutObject(ctx, s.bucket, key, bytes.NewReader(data), int64(len(data)), minio.PutObjectOptions{
		ContentType:  contentType,
		CacheControl: "public, max-age=86400",
	})
	if err != nil {
		return fmt.Errorf("imagestore: upload %s: %w", key, err)
	}
	return nil
}
