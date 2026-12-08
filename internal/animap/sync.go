package animap

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultBaseURL and DefaultRepo name where animap is released.
	DefaultBaseURL = "https://github.com"
	DefaultRepo    = "cplieger/animap"
	// DefaultInterval is how often the latest release is checked, and
	// DefaultRetryInterval how soon a failed check is tried again.
	DefaultInterval      = 24 * time.Hour
	DefaultRetryInterval = time.Hour
	// DefaultMinAnime is the fewest anime rows a release must have. A release
	// has about 16,000; far fewer means a broken build, not a smaller map.
	DefaultMinAnime = 5000
	// maxDocumentBytes caps a download. animap refuses to build a file over
	// 32 MiB.
	maxDocumentBytes = 32 << 20
	fileName         = "animap.json"
)

var tagPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$`)

// Status is how the mapping is kept up to date, for the plugin's reports.
type Status struct {
	Enabled bool
	// Tag is the release the mapping in use came from, empty when there is
	// none, GeneratedAt when animap built it and Anime its anime rows.
	Tag         string
	GeneratedAt time.Time
	Anime       int
	// FetchedAt is when that release was downloaded, CheckedAt when the
	// latest release was last compared with it.
	FetchedAt time.Time
	CheckedAt time.Time
	// LastError is why the last check, download or save failed, and is empty
	// once one succeeds.
	LastError   string
	LastErrorAt time.Time
}

// Report describes the status for a task output or status file.
func (s Status) Report(now time.Time) map[string]any {
	at := func(value time.Time) any {
		if value.IsZero() {
			return nil
		}
		return value.UTC().Format(time.RFC3339)
	}
	report := map[string]any{
		"enabled":       s.Enabled,
		"tag":           s.Tag,
		"generated_at":  at(s.GeneratedAt),
		"anime":         s.Anime,
		"fetched_at":    at(s.FetchedAt),
		"checked_at":    at(s.CheckedAt),
		"last_error":    s.LastError,
		"last_error_at": at(s.LastErrorAt),
	}
	if !s.GeneratedAt.IsZero() {
		report["age_days"] = int(now.Sub(s.GeneratedAt).Hours() / 24)
	}
	return report
}

// savedState is what is kept beside the saved copy of the file.
type savedState struct {
	Tag         string    `json:"tag"`
	SHA256      string    `json:"sha256"`
	GeneratedAt time.Time `json:"generated_at,omitzero"`
	Anime       int       `json:"anime"`
	FetchedAt   time.Time `json:"fetched_at,omitzero"`
	CheckedAt   time.Time `json:"checked_at,omitzero"`
	LastError   string    `json:"last_error,omitempty"`
	LastErrorAt time.Time `json:"last_error_at,omitzero"`
}

// Syncer keeps an Index of the latest animap release. It checks the latest
// release's tag when it starts and every Interval after, downloads a new
// release with its SHA-256 sidecar, checks both, and saves the last good copy
// so a restart or a failed download keeps the mapping. Its zero value holds
// no mapping and never syncs; NewSyncer gives one that does.
type Syncer struct {
	BaseURL       string
	Repo          string
	HTTP          *http.Client
	Interval      time.Duration
	RetryInterval time.Duration
	MinAnime      int
	Logf          func(format string, args ...any)
	Now           func() time.Time

	mu        sync.Mutex
	index     *Index
	status    Status
	sha       string
	dataPath  string
	statePath string
	cancel    context.CancelFunc
}

// NewSyncer returns a Syncer for animap's GitHub releases.
func NewSyncer() *Syncer {
	return &Syncer{
		BaseURL:       DefaultBaseURL,
		Repo:          DefaultRepo,
		Interval:      DefaultInterval,
		RetryInterval: DefaultRetryInterval,
		MinAnime:      DefaultMinAnime,
	}
}

// Index returns the mapping in use, or nil when there is none or the syncer
// is turned off.
func (s *Syncer) Index() *Index {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.status.Enabled {
		return nil
	}
	return s.index
}

// Status returns how the mapping is kept up to date.
func (s *Syncer) Status() Status {
	if s == nil {
		return Status{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// Install puts index in use as release tag, as a download does. Tests use it
// to give the plugin a mapping without a network.
func (s *Syncer) Install(index *Index, tag string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.index = index
	s.status.Enabled = true
	s.status.Tag = tag
	s.status.Anime = index.Anime()
	s.status.GeneratedAt = index.GeneratedAt
}

// Configure turns syncing on or off and names where the last good copy and
// its state are kept. Syncing starts at once when it is turned on or the
// paths change, and stops when it is turned off; the mapping it holds is then
// no longer offered. Empty paths keep the mapping in memory only.
func (s *Syncer) Configure(enabled bool, dataPath, statePath string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status.Enabled = enabled
	if !enabled {
		s.stopLocked()
		return
	}
	if s.cancel != nil && s.dataPath == dataPath && s.statePath == statePath {
		return
	}
	s.stopLocked()
	s.dataPath, s.statePath = dataPath, statePath
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	go s.run(ctx)
}

// Stop stops syncing.
func (s *Syncer) Stop() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stopLocked()
}

func (s *Syncer) stopLocked() {
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
}

func (s *Syncer) run(ctx context.Context) {
	if err := s.load(); err != nil {
		s.logf("shokoanime: animap: not using the saved copy: %v", err)
	}
	for {
		wait := s.Interval
		if err := s.Check(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			s.logf("shokoanime: animap: %v", err)
			wait = s.RetryInterval
		}
		if wait <= 0 {
			wait = DefaultInterval
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *Syncer) logf(format string, args ...any) {
	if s.Logf != nil {
		s.Logf(format, args...)
	}
}

func (s *Syncer) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// load reads the saved copy when no mapping is held, and checks it against
// the SHA-256 saved with it.
func (s *Syncer) load() error {
	s.mu.Lock()
	dataPath, statePath, held := s.dataPath, s.statePath, s.index != nil
	s.mu.Unlock()
	if dataPath == "" || statePath == "" {
		return nil
	}
	stateData, err := os.ReadFile(statePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var saved savedState
	if err := json.Unmarshal(stateData, &saved); err != nil {
		return fmt.Errorf("read %s: %w", filepath.Base(statePath), err)
	}
	s.mu.Lock()
	// The saved times say when the copy was fetched and checked, and the
	// saved error why the last attempt failed, which a restart keeps.
	if !held || s.status.Tag == saved.Tag {
		s.status.FetchedAt, s.status.CheckedAt = saved.FetchedAt, saved.CheckedAt
		if s.status.LastError == "" {
			s.status.LastError, s.status.LastErrorAt = saved.LastError, saved.LastErrorAt
		}
	}
	s.mu.Unlock()
	if held || saved.Tag == "" {
		return nil
	}
	data, err := os.ReadFile(dataPath)
	if err != nil {
		return err
	}
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != saved.SHA256 {
		return fmt.Errorf("%s does not match its saved SHA-256", filepath.Base(dataPath))
	}
	index, err := Parse(bytes.NewReader(data))
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.index == nil {
		s.index, s.sha = index, saved.SHA256
		s.status.Tag, s.status.Anime, s.status.GeneratedAt = saved.Tag, index.Anime(), index.GeneratedAt
	}
	s.logf("shokoanime: animap: using saved release %s (%d anime, built %s)", saved.Tag, index.Anime(), index.GeneratedAt.Format(time.DateOnly))
	return nil
}

// Check compares the latest release's tag with the one in use, and downloads
// the release when it is newer or the saved copy is not that release. On a
// failure the mapping in use is kept and the error is reported in Status.
func (s *Syncer) Check(ctx context.Context) error {
	err := s.check(ctx)
	if ctx.Err() != nil {
		return err
	}
	s.mu.Lock()
	now := s.now()
	if err != nil {
		s.status.LastError, s.status.LastErrorAt = err.Error(), now
	} else {
		s.status.LastError, s.status.LastErrorAt = "", time.Time{}
		s.status.CheckedAt = now
	}
	state := s.savedStateLocked()
	statePath := s.statePath
	s.mu.Unlock()
	if statePath != "" {
		if saveErr := writeFileAtomic(statePath, state); saveErr != nil && err == nil {
			err = fmt.Errorf("save state: %w", saveErr)
			s.mu.Lock()
			s.status.LastError, s.status.LastErrorAt = err.Error(), now
			s.mu.Unlock()
		}
	}
	return err
}

func (s *Syncer) savedStateLocked() []byte {
	state := savedState{
		Tag:         s.status.Tag,
		SHA256:      s.sha,
		GeneratedAt: s.status.GeneratedAt.UTC(),
		Anime:       s.status.Anime,
		FetchedAt:   s.status.FetchedAt.UTC(),
		CheckedAt:   s.status.CheckedAt.UTC(),
		LastError:   s.status.LastError,
		LastErrorAt: s.status.LastErrorAt.UTC(),
	}
	data, _ := json.MarshalIndent(state, "", "  ")
	return append(data, '\n')
}

func (s *Syncer) check(ctx context.Context) error {
	tag, err := s.latestTag(ctx)
	if err != nil {
		return err
	}
	s.mu.Lock()
	held := s.index != nil && s.status.Tag == tag
	dataPath := s.dataPath
	s.mu.Unlock()
	if held && (dataPath == "" || s.savedCopyIs(tag) || !dirExists(filepath.Dir(dataPath))) {
		// Nothing to save, or nowhere yet to save it, as before the first
		// reconcile makes the VFS root.
		return nil
	}
	sumFile, err := s.get(ctx, s.downloadURL(tag, fileName+".sha256"), 4096)
	if err != nil {
		return fmt.Errorf("download %s.sha256: %w", fileName, err)
	}
	want, err := parseChecksum(sumFile)
	if err != nil {
		return err
	}
	data, err := s.get(ctx, s.downloadURL(tag, fileName), maxDocumentBytes)
	if err != nil {
		return fmt.Errorf("download %s: %w", fileName, err)
	}
	sum := sha256.Sum256(data)
	got := hex.EncodeToString(sum[:])
	if got != want {
		return fmt.Errorf("release %s: %s does not match its SHA-256", tag, fileName)
	}
	index, err := Parse(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("release %s: %w", tag, err)
	}
	if minimum := s.MinAnime; index.Anime() < minimum {
		return fmt.Errorf("release %s: only %d anime, fewer than %d", tag, index.Anime(), minimum)
	}
	s.mu.Lock()
	s.index, s.sha = index, got
	s.status.Tag, s.status.Anime, s.status.GeneratedAt = tag, index.Anime(), index.GeneratedAt
	s.status.FetchedAt = s.now()
	s.mu.Unlock()
	s.logf("shokoanime: animap: using release %s (%d anime, built %s)", tag, index.Anime(), index.GeneratedAt.Format(time.DateOnly))
	if dataPath != "" {
		if err := writeFileAtomic(dataPath, data); err != nil {
			return fmt.Errorf("save %s: %w", fileName, err)
		}
	}
	return nil
}

// savedCopyIs reports whether the saved state names release tag, so the copy
// beside it is that release.
func (s *Syncer) savedCopyIs(tag string) bool {
	s.mu.Lock()
	dataPath, statePath := s.dataPath, s.statePath
	s.mu.Unlock()
	if _, err := os.Stat(dataPath); err != nil {
		return false
	}
	data, err := os.ReadFile(statePath)
	if err != nil {
		return false
	}
	var saved savedState
	return json.Unmarshal(data, &saved) == nil && saved.Tag == tag && saved.SHA256 != ""
}

func (s *Syncer) baseURL() string {
	if s.BaseURL == "" {
		return DefaultBaseURL
	}
	return strings.TrimRight(s.BaseURL, "/")
}

func (s *Syncer) repo() string {
	if s.Repo == "" {
		return DefaultRepo
	}
	return s.Repo
}

func (s *Syncer) downloadURL(tag, name string) string {
	return s.baseURL() + "/" + s.repo() + "/releases/download/" + url.PathEscape(tag) + "/" + name
}

// latestTag reads the tag the latest release redirects to, which costs one
// request and no download.
func (s *Syncer) latestTag(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, s.baseURL()+"/"+s.repo()+"/releases/latest", nil)
	if err != nil {
		return "", err
	}
	client := *s.client()
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	response, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("check the latest release: %w", err)
	}
	_ = response.Body.Close()
	if response.StatusCode < 300 || response.StatusCode >= 400 {
		return "", fmt.Errorf("check the latest release: HTTP %d", response.StatusCode)
	}
	location, err := response.Location()
	if err != nil {
		return "", fmt.Errorf("check the latest release: %w", err)
	}
	dir, tag := path.Split(location.Path)
	if !strings.HasSuffix(dir, "/releases/tag/") || !tagPattern.MatchString(tag) {
		return "", fmt.Errorf("check the latest release: unexpected redirect to %s", location.Path)
	}
	return tag, nil
}

func (s *Syncer) client() *http.Client {
	if s.HTTP != nil {
		return s.HTTP
	}
	return &http.Client{Timeout: 5 * time.Minute, CheckRedirect: s.allowRedirect}
}

// allowRedirect follows a release download only to GitHub's hosts over HTTPS,
// or within the configured base URL's host.
func (s *Syncer) allowRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 5 {
		return errors.New("too many redirects")
	}
	host := req.URL.Hostname()
	if base, err := url.Parse(s.baseURL()); err == nil && req.URL.Host == base.Host && req.URL.Scheme == base.Scheme {
		return nil
	}
	if req.URL.Scheme == "https" && (host == "github.com" || strings.HasSuffix(host, ".githubusercontent.com")) {
		return nil
	}
	return fmt.Errorf("redirect to %s is not allowed", host)
}

func (s *Syncer) get(ctx context.Context, target string, limit int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	response, err := s.client().Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("larger than %d bytes", limit)
	}
	return data, nil
}

// parseChecksum reads a sha256sum line naming animap.json.
func parseChecksum(data []byte) (string, error) {
	fields := strings.Fields(string(data))
	if len(fields) == 0 {
		return "", errors.New("empty SHA-256 sidecar")
	}
	sum := strings.ToLower(fields[0])
	if decoded, err := hex.DecodeString(sum); err != nil || len(decoded) != sha256.Size {
		return "", errors.New("SHA-256 sidecar holds no SHA-256")
	}
	if len(fields) > 1 && strings.TrimPrefix(fields[1], "*") != fileName {
		return "", fmt.Errorf("SHA-256 sidecar names %q, not %s", fields[1], fileName)
	}
	return sum, nil
}

func dirExists(dir string) bool {
	info, err := os.Stat(dir)
	return err == nil && info.IsDir()
}

// writeFileAtomic replaces path with data, so a reader never sees half a file.
func writeFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".shokoanime-animap-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
