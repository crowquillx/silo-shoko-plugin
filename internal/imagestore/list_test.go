package imagestore

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"
)

func testImageID(i int) string { return fmt.Sprintf("%08x-5b4a-4c3d-8e2f-1a0b9c8d7e6f", i) }

func testKey(i int) string { return "silo/shoko/" + testImageID(i) }

func writeList(w http.ResponseWriter, keys []string, next string) {
	fmt.Fprintf(w, `<ListBucketResult><IsTruncated>%t</IsTruncated><NextContinuationToken>%s</NextContinuationToken>`, next != "", next)
	for _, key := range keys {
		fmt.Fprintf(w, `<Contents><Key>%s</Key><LastModified>2026-11-09T00:00:00.000Z</LastModified><ETag>"e"</ETag><Size>1</Size></Contents>`, key)
	}
	fmt.Fprint(w, `</ListBucketResult>`)
}

// newBucketWith returns a bucket that already holds count images and lists
// them as S3 does, and a store that fails the test if it copies one again.
func newBucketWith(t *testing.T, count int) (*fakeS3, *Store) {
	t.Helper()
	s3 := newFakeS3("shoko-images")
	keys := make([]string, count)
	for i := range keys {
		keys[i] = testKey(i)
		s3.objects[keys[i]] = []byte("stored earlier")
	}
	s3.list = func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if query.Get("prefix") != "silo/shoko/" {
			t.Errorf("listed prefix %q", query.Get("prefix"))
		}
		after := max(query.Get("start-after"), query.Get("continuation-token"))
		start, found := slices.BinarySearch(keys, after)
		if found {
			start++
		}
		end, next := min(start+1000, len(keys)), ""
		if end < len(keys) {
			next = keys[end-1]
		}
		writeList(w, keys[start:end], next)
	}
	server := httptest.NewServer(s3)
	t.Cleanup(server.Close)
	store := newStore(t, server, func(context.Context, string) ([]byte, string, error) {
		t.Error("Shoko was asked for an image the bucket already holds")
		return []byte("again"), "image/jpeg", nil
	})
	t.Cleanup(store.Close)
	return s3, store
}

func resolve(t *testing.T, store *Store, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		if _, err := store.URL(context.Background(), testImageID(i)); err != nil {
			t.Fatal(err)
		}
	}
}

func waitForList(t *testing.T, store *Store) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		store.mu.Lock()
		listing := store.listing
		store.mu.Unlock()
		if !listing {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the bucket is still being listed")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStoredImagesAreListedInsteadOfCheckedOneByOne(t *testing.T) {
	s3, store := newBucketWith(t, 2500)
	resolve(t, store, 0, 1)
	waitForList(t, store)
	resolve(t, store, 0, 2500)
	if heads, lists := s3.heads.Load(), s3.lists.Load(); heads != 1 || lists != 3 {
		t.Fatalf("checks = %d, lists = %d, want 1 and 3", heads, lists)
	}
}

// The list belongs to the store, not to the request that started it, and no
// image waits for it.
func TestImagesDoNotWaitForTheList(t *testing.T) {
	s3, store := newBucketWith(t, 100)
	list, release := s3.list, make(chan struct{})
	s3.list = func(w http.ResponseWriter, r *http.Request) {
		<-release
		list(w, r)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if _, err := store.URL(ctx, testImageID(0)); err != nil {
		t.Fatal(err)
	}
	cancel()
	resolve(t, store, 0, 50)
	if heads := s3.heads.Load(); heads != 50 {
		t.Fatalf("checks = %d, want 50 while the list is not there yet", heads)
	}
	close(release)
	waitForList(t, store)
	resolve(t, store, 0, 100)
	if heads, lists := s3.heads.Load(), s3.lists.Load(); heads != 50 || lists != 1 {
		t.Fatalf("checks = %d, lists = %d, want 50 and 1", heads, lists)
	}
}

func TestImagesAreCheckedWhenTheBucketCannotBeListed(t *testing.T) {
	for name, status := range map[string]int{"refused": http.StatusForbidden, "not implemented": http.StatusNotImplemented, "failing": http.StatusInternalServerError} {
		t.Run(name, func(t *testing.T) {
			s3, store := newBucketWith(t, 100)
			s3.list = func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) }
			resolve(t, store, 0, 1)
			waitForList(t, store)
			resolve(t, store, 0, 100)
			if heads, lists := s3.heads.Load(), s3.lists.Load(); heads != 100 || lists != 1 {
				t.Fatalf("checks = %d, lists = %d, want 100 and 1", heads, lists)
			}
		})
	}
}

func TestAListThatFailsHalfwayKeepsWhatItRead(t *testing.T) {
	s3, store := newBucketWith(t, 1100)
	list := s3.list
	s3.list = func(w http.ResponseWriter, r *http.Request) {
		if s3.lists.Load() > 1 {
			fmt.Fprintf(w, `<ListBucketResult><Contents><Key>%s</Key>`, testKey(1000))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}
		list(w, r)
	}
	resolve(t, store, 0, 1)
	waitForList(t, store)
	resolve(t, store, 0, 1100)
	if heads, lists := s3.heads.Load(), s3.lists.Load(); heads != 101 || lists != 2 {
		t.Fatalf("checks = %d, lists = %d, want 101 and 2", heads, lists)
	}
}

// An image missing from the list may have been stored since, so only a check
// decides whether it is copied.
func TestAnImageMissingFromTheListIsStillChecked(t *testing.T) {
	s3, store := newBucketWith(t, 10)
	s3.list = func(w http.ResponseWriter, _ *http.Request) { writeList(w, []string{testKey(1)}, "") }
	resolve(t, store, 0, 1)
	waitForList(t, store)
	resolve(t, store, 0, 10)
	if heads := s3.heads.Load(); heads != 9 {
		t.Fatalf("checks = %d, want 9", heads)
	}
}

func TestAListThatDoesNotAdvanceIsGivenUp(t *testing.T) {
	first := make([]string, 600)
	for i := range first {
		first[i] = testKey(i)
	}
	for name, page := range map[string]struct {
		keys []string
		most int32
	}{
		"same page again":     {first, 2},
		"empty pages forever": {nil, listStepRequests},
		"other prefix":        {[]string{"backups/1"}, 1},
	} {
		t.Run(name, func(t *testing.T) {
			s3, store := newBucketWith(t, 700)
			s3.list = func(w http.ResponseWriter, _ *http.Request) { writeList(w, page.keys, "more") }
			resolve(t, store, 699, 700)
			waitForList(t, store)
			resolve(t, store, 600, 700)
			if heads, lists := s3.heads.Load(), s3.lists.Load(); heads != 100 || lists > page.most {
				t.Fatalf("checks = %d, lists = %d, want 100 and at most %d", heads, lists, page.most)
			}
		})
	}
}

// Listing a bucket that holds far more than is asked for must not cost more
// than it saves.
func TestABigBucketIsOnlyListedAsFarAsImagesAreAskedFor(t *testing.T) {
	s3, store := newBucketWith(t, 12000)
	resolve(t, store, 11999, 12000)
	waitForList(t, store)
	if lists := s3.lists.Load(); lists != freeListSteps {
		t.Fatalf("lists = %d after one image, want %d", lists, freeListSteps)
	}
	resolve(t, store, 11970, 11999)
	waitForList(t, store)
	if lists := s3.lists.Load(); lists != freeListSteps+3 {
		t.Fatalf("lists = %d after 30 images, want %d", lists, freeListSteps+3)
	}

	store.mu.Lock()
	store.checks, store.listSteps = 1_000_000, maxListSteps-1
	store.mu.Unlock()
	resolve(t, store, 11900, 11950)
	waitForList(t, store)
	if lists := s3.lists.Load(); lists != freeListSteps+4 {
		t.Fatalf("lists = %d past the limit, want %d", lists, freeListSteps+4)
	}
}

func TestCloseEndsTheListAndKeepsURLWorking(t *testing.T) {
	s3, store := newBucketWith(t, 10)
	started, ended := make(chan struct{}), make(chan struct{})
	s3.list = func(_ http.ResponseWriter, r *http.Request) {
		close(started)
		<-r.Context().Done()
		close(ended)
	}
	resolve(t, store, 0, 1)
	<-started
	store.Close()
	waitForList(t, store)
	<-ended
	resolve(t, store, 0, 10)
	if heads, lists := s3.heads.Load(), s3.lists.Load(); heads != 10 || lists != 1 {
		t.Fatalf("checks = %d, lists = %d, want 10 and 1", heads, lists)
	}
}
