package reconcile

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// crawlFixture is a crawl of 30 one-file series, each in its own group, whose
// Shoko passes every request through intercept before it answers.
type crawlFixture struct {
	engine *Engine
	root   string

	mu       sync.Mutex
	requests map[string]int
	running  int
	peak     int
}

const crawlFixtureSeries = 30

func newCrawlFixture(t *testing.T, intercept func(w http.ResponseWriter, r *http.Request, path string, nth int) bool) *crawlFixture {
	t.Helper()
	fake := &fakeShoko{
		files:       make(map[int]fakeFile),
		seriesGroup: make(map[int]int),
		episodes:    make(map[int][2]int),
		requests:    make(map[string]int),
	}
	for id := 1; id <= crawlFixtureSeries; id++ {
		fake.files[id] = fakeFile{path: fmt.Sprintf("%d.mkv", id), series: id, episode: id}
		fake.seriesGroup[id] = id
		fake.episodes[id] = [2]int{id, 1}
	}
	f := &crawlFixture{requests: make(map[string]int)}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/v3")
		f.mu.Lock()
		f.requests[path]++
		nth := f.requests[path]
		f.running++
		f.peak = max(f.peak, f.running)
		f.mu.Unlock()
		defer func() {
			f.mu.Lock()
			f.running--
			f.mu.Unlock()
		}()
		if intercept(w, r, path, nth) {
			fake.handler(w, r)
		}
	}))
	t.Cleanup(server.Close)
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	source := t.TempDir()
	f.root = filepath.Join(t.TempDir(), "vfs")
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: f.root, AllowedSourceRoots: []string{source}})
	if err != nil {
		t.Fatal(err)
	}
	f.engine, err = New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: source}})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *crawlFixture) count(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[path]
}

// total counts the requests under a prefix.
func (f *crawlFixture) total(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for path, count := range f.requests {
		if strings.HasPrefix(path, prefix) {
			n += count
		}
	}
	return n
}

// complete runs one step without a budget, which must finish the crawl.
func (f *crawlFixture) complete(t *testing.T) {
	t.Helper()
	outcome, err := f.engine.Step(context.Background(), 0)
	if err != nil || !outcome.Complete || len(outcome.Plan.Entries) != crawlFixtureSeries {
		t.Fatalf("crawl complete = %v with %d entries, err = %v", outcome.Complete, len(outcome.Plan.Entries), err)
	}
}

// cutReply sends half of a reply and closes the connection.
func cutReply(w http.ResponseWriter) {
	w.Header().Set("Content-Length", "20")
	_, _ = w.Write([]byte(`{"ids":{"i`))
	_ = http.NewResponseController(w).Flush()
	panic(http.ErrAbortHandler)
}

func TestUpdatesSurviveDroppedConnections(t *testing.T) {
	drop := false
	seen := make(map[string]int) // how often a path was read since drop was set
	var mu sync.Mutex
	f := newCrawlFixture(t, func(w http.ResponseWriter, r *http.Request, path string, nth int) bool {
		mu.Lock()
		defer mu.Unlock()
		if !drop {
			return true
		}
		if seen[path]++; seen[path] == 1 {
			cutReply(w)
		}
		return true
	})
	f.complete(t)
	drops := func() {
		mu.Lock()
		defer mu.Unlock()
		drop, seen = true, make(map[string]int)
	}
	drops()
	if _, err := f.engine.Apply(context.Background(), Changes{Files: []int{1}, Series: []int{2}, Groups: []int{3}}); err != nil {
		t.Errorf("Apply = %v", err)
	}
	drops()
	if _, err := f.engine.Sweep(context.Background()); err != nil {
		t.Errorf("Sweep = %v", err)
	}
}

func TestStepSurvivesDroppedConnections(t *testing.T) {
	f := newCrawlFixture(t, func(w http.ResponseWriter, r *http.Request, path string, nth int) bool {
		if nth == 1 { // every request loses its connection once, half-way
			cutReply(w)
		}
		return true
	})
	f.complete(t)
}

// One slow reply must hold up only its own worker.
func TestStepKeepsFetchingBesideASlowReply(t *testing.T) {
	var f *crawlFixture
	f = newCrawlFixture(t, func(w http.ResponseWriter, r *http.Request, path string, nth int) bool {
		prefix, rest := "", 0
		switch path {
		case "/Series/1": // one of two requests for each series
			prefix, rest = "/Series/", 2*(crawlFixtureSeries-1)+1
		case "/Group/1":
			prefix, rest = "/Group/", 2*(crawlFixtureSeries-1)+1
		default:
			return true
		}
		// Answer only once every other series, or group, has been read.
		for deadline := time.Now().Add(3 * time.Second); f.total(prefix) < rest; time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Errorf("%s held up the others: %d requests, want %d", path, f.total(prefix), rest)
				return true
			}
		}
		return true
	})
	f.complete(t)
	if f.peak > defaultConcurrency {
		t.Errorf("%d requests at once, want at most %d", f.peak, defaultConcurrency)
	}
}

// A failed lookup ends the step, but the ones beside it are recorded.
func TestStepRecordsLookupsBesideAFailedOne(t *testing.T) {
	for _, kind := range []string{"/Series/", "/Group/"} {
		t.Run(strings.Trim(kind, "/"), func(t *testing.T) {
			failed := make(chan struct{})
			f := newCrawlFixture(t, func(w http.ResponseWriter, r *http.Request, path string, nth int) bool {
				if path == kind+"3" && nth == 1 {
					defer close(failed)
					http.Error(w, "broken", http.StatusInternalServerError)
					return false
				}
				if strings.HasPrefix(path, kind) {
					<-failed
				}
				return true
			})
			if _, err := f.engine.Step(context.Background(), 0); err == nil || !strings.Contains(err.Error(), "broken") {
				t.Fatalf("step = %v, want the failed lookup's error", err)
			}
			state, err := loadState(vfs.CrawlStatePath(f.root))
			if err != nil {
				t.Fatal(err)
			}
			done := state.SeriesDone
			if kind == "/Group/" {
				done = state.GroupDone
			}
			for id := 1; id <= defaultConcurrency; id++ {
				if done[id] != (id != 3) {
					t.Errorf("%s%d recorded = %v", kind, id, done[id])
				}
			}
			f.complete(t)
			for id := 1; id <= crawlFixtureSeries; id++ {
				want := 1
				if id == 3 {
					want = 2
				}
				if got := f.count(fmt.Sprint(kind, id)); got != want {
					t.Errorf("%s%d was read %d times, want %d", kind, id, got, want)
				}
			}
		})
	}
}

// The end of the budget keeps what was read before it.
func TestStepKeepsLookupsWhenTheBudgetEnds(t *testing.T) {
	f := newCrawlFixture(t, func(w http.ResponseWriter, r *http.Request, path string, nth int) bool {
		if path == "/Series/20" && nth == 1 {
			<-r.Context().Done()
			return false
		}
		return true
	})
	outcome, err := f.engine.Step(context.Background(), time.Second)
	if err != nil || outcome.Complete || outcome.SeriesFetched != crawlFixtureSeries-1 {
		t.Fatalf("step = %+v, %v, want every series but the one that hangs", outcome, err)
	}
	f.complete(t)
	for id := 1; id <= crawlFixtureSeries; id++ {
		if got := f.count(fmt.Sprintf("/Series/%d/Episode", id)); got != 1 {
			t.Errorf("series %d's episodes were read %d times, want 1", id, got)
		}
	}
}

// Lookups pause for the regular state saves, so a killed crawl resumes.
func TestStepSavesStateBetweenLookups(t *testing.T) {
	old := stateSaveInterval
	stateSaveInterval = 0
	defer func() { stateSaveInterval = old }()
	var f *crawlFixture
	saved := make(chan int, 1)
	f = newCrawlFixture(t, func(w http.ResponseWriter, r *http.Request, path string, nth int) bool {
		if path == fmt.Sprintf("/Series/%d", crawlFixtureSeries) {
			state, err := loadState(vfs.CrawlStatePath(f.root))
			if err != nil || state == nil {
				t.Errorf("state during the crawl = %v, %v", state, err)
				saved <- 0
				return true
			}
			saved <- countDone(state.SeriesDone)
		}
		return true
	})
	f.complete(t)
	if got := <-saved; got < crawlFixtureSeries-defaultConcurrency {
		t.Fatalf("%d series saved when the last was read, want at least %d", got, crawlFixtureSeries-defaultConcurrency)
	}
}
