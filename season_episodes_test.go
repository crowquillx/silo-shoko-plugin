package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// seasonShoko is a fake Shoko with one group, number 5, and one file for each
// series in it.
type seasonShoko struct {
	mu       sync.Mutex
	members  []int         // the group's series, in Shoko's order
	episodes map[int][]any // series -> its episode types and numbers, in pairs
	status   map[int]int   // series -> an error status for its episodes
	read     []string      // the series whose episodes were asked for
	listed   int           // how often the group's series were asked for
}

func (f *seasonShoko) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	series := func(id int) string {
		return fmt.Sprintf(`{"ids":{"id":%d,"parentGroup":5},"name":"Series %d","aniDB":{"type":"TV"}}`, id, id)
	}
	var list []string
	switch path := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v3/"), "/"); {
	case r.URL.Path == "/api/v3/ManagedFolder":
		fmt.Fprint(w, `[{"id":1,"name":"a","path":"/x"}]`)
	case r.URL.Path == "/api/v3/ManagedFolder/1/File":
		for _, id := range f.members {
			list = append(list, fmt.Sprintf(`{"id":%d,"locations":[{"managedFolderId":1,"relativePath":"%d.mkv","isAccessible":true}],"seriesIds":[{"seriesId":{"id":%d},"episodeIds":[{"id":%d}]}]}`, id, id, id, id*100))
		}
		fmt.Fprintf(w, `{"total":%d,"list":[%s]}`, len(list), strings.Join(list, ","))
	case r.URL.Path == "/api/v3/Group/5":
		fmt.Fprint(w, `{"ids":{"id":5},"name":"Show"}`)
	case r.URL.Path == "/api/v3/Group/5/Series":
		f.listed++
		for _, id := range f.members {
			list = append(list, series(id))
		}
		fmt.Fprintf(w, `[%s]`, strings.Join(list, ","))
	case path[0] == "Series" && len(path) == 2:
		id, _ := strconv.Atoi(path[1])
		fmt.Fprint(w, series(id))
	case path[0] == "Series" && len(path) == 3 && path[2] == "Episode":
		id, _ := strconv.Atoi(path[1])
		f.read = append(f.read, path[1])
		if status := f.status[id]; status != 0 {
			w.WriteHeader(status)
			fmt.Fprint(w, `{"title":"error"}`)
			return
		}
		for i := 0; i < len(f.episodes[id]); i += 2 {
			list = append(list, fmt.Sprintf(`{"ids":{"id":%d,"parentSeries":%d},"name":"Series %d","aniDB":{"type":%q,"episodeNumber":%d}}`, id*100+i/2, id, id, f.episodes[id][i], f.episodes[id][i+1]))
		}
		fmt.Fprintf(w, `{"total":%d,"list":[%s]}`, len(list), strings.Join(list, ","))
	default:
		http.NotFound(w, r)
	}
}

// readBy runs call and returns the series whose episodes it asked Shoko for.
func (f *seasonShoko) readBy(call func()) []string {
	f.mu.Lock()
	f.read = nil
	f.mu.Unlock()
	call()
	f.mu.Lock()
	defer f.mu.Unlock()
	slices.Sort(f.read)
	return f.read
}

// crawledSeasons returns a metadata server whose VFS was built from fake.
func crawledSeasons(t *testing.T, fake *seasonShoko) *metadataServer {
	t.Helper()
	source := t.TempDir()
	for _, id := range fake.members {
		if err := os.WriteFile(filepath.Join(source, strconv.Itoa(id)+".mkv"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: filepath.Join(t.TempDir(), "vfs"), AllowedSourceRoots: []string{source}})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := reconcile.New(reconcile.Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: source}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Step(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if built, ok := engine.GroupMembers(5); !ok || len(built) != len(fake.members) {
		t.Fatalf("the VFS has series %v of the group, want %v", built, fake.members)
	}
	return &metadataServer{runtime: &runtimeServer{client: client, reconciler: reconciler, engine: engine}}
}

// A season is numbered by the group the VFS was built with, and only the
// series that owns it is read, whatever happened to the group since.
func TestNumberedSeasonReadsOnlyItsOwnSeries(t *testing.T) {
	fake := &seasonShoko{
		members: []int{10, 20, 30, 40, 50},
		episodes: map[int][]any{
			10: {"Episode", 1, "Special", 1},
			20: {"Episode", 1, "Episode", 2, "Credits", 1},
			30: {"Special", 1, "Special", 2},
			40: {"Episode", 1},
			50: {"Episode", 1, "Episode", 3},
			60: {"Episode", 1, "Special", 1},
		},
	}
	metadata := crawledSeasons(t, fake)

	// Since the crawl, the series were reordered, series 60 joined, series 10
	// was removed, series 40 was hidden, and series 20 gained an episode.
	fake.mu.Lock()
	fake.members = []int{60, 50, 30, 20}
	fake.status = map[int]int{10: http.StatusNotFound, 40: http.StatusForbidden}
	fake.episodes[20] = append(fake.episodes[20], "Episode", 3)
	fake.listed = 0
	fake.mu.Unlock()

	every := []string{"10", "20", "30", "40", "50"}
	for _, tt := range []struct {
		season   int32
		episodes []string
		read     []string
	}{
		{0, []string{"Series 20 S00E1401", "Series 30 S00E2001", "Series 30 S00E2002"}, every},
		{1, nil, []string{"10"}},
		{2, []string{"Series 20 S02E1", "Series 20 S02E2", "Series 20 S02E3"}, []string{"20"}},
		{3, nil, []string{"30"}}, // only specials
		{4, nil, []string{"40"}},
		{5, []string{"Series 50 S05E1", "Series 50 S05E3"}, []string{"50"}},
		{6, nil, nil},
		{-1, nil, nil},
	} {
		t.Run(fmt.Sprintf("season %d", tt.season), func(t *testing.T) {
			var got []string
			read := fake.readBy(func() {
				response, err := metadata.GetEpisodes(context.Background(), &pluginv1.GetEpisodesRequest{SeriesProviderId: "group:5", SeasonNumber: tt.season})
				if err != nil {
					t.Fatal(err)
				}
				for _, episode := range response.GetEpisodes() {
					got = append(got, fmt.Sprintf("%s S%02dE%d", episode.GetTitle(), episode.GetSeasonNumber(), episode.GetEpisodeNumber()))
				}
			})
			if !reflect.DeepEqual(got, tt.episodes) {
				t.Errorf("episodes = %v, want %v", got, tt.episodes)
			}
			if !slices.Equal(read, tt.read) {
				t.Errorf("read the episodes of series %v, want %v", read, tt.read)
			}
		})
	}

	// Shoko can only describe all the group's series in full, which is slow for
	// a large group, and Silo asks for the episodes of each season separately.
	fake.mu.Lock()
	if fake.listed != 0 {
		t.Errorf("listed the group's series %d times to read episodes, want 0", fake.listed)
	}
	fake.mu.Unlock()

	var seasons []int32
	read := fake.readBy(func() {
		response, err := metadata.GetSeasons(context.Background(), &pluginv1.GetSeasonsRequest{SeriesProviderId: "group:5"})
		if err != nil {
			t.Fatal(err)
		}
		for _, season := range response.GetSeasons() {
			seasons = append(seasons, season.GetSeasonNumber())
		}
	})
	if !slices.Equal(seasons, []int32{1, 2, 3, 4, 5, 0}) || !slices.Equal(read, every) {
		t.Errorf("seasons = %v from series %v, want 1 to 5 and 0 from all of them", seasons, read)
	}
}

// A series Shoko fails on costs the show its own season and what needs every
// series, but no other season.
func TestFailedSeriesFailsOnlyWhatNeedsIt(t *testing.T) {
	fake := &seasonShoko{
		members:  []int{10, 20, 30},
		episodes: map[int][]any{10: {"Episode", 1, "Special", 1}, 20: {"Episode", 1}, 30: {"Episode", 1}},
	}
	metadata := crawledSeasons(t, fake)
	fake.mu.Lock()
	fake.status = map[int]int{20: http.StatusServiceUnavailable}
	fake.mu.Unlock()

	failed := func(err error) bool {
		var httpErr *shoko.HTTPError
		return errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusServiceUnavailable && httpErr.Endpoint == "/Series/20/Episode"
	}
	for season, fails := range []bool{true, false, true, false} {
		response, err := metadata.GetEpisodes(context.Background(), &pluginv1.GetEpisodesRequest{SeriesProviderId: "group:5", SeasonNumber: int32(season)})
		if fails && !failed(err) {
			t.Errorf("season %d error = %v, want series 20's", season, err)
		}
		if !fails && (err != nil || len(response.GetEpisodes()) != 1) {
			t.Errorf("season %d = %v, %v, want its episode", season, response, err)
		}
	}
	if _, err := metadata.GetSeasons(context.Background(), &pluginv1.GetSeasonsRequest{SeriesProviderId: "group:5"}); !failed(err) {
		t.Errorf("GetSeasons error = %v, want series 20's", err)
	}
}

// The clock in these tests is synctest's, which also fails a test that leaves a
// goroutine blocked.
func TestGroupEpisodesReadsAFewSeriesAtATime(t *testing.T) {
	members := make([]shoko.Series, 100)
	for i := range members {
		members[i].IDs.ID = i + 1
	}
	// reader answers after 300 ms, or stops when ctx ends as a request does.
	reader := func(running, peak, started *atomic.Int64, fail func(id int) (time.Duration, error)) func(context.Context, int) ([]shoko.Episode, error) {
		return func(ctx context.Context, id int) ([]shoko.Episode, error) {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			started.Add(1)
			now := running.Add(1)
			defer running.Add(-1)
			for old := peak.Load(); now > old && !peak.CompareAndSwap(old, now); old = peak.Load() {
			}
			delay, err := fail(id)
			select {
			case <-time.After(delay):
				return []shoko.Episode{{IDs: shoko.IDs{ID: id}}}, err
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}

	t.Run("all succeed", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var running, peak, started atomic.Int64
			begin := time.Now()
			episodes, err := groupEpisodes(t.Context(), reader(&running, &peak, &started, func(int) (time.Duration, error) { return 300 * time.Millisecond, nil }), members)
			if err != nil || len(episodes) != 100 || episodes[73][0].IDs.ID != 73 {
				t.Fatalf("%d series, %v", len(episodes), err)
			}
			if peak.Load() != detailConcurrency || started.Load() != 100 {
				t.Errorf("%d requests, up to %d at once, want 100 and %d", started.Load(), peak.Load(), detailConcurrency)
			}
			// 100 series, 8 at a time, are 13 rounds.
			if took := time.Since(begin); took != 13*300*time.Millisecond {
				t.Errorf("took %v", took)
			}
		})
	})

	t.Run("two fail", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var running, peak, started atomic.Int64
			first, second := errors.New("series 2"), errors.New("series 5")
			begin := time.Now()
			_, err := groupEpisodes(t.Context(), reader(&running, &peak, &started, func(id int) (time.Duration, error) {
				switch id {
				case 2:
					return 200 * time.Millisecond, first
				case 5:
					return time.Millisecond, second
				}
				return time.Minute, nil
			}), members[1:])
			// Series 5 fails sooner, but the error is the first member's.
			if err != first {
				t.Errorf("error = %v, want %v", err, first)
			}
			// The eight at the start, and one for each that finished.
			if took := time.Since(begin); took != 200*time.Millisecond || running.Load() != 0 || started.Load() > detailConcurrency+2 {
				t.Errorf("returned after %v with %d of %d requests running", took, running.Load(), started.Load())
			}
		})
	})

	t.Run("canceled", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var running, peak, started atomic.Int64
			ctx, cancel := context.WithTimeout(t.Context(), 450*time.Millisecond)
			defer cancel()
			begin := time.Now()
			_, err := groupEpisodes(ctx, reader(&running, &peak, &started, func(int) (time.Duration, error) { return 300 * time.Millisecond, nil }), members)
			if err != context.DeadlineExceeded {
				t.Errorf("error = %v", err)
			}
			if took := time.Since(begin); took != 450*time.Millisecond || running.Load() != 0 || started.Load() != 2*detailConcurrency {
				t.Errorf("returned after %v with %d of %d requests running", took, running.Load(), started.Load())
			}
		})
	})
}
