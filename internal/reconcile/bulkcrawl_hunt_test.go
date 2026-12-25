package reconcile

// Benchmark of the full crawl against Shoko Server 5.3.3's own controllers
// (scripts/shokobench) or, for the episode phase, a fake. Skipped unless
// BULKCRAWL is set. NOT for merging.

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

func benchInt(name string, fallback int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return n
	}
	return fallback
}

func benchEngine(t *testing.T, url string) (*Engine, string) {
	t.Helper()
	dir := t.TempDir()
	source, root := filepath.Join(dir, "source"), filepath.Join(dir, "vfs")
	if err := os.MkdirAll(source, 0o755); err != nil {
		t.Fatal(err)
	}
	client, err := shoko.NewClient(shoko.Config{BaseURL: url, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: root, AllowedSourceRoots: []string{source}})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: source}})
	if err != nil {
		t.Fatal(err)
	}
	return engine, root
}

// crawlToReady runs the crawl's fetch phases through Step. The crawl stops at
// phaseReady because the last step is given less time than a commit needs.
func fetchSeconds(t *testing.T, engine *Engine, root string) (fetch, total float64, saved int64, saves int, outcome Outcome) {
	t.Helper()
	stop, done := make(chan struct{}), make(chan struct{})
	start := time.Now()
	var ready time.Time
	go func() { // counts saves and finds when the state last changed before the commit
		defer close(done)
		var last int64
		for {
			if info, err := os.Lstat(vfs.CrawlStatePath(root)); err == nil && info.ModTime().UnixNano() != last {
				last, ready = info.ModTime().UnixNano(), info.ModTime()
				saves++
				saved += info.Size()
			}
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	var err error
	budget := time.Duration(benchInt("BUDGET_S", 0)) * time.Second
	for steps := 0; !outcome.Complete; steps++ {
		if outcome, err = engine.Step(context.Background(), budget); err != nil {
			t.Fatal(err)
		}
		if steps > 500 {
			t.Fatal("no progress in phase ", outcome.Phase)
		}
	}
	total = time.Since(start).Seconds()
	close(stop)
	<-done
	return ready.Sub(start).Seconds(), total, saved, saves, outcome
}

func vfsDigest(root string) string {
	digest := sha256.New()
	links := 0
	_ = filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err == nil && entry.Type()&os.ModeSymlink != 0 {
			target, _ := os.Readlink(path)
			rel, _ := filepath.Rel(root, path)
			relTarget, _ := filepath.Rel(filepath.Dir(root), target)
			fmt.Fprintln(digest, rel, relTarget)
			links++
		}
		return nil
	})
	return fmt.Sprintf("%d:%x", links, digest.Sum(nil))[:18]
}

func cpuSeconds() float64 {
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e9
}

func getText(url string) string {
	response, err := http.Get(url)
	if err != nil {
		return err.Error()
	}
	defer response.Body.Close()
	data, _ := io.ReadAll(response.Body)
	return string(data)
}

func TestBulkCrawlReal(t *testing.T) {
	if os.Getenv("BULKCRAWL") != "real" {
		t.Skip("run scripts/shokobench")
	}
	url := os.Getenv("SHOKO_URL")
	for range benchInt("REPS", 3) {
		getText(url + "/__reset")
		engine, root := benchEngine(t, url)
		cpu := cpuSeconds()
		fetch, total, saved, saves, outcome := fetchSeconds(t, engine, root)
		cpu = cpuSeconds() - cpu
		var stats struct {
			CPU      float64 `json:"cpu_s"`
			Requests int     `json:"requests"`
			Kinds    map[string]struct {
				N  int
				MB float64
				MS int
			}
		}
		_ = json.Unmarshal([]byte(getText(url+"/__stats")), &stats)
		var kinds []string
		mb := 0.0
		for kind, value := range stats.Kinds {
			kinds = append(kinds, fmt.Sprintf("%s=%d", kind, value.N))
			mb += value.MB
		}
		slices.Sort(kinds)
		fmt.Printf("RESULT %-5s requests=%d fetch=%.2fs total=%.2fs shokoCPU=%.2fs pluginCPU=%.2fs MB=%.1f saves=%d savedMB=%.1f links=%d vfs=%s [%s]\n",
			os.Getenv("LABEL"), stats.Requests, fetch, total, stats.CPU, cpu, mb, saves, float64(saved)/1e6, len(outcome.Result.Actions), vfsDigest(root), strings.Join(kinds, " "))
		if name := os.Getenv("SNAPSHOT_OUT"); name != "" {
			data, _ := os.ReadFile(vfs.SnapshotPath(root))
			_ = os.WriteFile(name, data, 0o600)
		}
	}
}

// TestBulkCrawlEpisodePhase links MISSING episodes to files that no series list
// returns. MODE hidden: their own series does not list them. MODE moved: each is
// in a series of its own that no file names.
func TestBulkCrawlEpisodePhase(t *testing.T) {
	if os.Getenv("BULKCRAWL") != "episodes" {
		t.Skip()
	}
	files, seriesCount, missing := benchInt("FILES", 10000), benchInt("SERIES", 800), benchInt("MISSING", 1000)
	mode, delay := os.Getenv("MODE"), time.Duration(benchInt("DELAY_MS", 0))*time.Millisecond
	perSeries := (files + seriesCount - 1) / seriesCount
	seriesOf := func(episode int) int { return (episode-1)/perSeries + 1 }
	gone := func(episode int) bool {
		return int64(episode)*int64(missing)/int64(files) != int64(episode-1)*int64(missing)/int64(files)
	}
	parentOf := func(episode int) int {
		if mode == "moved" && gone(episode) {
			return 1_000_000 + episode
		}
		return seriesOf(episode)
	}
	episodeJSON := func(id int) string {
		return fmt.Sprintf(`{"IDs":{"ID":%d,"ParentSeries":%d,"AniDB":%d},"Name":"Part %d","IsHidden":%t,"AniDB":{"ID":%d,"Type":"Episode","EpisodeNumber":%d,"Title":"Part %d"}}`, id, parentOf(id), 200000+id, id, mode == "hidden" && gone(id), 200000+id, (id-1)%perSeries+1, id)
	}
	seriesJSON := func(id int) string {
		return fmt.Sprintf(`{"IDs":{"ID":%d,"ParentGroup":%d,"AniDB":%d},"Name":"Show %d","AniDB":{"ID":%d,"Type":"TV","AirDate":"2019-04-05","Title":"Show %d"}}`, id, id, 10000+id, id, 10000+id, id)
	}
	var requests, singles atomic.Int64
	write := func(w http.ResponseWriter, total int, items []string) {
		fmt.Fprintf(w, `{"Total":%d,"List":[%s]}`, total, strings.Join(items, ","))
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		time.Sleep(delay)
		parts := strings.Split(strings.Trim(strings.TrimPrefix(r.URL.Path, "/api/v3"), "/"), "/")
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		id := 0
		if len(parts) > 1 {
			id, _ = strconv.Atoi(parts[1])
		}
		hiddenToo := r.URL.Query().Get("includeHidden") == "true"
		var items []string
		switch {
		case parts[0] == "ManagedFolder" && len(parts) == 1:
			fmt.Fprint(w, `[{"ID":1,"Name":"Anime","Path":"/a"}]`)
		case parts[0] == "ManagedFolder":
			for n := (page-1)*1000 + 1; n <= min(page*1000, files); n++ {
				items = append(items, fmt.Sprintf(`{"ID":%d,"Size":1,"Locations":[{"ID":%d,"ManagedFolderID":1,"RelativePath":"s/%d.mkv","IsAccessible":true}],"SeriesIDs":[{"SeriesID":{"ID":%d,"AniDB":%d},"EpisodeIDs":[{"ID":%d,"AniDB":%d}]}]}`, n, n, n, seriesOf(n), 10000+seriesOf(n), n, 200000+n))
			}
			write(w, files, items)
		case parts[0] == "Series" && len(parts) == 3:
			if id > 1_000_000 {
				items = append(items, episodeJSON(id-1_000_000))
			} else {
				for n := (id-1)*perSeries + 1; n <= min(id*perSeries, files); n++ {
					if !gone(n) || mode == "hidden" && hiddenToo {
						items = append(items, episodeJSON(n))
					}
				}
			}
			write(w, len(items), items)
		case parts[0] == "Series" && len(parts) == 2:
			fmt.Fprint(w, seriesJSON(id))
		case parts[0] == "Group" && len(parts) == 2:
			fmt.Fprintf(w, `{"IDs":{"ID":%d,"MainSeries":%d},"Name":"Show %d"}`, id, id, id)
		case parts[0] == "Group" && len(parts) == 3:
			fmt.Fprintf(w, `[%s]`, seriesJSON(id))
		case parts[0] == "Episode" && len(parts) == 2:
			singles.Add(1)
			fmt.Fprint(w, episodeJSON(id))
		case parts[0] == "Episode" && os.Getenv("NO_LIST_ROUTES") == "":
			for n := (page-1)*1000 + 1; n <= min(page*1000, files); n++ {
				items = append(items, episodeJSON(n))
			}
			write(w, files, items)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	for range benchInt("REPS", 3) {
		requests.Store(0)
		singles.Store(0)
		engine, root := benchEngine(t, server.URL)
		cpu := cpuSeconds()
		fetch, total, saved, saves, _ := fetchSeconds(t, engine, root)
		fmt.Printf("RESULT %-5s mode=%s missing=%d delay=%v requests=%d singles=%d fetch=%.2fs total=%.2fs cpu=%.2fs saves=%d savedMB=%.0f vfs=%s\n",
			os.Getenv("LABEL"), mode, missing, delay, requests.Load(), singles.Load(), fetch, total, cpuSeconds()-cpu, saves, float64(saved)/1e6, vfsDigest(root))
	}
}
