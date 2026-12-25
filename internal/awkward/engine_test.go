package awkward

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/topology"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

func number(name string, fallback int) int {
	if value, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return value
	}
	return fallback
}

func cpu() time.Duration {
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

// serve answers as Shoko does for s. hidden episodes are left out of the list
// of their series, as Shoko leaves out those a user hid.
func serve(s *shoko.Snapshot, rtt time.Duration, requests *atomic.Int64, hidden map[int]bool) *httptest.Server {
	episodes := map[int][]shoko.Episode{}
	for id := range s.Episodes {
		if e := s.Episodes[id]; !hidden[id] {
			episodes[e.IDs.ParentSeries] = append(episodes[e.IDs.ParentSeries], e)
		}
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		requests.Add(1)
		time.Sleep(rtt)
		write := func(value any) { _ = json.NewEncoder(w).Encode(value) }
		page := func(length int) (int, int) {
			n, _ := strconv.Atoi(req.URL.Query().Get("page"))
			size, _ := strconv.Atoi(req.URL.Query().Get("pageSize"))
			if size == 0 {
				size = max(length, 1)
			}
			from := min(max(n-1, 0)*size, length)
			return from, min(from+size, length)
		}
		list := func(total int, items any) { write(map[string]any{"total": total, "list": items}) }
		parts := strings.Split(strings.TrimPrefix(req.URL.Path, "/api/v3/"), "/")
		id := 0
		if len(parts) > 1 {
			id, _ = strconv.Atoi(parts[1])
		}
		missing := func(ok bool, value any) {
			if ok {
				write(value)
			} else {
				http.Error(w, "No entry for the given ID", http.StatusNotFound)
			}
		}
		switch {
		case parts[0] == "ManagedFolder" && len(parts) == 1:
			write([]shoko.ManagedFolder{s.ManagedFolders[1]})
		case parts[0] == "ManagedFolder":
			a, b := page(len(s.Files))
			list(len(s.Files), s.Files[a:b])
		case parts[0] == "File" && id > 0:
			write(s.Files[id-1])
		case parts[0] == "Series" && len(parts) == 3:
			a, b := page(len(episodes[id]))
			list(len(episodes[id]), episodes[id][a:b])
		case parts[0] == "Series" && id > 0:
			value, ok := s.Series[id]
			missing(ok, value)
		case parts[0] == "Series" && len(parts) == 1:
			var all []shoko.Series
			for n := 1; n <= len(s.Series); n++ {
				all = append(all, s.Series[n])
			}
			a, b := page(len(all))
			list(len(all), all[a:b])
		case parts[0] == "Group" && len(parts) == 1:
			type listed struct {
				shoko.Group
				Size int `json:"size"`
			}
			var all []listed
			for n := 1; n <= len(s.Groups); n++ {
				all = append(all, listed{s.Groups[n], len(s.GroupSeries[n])})
			}
			a, b := page(len(all))
			list(len(all), all[a:b])
		case parts[0] == "Group" && len(parts) == 3:
			var members []shoko.Series
			for _, member := range s.GroupSeries[id] {
				members = append(members, s.Series[member])
			}
			write(members)
		case parts[0] == "Group" && id > 0:
			write(s.Groups[id])
		case parts[0] == "Episode" && id > 0:
			value, ok := s.Episodes[id]
			missing(ok, value)
		default:
			http.NotFound(w, req)
		}
	}))
}

// TestEngineShapes runs the plugin's whole operations: a crawl with its commit,
// a live update of one file, an hourly check, and the first read of the
// snapshot in a new process.
func TestEngineShapes(t *testing.T) {
	enabled(t)
	base := os.Getenv("AWKWARD_DIR")
	if base == "" {
		base = t.TempDir()
	}
	dir, err := os.MkdirTemp(base, "engine-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	media, root := filepath.Join(dir, "media"), filepath.Join(dir, "vfs")
	if err := os.Mkdir(media, 0o755); err != nil {
		t.Fatal(err)
	}
	o := shape{files: number("FILES", 10000), series: number("SERIES", 800), groups: number("GROUPS_N", 600), unresolved: number("UNREAD", 0), undated: os.Getenv("UNDATED") != ""}
	s := library(o)
	hidden := map[int]bool{}
	for id := range s.Episodes {
		if len(hidden) < number("HIDDEN", 0) {
			hidden[id] = true
		}
	}
	var requests atomic.Int64
	server := serve(&s, time.Duration(number("RTT", 0))*time.Millisecond, &requests, hidden)
	defer server.Close()
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	engine := func() *reconcile.Engine {
		r := reconciler(t, media, root)
		e, err := reconcile.New(reconcile.Config{Client: client, Reconciler: r, ManagedFolderMap: map[int]string{1: media}})
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	e := engine()
	ctx := context.Background()
	phase := func(name string, n int, fn func() error) {
		if only := os.Getenv("PHASES"); only != "" && !strings.Contains(only, name) {
			return
		}
		var used time.Duration
		start := requests.Load()
		wall := median(n, func() {
			before := cpu()
			if err := fn(); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			used = cpu() - before
		})
		fmt.Printf("ENGINE files=%d unread=%d undated=%v hidden=%d %-16s wall=%9.1f ms cpu=%9.1f ms requests=%d\n", o.files, o.unresolved, o.undated, len(hidden), name, ms(wall), ms(used), requests.Load()-start)
	}
	var plan topology.Plan
	phase("crawl", 1, func() error {
		outcome, err := e.Step(ctx, 0)
		plan = outcome.Plan
		if err == nil && !outcome.Complete {
			err = fmt.Errorf("incomplete")
		}
		return err
	})
	last := o.files - o.unresolved - 1
	n := 0
	phase("first apply", 1, func() error { _, err := e.Apply(ctx, reconcile.Changes{Files: []int{last + 1}}); return err })
	if path := os.Getenv("PROFILE"); path != "" {
		file, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		_ = pprof.StartCPUProfile(file)
		defer func() { pprof.StopCPUProfile(); _ = file.Close() }()
	}
	phase("apply one file", number("RUNS", 5), func() error {
		n++
		s.Files[last].Locations[0].RelativePath = fmt.Sprintf("/moved/%d.mkv", n)
		outcome, err := e.Apply(ctx, reconcile.Changes{Files: []int{last + 1}})
		plan = outcome.Plan
		return err
	})
	phase("sweep", 3, func() error { _, err := e.Sweep(ctx); return err })
	phase("restart view", 3, func() error { _, err := engine().View(); return err })
	encoded, _ := json.Marshal(plan)
	fmt.Printf("PLAN %d entries, %d diagnostics, sha256 %x\n", len(plan.Entries), len(plan.Diagnostics), sha256.Sum256([]byte(strings.ReplaceAll(string(encoded), dir, ""))))
	_ = vfs.Result{}
}
