package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/live"
	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/silocatalog"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

func huntControlClient() *http.Client {
	return &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
}

type huntSize struct{ files, series, groups int }

var huntSizes = map[string]huntSize{
	"typical": {10000, 800, 600},
	"huge":    {100000, 8000, 6000},
}

func huntSetup(t *testing.T) (*liveUpdates, *huntServer, huntSize) {
	name := os.Getenv("HUNT_SIZE")
	size, ok := huntSizes[name]
	if !ok {
		t.Skip("set HUNT_SIZE to typical or huge")
	}
	secure := os.Getenv("HUNT_HTTPS") != ""
	if secure {
		http.DefaultTransport.(*http.Transport).TLSClientConfig = &tls.Config{InsecureSkipVerify: true}
	}
	server := startHuntServer(t, size.files, size.series, size.groups, secure)
	base, err := filepath.Abs(cmp.Or(os.Getenv("HUNT_DIR"), "hunt-tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	dir, err := os.MkdirTemp(base, "run-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	source, root := filepath.Join(dir, "source"), filepath.Join(dir, "vfs")
	os.MkdirAll(source, 0o755)
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.url, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: root, AllowedSourceRoots: []string{source}})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := reconcile.New(reconcile.Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: source}})
	if err != nil {
		t.Fatal(err)
	}
	updates := &liveUpdates{
		runtime: &runtimeServer{engine: engine, reconciler: reconciler, client: client}, engine: engine, reconciler: reconciler, client: client,
		admin: silocatalog.NewAdmin(silocatalog.AdminConfig{BaseURL: server.url, APIKey: "k"}, nil),
		shows: map[string]string{}, folders: map[string]showFolder{}, status: &liveStatus{startedAt: time.Now()},
	}
	updates.queue = newRefreshQueue(func(context.Context, string) {})
	started := time.Now()
	if _, err := engine.Step(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	stats := server.control(t, "reset")
	// Only the measuring holds the lock shared with other benchmarks.
	if path := os.Getenv("HUNT_LOCK"); path != "" {
		file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { file.Close() })
	}
	info, _ := os.Stat(vfs.SnapshotPath(root))
	manifest, _ := os.Stat(filepath.Join(root, ".shokoanime-manifest.json"))
	fmt.Printf("%s: crawl %.1fs, %d requests; snapshot %.1f MB, manifest %.1f MB\n", name, time.Since(started).Seconds(), stats.Requests, float64(info.Size())/1e6, float64(manifest.Size())/1e6)
	return updates, server, size
}

func processCPU() time.Duration {
	var usage syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

func bytesWritten() int64 {
	data, _ := os.ReadFile("/proc/self/io")
	for line := range strings.Lines(string(data)) {
		if value, ok := strings.CutPrefix(line, "wchar: "); ok {
			n, _ := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
			return n
		}
	}
	return 0
}

func median(values []float64) string {
	slices.Sort(values)
	return fmt.Sprintf("%.0f (%.0f-%.0f)", values[len(values)/2], values[0], values[len(values)-1])
}

// measure runs op count times and prints what one run costs.
func (s *huntServer) measure(t *testing.T, name string, count int, op func(run int)) {
	t.Helper()
	var wall, cpu, alloc, objects, written []float64
	var stats huntStats
	stages := map[string][]float64{}
	var order []string
	for run := 0; run < count; run++ {
		runtime.GC()
		s.control(t, "reset")
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		wrote, used, started := bytesWritten(), processCPU(), time.Now()
		last := started
		reconcile.StageHook = func(stage string) {
			now := time.Now()
			if stages[stage] == nil {
				order = append(order, stage)
			}
			stages[stage] = append(stages[stage], float64(now.Sub(last).Microseconds())/1000)
			last = now
		}
		op(run)
		if len(order) > 0 {
			reconcile.StageHook("after")
		}
		reconcile.StageHook = nil
		wall = append(wall, float64(time.Since(started).Microseconds())/1000)
		cpu = append(cpu, float64((processCPU()-used).Microseconds())/1000)
		written = append(written, float64(bytesWritten()-wrote)/1e6)
		runtime.ReadMemStats(&after)
		alloc = append(alloc, float64(after.TotalAlloc-before.TotalAlloc)/1e6)
		objects = append(objects, float64(after.Mallocs-before.Mallocs)/1e3)
		stats = s.control(t, "x")
	}
	fmt.Printf("%-34s wall %s ms | cpu %s ms | alloc %s MB, %s k objects | wrote %s MB | %d requests, %d new conns, %.1f MB read\n",
		name, median(wall), median(cpu), median(alloc), median(objects), median(written), stats.Requests, stats.Conns, float64(stats.Bytes)/1e6)
	if len(order) > 0 {
		fmt.Print("    stages ms:")
		for _, stage := range order {
			fmt.Printf(" %s %s;", stage, median(stages[stage]))
		}
		fmt.Println()
	}
}

func huntEvent(t *testing.T, target, argument string) live.Batch {
	t.Helper()
	batch, ok := live.Translate(target, []json.RawMessage{json.RawMessage(argument)})
	if !ok {
		t.Fatalf("no work for %s", target)
	}
	return batch
}

// TestHuntLiveCosts prints the cost of each kind of background work, through
// liveUpdates.Apply and liveUpdates.sweep as the watcher calls them.
func TestHuntLiveCosts(t *testing.T) {
	updates, server, size := huntSetup(t)
	ctx := context.Background()
	rtt := 0
	fmt.Sscan(os.Getenv("HUNT_RTT_MS"), &rtt)
	server.control(t, fmt.Sprintf("rtt=%d", time.Duration(rtt)*time.Millisecond))
	runs := 5
	fmt.Sscan(os.Getenv("HUNT_RUNS"), &runs)
	want := os.Getenv("HUNT_ONLY")
	on := func(name string) bool { return want == "" || strings.Contains(","+want+",", ","+name+",") }
	apply := func(batch live.Batch) {
		if retry := updates.Apply(ctx, batch); !retry.Empty() {
			t.Fatal("apply failed: ", updates.status.lastApplyError)
		}
	}
	apply(huntEvent(t, "release:saved", `{"FileID":1}`)) // warm: later applies reuse the kept state
	extra := 0
	if profile := os.Getenv("HUNT_PROFILE"); profile != "" {
		file, err := os.Create(profile)
		if err != nil {
			t.Fatal(err)
		}
		pprof.StartCPUProfile(file)
		defer pprof.StopCPUProfile()
	}
	if on("one") {
		server.measure(t, "one new file", runs, func(int) {
			extra++
			server.control(t, fmt.Sprintf("extra=%d", extra))
			apply(huntEvent(t, "release:saved", fmt.Sprintf(`{"FileID":%d}`, size.files+extra)))
			if updates.status.lastApplyLinks != 1 {
				t.Fatalf("changed %d links", updates.status.lastApplyLinks)
			}
		})
	}
	if on("same") {
		server.measure(t, "series updated, only its votes", runs, func(run int) {
			server.control(t, fmt.Sprintf("votes=%d", run+1))
			apply(huntEvent(t, "metadata:series.updated", fmt.Sprintf(`{"Reason":"Updated","ShokoSeriesIDs":[%d]}`, run+1)))
		})
	}
	if on("many") {
		server.measure(t, "20 series updated, only votes", runs, func(run int) {
			server.control(t, fmt.Sprintf("votes=%d", run+100))
			var batch live.Batch
			for i := range 20 {
				batch.Merge(huntEvent(t, "metadata:series.updated", fmt.Sprintf(`{"Reason":"Updated","ShokoSeriesIDs":[%d]}`, run*20+i+1)))
			}
			apply(batch)
		})
	}
	if on("ten") {
		server.measure(t, "10 new files", runs, func(int) {
			var batch live.Batch
			for range 10 {
				extra++
				batch.Merge(huntEvent(t, "release:saved", fmt.Sprintf(`{"FileID":%d}`, size.files+extra)))
			}
			server.control(t, fmt.Sprintf("extra=%d", extra))
			apply(batch)
		})
	}
	if on("art") {
		server.measure(t, "artwork event", runs, func(run int) {
			apply(huntEvent(t, "metadata:series.imageupdated", fmt.Sprintf(`{"Reason":"ImageUpdated","ShokoSeriesIDs":[%d]}`, run+1)))
		})
	}
	if on("burst") {
		server.measure(t, "burst of 500 new files", min(runs, 3), func(int) {
			var batch live.Batch
			for range 500 {
				extra++
				batch.Merge(huntEvent(t, "release:saved", fmt.Sprintf(`{"FileID":%d}`, size.files+extra)))
			}
			server.control(t, fmt.Sprintf("extra=%d", extra))
			apply(batch)
		})
	}
	for _, listed := range []bool{false} {
		if (listed && !on("listsweep")) || (!listed && !on("sweep")) {
			continue
		}
		kind := map[bool]string{false: "sweep", true: "list sweep"}[listed]
		for _, delay := range strings.Fields(cmp.Or(os.Getenv("HUNT_SWEEP_RTTS"), "0")) {
			ms, _ := strconv.Atoi(delay)
			server.control(t, fmt.Sprintf("rtt=%d", time.Duration(ms)*time.Millisecond))
			server.measure(t, fmt.Sprintf("%s finding nothing, %d ms RTT", kind, ms), runs, func(int) {
				if !updates.sweep(ctx) || updates.status.lastSweepLinks != 0 {
					t.Fatal("sweep: ", updates.status.lastSweepError, updates.status.lastSweepLinks)
				}
			})
			if listed && ms == 0 {
				server.control(t, fmt.Sprintf("rename=%d", runs))
				server.measure(t, "list sweep finding a renamed group", 1, func(int) {
					if !updates.sweep(ctx) || updates.status.lastSweepLinks == 0 {
						t.Fatal("list sweep missed the rename")
					}
				})
			}
		}
		server.control(t, "rtt=0")
	}
	if on("merge") {
		events := make([]live.Batch, size.series)
		for i := range events {
			events[i] = huntEvent(t, "metadata:series.updated", fmt.Sprintf(`{"Reason":"Updated","ShokoSeriesIDs":[%d]}`, (i*7919)%size.series+1))
		}
		server.measure(t, "merge an event for every series", runs, func(int) {
			var batch live.Batch
			for _, event := range events {
				batch.Merge(event)
			}
		})
	}
	var memory runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&memory)
	fmt.Printf("live heap %.0f MB, from the OS %.0f MB\n", float64(memory.HeapAlloc)/1e6, float64(memory.Sys)/1e6)
	runtime.KeepAlive(updates)
	if on("restart") {
		// What a plugin process that starts now can do with the files on disk.
		engine, err := reconcile.New(reconcile.Config{Client: updates.client, Reconciler: updates.reconciler, ManagedFolderMap: map[int]string{1: filepath.Join(filepath.Dir(updates.reconciler.Root()), "source")}})
		if err != nil {
			t.Fatal(err)
		}
		server.measure(t, "first read of the snapshot", 1, func(int) {
			_, err := engine.View()
			fmt.Printf("after a restart, reading the snapshot: %v\n", err)
		})
		_, err = engine.Apply(ctx, reconcile.Changes{Files: []int{1}})
		fmt.Printf("after a restart, applying a change: %v\n", err)
	}
}

// TestHuntDay applies the batches of a day: Shoko's nightly refresh from AniDB
// changes the votes of 100 series, ten to a batch; five new episodes come out,
// each with one batch for its file and two for its series' metadata; and 500
// files are imported, ten a minute. It then blocks a link, so that one fails
// in every batch, and applies metadata batches again.
func TestHuntDay(t *testing.T) {
	updates, server, size := huntSetup(t)
	ctx := context.Background()
	extra, votes := 0, 0
	apply := func(batch live.Batch) {
		if retry := updates.Apply(ctx, batch); !retry.Empty() {
			t.Fatal("apply failed: ", updates.status.lastApplyError)
		}
	}
	files := func(count int) {
		var batch live.Batch
		for range count {
			extra++
			batch.Merge(huntEvent(t, "release:saved", fmt.Sprintf(`{"FileID":%d}`, size.files+extra)))
		}
		server.control(t, fmt.Sprintf("extra=%d", extra))
		apply(batch)
	}
	series := func(first, count int) {
		votes++
		server.control(t, fmt.Sprintf("votes=%d", votes))
		var batch live.Batch
		for i := range count {
			batch.Merge(huntEvent(t, "metadata:series.updated", fmt.Sprintf(`{"Reason":"Updated","ShokoSeriesIDs":[%d]}`, (first+i)%size.series+1)))
		}
		apply(batch)
	}
	server.measure(t, "first metadata batch of a process", 1, func(int) { series(0, 1) })
	server.measure(t, "nightly: 10 batches of 10 series", 1, func(int) {
		for i := range 10 {
			series(i*10, 10)
		}
	})
	server.measure(t, "5 new episodes, 15 batches", 1, func(int) {
		for i := range 5 {
			files(1)
			series(i, 1)
			series(i, 1)
		}
	})
	server.measure(t, "import of 500 files, 50 batches", 1, func(int) {
		for range 50 {
			files(10)
		}
	})
	view, err := updates.engine.View()
	if err != nil {
		t.Fatal(err)
	}
	// The next file's link: the same as the last one of its series but for the
	// numbers.
	next := size.files + extra + 1
	for _, entry := range view.Plan.Entries {
		if entry.ShokoFileID == next-size.series {
			path := strings.ReplaceAll(entry.LogicalPath, fmt.Sprintf("E%02d ", entry.EpisodeNumber), fmt.Sprintf("E%02d ", entry.EpisodeNumber+1))
			path = strings.ReplaceAll(path, fmt.Sprintf("Episode=%d]", entry.ShokoEpisodeID), fmt.Sprintf("Episode=%d]", next))
			path = strings.ReplaceAll(path, fmt.Sprintf("File=%d]", entry.ShokoFileID), fmt.Sprintf("File=%d]", next))
			if err := os.WriteFile(filepath.Join(updates.reconciler.Root(), path), nil, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	files(1)
	if updates.status.lastApplyError != "" {
		t.Fatal(updates.status.lastApplyError)
	}
	server.measure(t, "metadata batch while a link fails", 5, func(run int) { series(run, 1) })
}
