package main

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/live"
	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/signalr"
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
	if os.Getenv("HUNT_KEEP_CAP") == "" {
		// The crawl runs in one step below.
	} else {
		// As startBackgroundCrawl runs it, in steps that resume from disk.
		err := runCrawlToCompletion(context.Background(), engine)
		fmt.Printf("background crawl with the 256 MiB limit: %v after %.0fs, %d requests\n", err, time.Since(started).Seconds(), server.control(t, "x").Requests)
		_, err = engine.Apply(context.Background(), reconcile.Changes{Files: []int{1}})
		t.Skipf("apply after it: %v", err)
	}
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
	for run := 0; run < count; run++ {
		runtime.GC()
		s.control(t, "reset")
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		wrote, used, started := bytesWritten(), processCPU(), time.Now()
		op(run)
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
	if !updates.sweep(ctx) {                             // settle the order of the files
		t.Fatal(updates.status.lastSweepError)
	}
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
		server.measure(t, "series updated, nothing to change", runs, func(run int) {
			apply(huntEvent(t, "metadata:series.updated", fmt.Sprintf(`{"Reason":"Updated","ShokoSeriesIDs":[%d]}`, run+1)))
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
	if on("sweep") {
		for _, delay := range strings.Fields(cmp.Or(os.Getenv("HUNT_SWEEP_RTTS"), "0")) {
			ms, _ := strconv.Atoi(delay)
			server.control(t, fmt.Sprintf("rtt=%d", time.Duration(ms)*time.Millisecond))
			server.measure(t, fmt.Sprintf("sweep finding nothing, %d ms RTT", ms), runs, func(int) {
				if !updates.sweep(ctx) || updates.status.lastSweepLinks != 0 {
					t.Fatal("sweep: ", updates.status.lastSweepError, updates.status.lastSweepLinks)
				}
			})
		}
		server.control(t, "rtt=0")
	}
	if on("renames") {
		// Everything differs: every group has a new name.
		server.measure(t, "sweep after every group was renamed", runs, func(run int) {
			server.control(t, fmt.Sprintf("rename=%d", -run-1))
			if !updates.sweep(ctx) || updates.status.lastSweepLinks == 0 {
				t.Fatal("sweep: ", updates.status.lastSweepError, updates.status.lastSweepLinks)
			}
		})
	}
	if on("droppage") {
		// A connection dropped halfway through one page of every sweep.
		server.measure(t, "sweep with a dropped page", runs, func(int) {
			server.control(t, "drop=1")
			ok := updates.sweep(ctx)
			fmt.Printf("  ok %t, links changed %d, error %q\n", ok, updates.status.lastSweepLinks, updates.status.lastSweepError)
		})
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

// flakyStream is an event connection that sends nothing and drops after life.
type flakyStream struct{ life time.Duration }

func (f flakyStream) Next(ctx context.Context) (signalr.Invocation, error) {
	select {
	case <-ctx.Done():
	case <-time.After(f.life):
	}
	return signalr.Invocation{}, io.ErrUnexpectedEOF
}
func (flakyStream) Close() error { return nil }

// TestHuntReconnects lets the event connection drop HUNT_DROPS times, each
// HUNT_LIFE_MS after it opened, with the watcher's own backoff, and reports the
// work until every catch-up has ended.
func TestHuntReconnects(t *testing.T) {
	updates, server, _ := huntSetup(t)
	rtt, drops, life := 20, 4, 500
	fmt.Sscan(os.Getenv("HUNT_RTT_MS"), &rtt)
	fmt.Sscan(os.Getenv("HUNT_DROPS"), &drops)
	fmt.Sscan(os.Getenv("HUNT_LIFE_MS"), &life)
	server.control(t, fmt.Sprintf("rtt=%d&reset", time.Duration(rtt)*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var running, peak, dials atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1 + drops)
	watcher := live.New(live.Config{Logf: logf, Dial: func(context.Context, signalr.Config) (live.Stream, error) {
		n := dials.Add(1)
		if n > int64(drops) {
			return flakyStream{time.Hour}, nil
		}
		return flakyStream{time.Duration(life) * time.Millisecond}, nil
	}}, countingHandler{updates, &running, &peak, &wg})
	started, used := time.Now(), processCPU()
	var heap uint64
	go func() {
		for ctx.Err() == nil {
			var memory runtime.MemStats
			runtime.ReadMemStats(&memory)
			heap = max(heap, memory.HeapInuse)
			time.Sleep(200 * time.Millisecond)
		}
	}()
	go watcher.Run(ctx)
	wg.Wait()
	for updates.runtime.backgroundCrawlRunning() {
		time.Sleep(100 * time.Millisecond)
	}
	stats := server.control(t, "x")
	fmt.Printf("%d drops, %d ms RTT: caught up after %.1fs, %d requests, cpu %.1fs, at most %d sweeps at once, heap up to %.0f MB, sweeps ok %d, last error %q\n",
		drops, rtt, time.Since(started).Seconds(), stats.Requests, (processCPU() - used).Seconds(), peak.Load(), float64(heap)/1e6, updates.status.sweeps, updates.status.lastSweepError)
}

type countingHandler struct {
	*liveUpdates
	running, peak *atomic.Int64
	wg            *sync.WaitGroup
}

func (h countingHandler) Connected(ctx context.Context, reconnect bool) {
	n := h.running.Add(1)
	for old := h.peak.Load(); n > old && !h.peak.CompareAndSwap(old, n); old = h.peak.Load() {
	}
	h.liveUpdates.Connected(ctx, reconnect)
	h.running.Add(-1)
	h.wg.Done()
}

// TestHuntSweepDuringImport runs one sweep while Shoko matches a new file
// every HUNT_EVERY_MS and the watcher's batches are applied as they come.
func TestHuntSweepDuringImport(t *testing.T) {
	updates, server, size := huntSetup(t)
	rtt, every := 20, 10000
	fmt.Sscan(os.Getenv("HUNT_RTT_MS"), &rtt)
	fmt.Sscan(os.Getenv("HUNT_EVERY_MS"), &every)
	server.control(t, fmt.Sprintf("rtt=%d&reset", time.Duration(rtt)*time.Millisecond))
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	applies := 0
	wg.Go(func() {
		for {
			if !sleep(ctx, time.Duration(every)*time.Millisecond) {
				return
			}
			applies++
			server.control(t, fmt.Sprintf("extra=%d", applies))
			updates.Apply(ctx, huntEvent(t, "release:saved", fmt.Sprintf(`{"FileID":%d}`, size.files+applies)))
		}
	})
	started := time.Now()
	ok := updates.sweep(ctx)
	took := time.Since(started)
	cancel()
	wg.Wait()
	stats := server.control(t, "x")
	fmt.Printf("sweep during an import, %d ms RTT, a batch every %d ms: ok %t after %.1fs, %d requests, %d applies, error %q\n", rtt, every, ok, took.Seconds(), stats.Requests, applies, updates.status.lastSweepError)
}
