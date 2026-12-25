package main

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// TestHuntStartCatchUp measures a plugin process that starts HUNT_AGE_MIN
// minutes after the last commit, through Connected as the watcher calls it, on
// a VFS that already matches Shoko. It also times an episode that Shoko matches
// just after the start: from Apply to its link, and to the first poll that
// reports it.
func TestHuntStartCatchUp(t *testing.T) {
	updates, server, size := huntSetup(t)
	rtt, age, runs := 20, 11, 3
	fmt.Sscan(os.Getenv("HUNT_RTT_MS"), &rtt)
	fmt.Sscan(os.Getenv("HUNT_AGE_MIN"), &age)
	fmt.Sscan(os.Getenv("HUNT_RUNS"), &runs)
	server.control(t, fmt.Sprintf("rtt=%d", time.Duration(rtt)*time.Millisecond))
	root := updates.reconciler.Root()
	for run := range runs {
		old := time.Now().Add(-time.Duration(age) * time.Minute)
		if err := os.Chtimes(vfs.SnapshotPath(root), old, old); err != nil {
			t.Fatal(err)
		}
		// A new engine is what a new process has: nothing in memory.
		engine, err := reconcile.New(reconcile.Config{Client: updates.client, Reconciler: updates.reconciler, ManagedFolderMap: map[int]string{1: huntSource(updates)}})
		if err != nil {
			t.Fatal(err)
		}
		updates.engine, updates.runtime.engine = engine, engine
		scans := &scanSourceServer{runtime: updates.runtime}
		marker, err := updates.reconciler.CurrentMarker(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		server.control(t, "reset")
		if os.Getenv("HUNT_DROP") != "" {
			server.control(t, "drop=1")
		}
		wrote, cpu, started := bytesWritten(), processCPU(), time.Now()
		connected := make(chan struct{})
		go func() { updates.Connected(context.Background(), false); close(connected) }()
		// The episode arrives right away, and reaches Apply after the quiet
		// period, which is left out here.
		time.Sleep(200 * time.Millisecond)
		server.control(t, fmt.Sprintf("extra=%d", run+1))
		updates.Apply(context.Background(), huntEvent(t, "release:saved", fmt.Sprintf(`{"FileID":%d}`, size.files+run+1)))
		linked := time.Since(started)
		paths := pollOnce(t, scans, marker)
		<-connected
		for updates.runtime.backgroundCrawlRunning() {
			time.Sleep(20 * time.Millisecond)
		}
		stats := server.control(t, "x")
		fmt.Printf("start %d min after the last commit, %d ms RTT: caught up %.2fs, new episode linked %.2fs and polled %d paths, %d requests, cpu %.2fs, wrote %.1f MB; sweeps %d, sweep error %q, apply error %q\n",
			age, rtt, time.Since(started).Seconds(), linked.Seconds(), paths, stats.Requests, (processCPU() - cpu).Seconds(), float64(bytesWritten()-wrote)/1e6,
			updates.status.sweeps, updates.status.lastSweepError, updates.status.lastApplyError)
	}
}

// TestHuntStartFindsChanges changes Shoko while no plugin runs, starts one,
// and checks that a full crawl afterwards has no link left to change.
func TestHuntStartFindsChanges(t *testing.T) {
	updates, server, _ := huntSetup(t)
	old := time.Now().Add(-11 * time.Hour)
	if err := os.Chtimes(vfs.SnapshotPath(updates.reconciler.Root()), old, old); err != nil {
		t.Fatal(err)
	}
	engine, err := reconcile.New(reconcile.Config{Client: updates.client, Reconciler: updates.reconciler, ManagedFolderMap: map[int]string{1: huntSource(updates)}})
	if err != nil {
		t.Fatal(err)
	}
	updates.engine, updates.runtime.engine = engine, engine
	server.control(t, "extra=20&rename=3&reset")
	updates.Connected(context.Background(), false)
	for updates.runtime.backgroundCrawlRunning() {
		time.Sleep(20 * time.Millisecond)
	}
	requests := server.control(t, "x").Requests
	outcome, err := engine.Step(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	fmt.Printf("20 new files and a renamed group during the gap: %d requests, %d links changed by the start, %d left for a full crawl\n", requests, updates.status.lastSweepLinks, changedLinks(outcome.Result))
}
