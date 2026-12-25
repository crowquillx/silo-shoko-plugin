package reconcile

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

func unchangedLibrary() *fakeShoko {
	return &fakeShoko{
		files: map[int]fakeFile{
			9: {path: "a.mkv", series: 7, episode: 42}, 10: {path: "b.mkv", series: 7, episode: 43}, 11: {path: "c.mkv", series: 8, episode: 44},
		},
		seriesGroup: map[int]int{7: 3, 8: 4},
		episodes:    map[int][2]int{42: {7, 1}, 43: {7, 2}, 44: {8, 1}},
		groupNames:  map[int]string{},
		padding:     "votes",
	}
}

// Most of Shoko's metadata events are about votes and texts the VFS does not
// use. Those, and a file read again for nothing, write nothing.
func TestApplyWithNothingToChangeWritesNothing(t *testing.T) {
	ctx := context.Background()
	fake := unchangedLibrary()
	engine, root := newSweepEngine(t, fake)
	if _, err := engine.Step(ctx, 0); err != nil {
		t.Fatal(err)
	}
	before := written(t, root)
	for _, changes := range []Changes{{Series: []int{7, 8}}, {Files: []int{9}}, {Files: []int{10, 9}}, {Groups: []int{3}}} {
		fake.update(func() { fake.padding += " changed" })
		dated, _ := stampFile(vfs.SnapshotPath(root))
		outcome, err := engine.Apply(ctx, changes)
		if err != nil || !outcome.Complete || len(outcome.Plan.Entries) != 3 {
			t.Fatalf("Apply(%+v) = %+v, %v", changes, outcome, err)
		}
		if after := written(t, root); after != before {
			t.Fatalf("Apply(%+v) wrote files:\n%s\nbefore\n%s", changes, after, before)
		}
		// The snapshot is known to be current, so a restart need not crawl.
		if now, _ := stampFile(vfs.SnapshotPath(root)); now.modified <= dated.modified {
			t.Fatalf("Apply(%+v) did not date the snapshot", changes)
		}
	}
}

// A link that failed is tried again by the next batch, even one that changes
// nothing.
func TestApplyWithNothingToChangeRetriesFailedLinks(t *testing.T) {
	ctx := context.Background()
	fake := unchangedLibrary()
	engine, root := newSweepEngine(t, fake)
	if _, err := engine.Step(ctx, 0); err != nil {
		t.Fatal(err)
	}
	fake.update(func() {
		fake.files[12], fake.episodes[45] = fakeFile{path: "d.mkv", series: 7, episode: 45}, [2]int{7, 3}
	})
	blocked := filepath.Join(root, "Group 3 (2020)", "Season 01", "Series 7 - S01E03 [Shoko Group=3] [Shoko Series=7] [Shoko Episode=45] [Shoko File=12].mkv")
	if err := os.WriteFile(blocked, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, changes := range []Changes{{Files: []int{12}}, {Series: []int{8}}} {
		if outcome, err := engine.Apply(ctx, changes); err != nil || len(outcome.Result.Failures) != 1 {
			t.Fatalf("Apply(%+v) with the path taken = %+v, %v", changes, outcome.Result.Failures, err)
		}
	}
	if err := os.Remove(blocked); err != nil {
		t.Fatal(err)
	}
	if outcome, err := engine.Apply(ctx, Changes{Series: []int{8}}); err != nil || changedLinks(outcome) != 1 || len(vfsLinks(t, root)) != 4 {
		t.Fatalf("Apply once the path is free = %+v, %v", outcome.Result, err)
	}
}

// A batch that finds nothing changed is compared again when another commit
// lands meanwhile, since that one may have read what the batch undoes.
func TestApplyChecksAgainAfterAnotherCommit(t *testing.T) {
	ctx := context.Background()
	fake := unchangedLibrary()
	engine, root := newSweepEngine(t, fake)
	if _, err := engine.Step(ctx, 0); err != nil {
		t.Fatal(err)
	}
	// The other commit reads the group's name just before it is changed back.
	fake.update(func() {
		fake.beforeFile = func() {
			fake.update(func() { fake.groupNames[3] = "Wrong" })
			if _, err := engine.Apply(ctx, Changes{Groups: []int{3}}); err != nil {
				t.Error(err)
			}
			fake.update(func() { delete(fake.groupNames, 3) })
		}
	})
	if _, err := engine.Apply(ctx, Changes{Files: []int{9}}); err != nil {
		t.Fatal(err)
	}
	if links := vfsLinks(t, root); len(links) != 3 || filepath.Dir(filepath.Dir(links[0])) != "Group 3 (2020)" {
		t.Fatalf("links = %q", links)
	}
}

// A batch that could not write the snapshot leaves it to the next one.
func TestApplyAfterAFailedSave(t *testing.T) {
	ctx := context.Background()
	fake := unchangedLibrary()
	engine, root := newSweepEngine(t, fake)
	if _, err := engine.Step(ctx, 0); err != nil {
		t.Fatal(err)
	}
	fake.update(func() { fake.groupNames[3] = "Renamed" })
	// Stopped after the links and before the snapshot, as in a crash.
	stopped, cancel := context.WithCancel(ctx)
	stop := errors.New("stopped")
	afterReconcileHook = func() { panic(stop) }
	func() {
		defer func() {
			if got := recover(); got != stop {
				t.Fatalf("recovered %v", got)
			}
		}()
		engine.Apply(stopped, Changes{Groups: []int{3}})
	}()
	cancel()
	afterReconcileHook = nil
	// Shoko undoes the change, so the snapshot matches it and the VFS does not.
	fake.update(func() { delete(fake.groupNames, 3) })
	restarted, err := New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap})
	if err != nil {
		t.Fatal(err)
	}
	for name, engine := range map[string]*Engine{"same": engine, "restarted": restarted} {
		if _, err := engine.Apply(ctx, Changes{Groups: []int{3}}); err != nil {
			t.Fatal(err)
		}
		if links := vfsLinks(t, root); len(links) != 3 || filepath.Dir(filepath.Dir(links[0])) != "Group 3 (2020)" {
			t.Fatalf("%s engine: links = %q", name, links)
		}
	}
}
