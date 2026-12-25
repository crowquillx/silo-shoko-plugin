package reconcile

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

// Shoko says a series or group was updated for much that the VFS does not
// follow, such as its votes. Such an update writes nothing, and one that does
// change something still does its work.
func TestApplyWithNothingToChangeWritesNothing(t *testing.T) {
	fake := listedLibrary(6)
	engine, root := crawled(t, fake)
	ctx := context.Background()
	before := written(t, root)
	for _, changes := range []Changes{{Series: []int{101}}, {Groups: []int{2}}, {Series: []int{1005, 201}, Groups: []int{1006}}} {
		outcome, err := engine.Apply(ctx, changes)
		if err != nil || !outcome.Complete || len(outcome.Plan.Entries) != len(fake.files) || changedLinks(outcome) != 0 {
			t.Fatalf("Apply(%+v) = %+v, %v", changes, outcome, err)
		}
		if after := written(t, root); after != before {
			t.Fatalf("Apply(%+v) wrote files:\n%s\nbefore\n%s", changes, after, before)
		}
	}
	fake.update(func() { fake.groupNames[1005] = "Renamed" })
	if outcome, err := engine.Apply(ctx, Changes{Groups: []int{1005}}); err != nil || changedLinks(outcome) == 0 {
		t.Fatalf("a renamed group changed %d links, %v", changedLinks(outcome), err)
	}
	if written(t, root) == before {
		t.Fatal("the renamed group was not saved")
	}
}

// A link that could not be made is tried again by the next update, whatever it
// is about.
func TestApplyWithNothingToChangeRetriesFailedLinks(t *testing.T) {
	fake := listedLibrary(6)
	engine, root := newSweepEngine(t, fake)
	ctx := context.Background()
	blocker := filepath.Join(root, "Group 1005 (2020)")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(blocker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if outcome, err := engine.Step(ctx, 0); err != nil || len(outcome.Result.Failures) != 1 {
		t.Fatalf("crawl failures = %v, %v, want 1", outcome.Result.Failures, err)
	}
	if outcome, err := engine.Apply(ctx, Changes{Series: []int{101}}); err != nil || len(outcome.Result.Failures) != 1 {
		t.Fatalf("failures = %v, %v, want the link tried again", outcome.Result.Failures, err)
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Apply(ctx, Changes{Series: []int{101}}); err != nil {
		t.Fatal(err)
	}
	if links := vfsLinks(t, root); len(links) != len(fake.files) {
		t.Fatalf("%d links once the folder could be made, want %d", len(links), len(fake.files))
	}
}

// An update reads that a group has the name in the snapshot, but another commit
// lands meanwhile that read an older name. The update is about the newer one,
// so it must not take "nothing changed" for an answer.
func TestApplyWithNothingToChangeReadsAgainAfterAnotherCommit(t *testing.T) {
	fake := listedLibrary(6)
	engine, _ := crawled(t, fake)
	ctx := context.Background()
	fake.update(func() {
		// Runs while the update reads its file, after which it reads the group.
		fake.beforeFile = func() {
			fake.update(func() { fake.groupNames[1005] = "Short-lived" })
			if _, err := engine.Apply(ctx, Changes{Groups: []int{1005}}); err != nil {
				t.Error(err)
			}
			fake.update(func() { delete(fake.groupNames, 1005) })
		}
	})
	if _, err := engine.Apply(ctx, Changes{Files: []int{99999}, Groups: []int{1005}}); err != nil {
		t.Fatal(err)
	}
	snapshot, err := engine.SnapshotData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if name := snapshot.Groups[1005].Name; name != "Group 1005" {
		t.Fatalf("group 1005 is %q, want the name Shoko has now", name)
	}
}

// A process that has read the snapshot from disk compares it with what Shoko
// sends, also where Shoko sends empty lists, which the snapshot does not keep.
// Its first update commits, as it cannot tell how the VFS was planned.
func TestApplyWithNothingToChangeAfterARestart(t *testing.T) {
	fake := listedLibrary(6)
	engine, root := crawled(t, fake)
	ctx := context.Background()
	restarted, err := New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.Apply(ctx, Changes{Series: []int{101}}); err != nil {
		t.Fatal(err)
	}
	before := written(t, root)
	// Not read by this process before.
	if _, err := restarted.Apply(ctx, Changes{Series: []int{1007}}); err != nil {
		t.Fatal(err)
	}
	if after := written(t, root); after != before {
		t.Fatalf("an update that changed nothing wrote files:\n%s\nbefore\n%s", after, before)
	}
}
