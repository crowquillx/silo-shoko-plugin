package reconcile

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

const viewSnapshotPadding = 512 << 10

// newViewEngine returns an engine whose crawl has committed a snapshot larger
// than viewSnapshotPadding, and the path of that snapshot.
func newViewEngine(t *testing.T) (*Engine, string) {
	t.Helper()
	engine, root := newSweepEngine(t, &fakeShoko{
		files:       map[int]fakeFile{9: {path: "a.mkv", series: 7, episode: 42}},
		seriesGroup: map[int]int{7: 3},
		episodes:    map[int][2]int{42: {7, 1}},
		groupNames:  map[int]string{3: strings.Repeat("x", viewSnapshotPadding)},
	})
	if err := os.WriteFile(filepath.Join(engine.managedFolderMap[1], "a.mkv"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Step(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	return engine, vfs.SnapshotPath(root)
}

// restartedEngine is another process with the same settings.
func restartedEngine(t *testing.T, engine *Engine) *Engine {
	t.Helper()
	restarted, err := New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap})
	if err != nil {
		t.Fatal(err)
	}
	return restarted
}

// replaceSnapshot replaces the snapshot as another process does, whole and by
// a rename, dated modified.
func replaceSnapshot(t *testing.T, path string, data []byte, modified time.Time) {
	t.Helper()
	next := path + ".next"
	if err := os.WriteFile(next, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(next, modified, modified); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(next, path); err != nil {
		t.Fatal(err)
	}
}

// unusableSnapshots are complete snapshots that View must not use, each of the
// same size as the usable one they are made from.
var unusableSnapshots = map[string]func(good, fingerprint string) string{
	"older version": func(good, _ string) string {
		return strings.Replace(good, `"version":3`, `"version":2`, 1)
	},
	"other settings": func(good, fingerprint string) string {
		return strings.Replace(good, fingerprint, strings.Repeat("0", len(fingerprint)), 1)
	},
	"unfinished": func(good, _ string) string {
		return strings.Replace(good, `"phase":"ready"`, `"phase":"files"`, 1)
	},
}

func readFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func wantNoSnapshot(t *testing.T, engine *Engine) {
	t.Helper()
	if _, err := engine.View(); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("View = %v, want ErrNoSnapshot", err)
	}
}

func wantSnapshot(t *testing.T, engine *Engine) {
	t.Helper()
	if view, err := engine.View(); err != nil || len(view.Snapshot.Files) != 1 {
		t.Fatalf("View = %v, want the new snapshot", err)
	}
}

func allocated(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// Until the next crawl commits, every marker, season and episode lookup asks
// for a snapshot that cannot be used, so its file is read only once.
func TestViewReadsAnUnusableSnapshotOnce(t *testing.T) {
	engine, path := newViewEngine(t)
	good := readFile(t, path)
	for name, spoil := range unusableSnapshots {
		t.Run(name, func(t *testing.T) {
			bad := spoil(good, engine.fingerprint)
			if bad == good || len(bad) != len(good) {
				t.Fatal("the snapshot was not changed as intended")
			}
			replaceSnapshot(t, path, []byte(bad), time.Now())
			one := restartedEngine(t, engine)
			first := allocated(func() { wantNoSnapshot(t, one) })
			if first < viewSnapshotPadding {
				t.Fatalf("the first View allocated %d bytes, less than the file", first)
			}
			if again := allocated(func() {
				for range 50 {
					wantNoSnapshot(t, one)
				}
			}); again >= viewSnapshotPadding {
				t.Fatalf("50 more Views allocated %d bytes, so the file was read again", again)
			}

			many := restartedEngine(t, engine)
			if together := allocated(func() {
				var wg sync.WaitGroup
				for range 16 {
					wg.Go(func() {
						if _, err := many.View(); !errors.Is(err, ErrNoSnapshot) {
							t.Errorf("View = %v, want ErrNoSnapshot", err)
						}
					})
				}
				wg.Wait()
			}); together >= 2*first {
				t.Fatalf("16 callers at once allocated %d bytes and one %d, so the file was read more than once", together, first)
			}
		})
	}
}

// A usable snapshot is seen by the first View after it replaces an unusable
// one, even if its size and time are the same.
func TestViewSeesTheSnapshotThatReplacesAnUnusableOne(t *testing.T) {
	engine, path := newViewEngine(t)
	good := readFile(t, path)
	at := time.Now().Truncate(time.Second)
	for name, spoil := range unusableSnapshots {
		t.Run(name, func(t *testing.T) {
			bad := []byte(spoil(good, engine.fingerprint))
			for _, modified := range []time.Time{at, at.Add(time.Nanosecond), at.Add(-time.Hour)} {
				reader := restartedEngine(t, engine)
				replaceSnapshot(t, path, bad, at)
				wantNoSnapshot(t, reader)
				replaceSnapshot(t, path, []byte(good), modified)
				wantSnapshot(t, reader)
			}

			// A crawl by another process, then one by this process.
			reader := restartedEngine(t, engine)
			replaceSnapshot(t, path, bad, at)
			wantNoSnapshot(t, reader)
			if _, err := engine.Step(context.Background(), 0); err != nil {
				t.Fatal(err)
			}
			wantSnapshot(t, reader)
			replaceSnapshot(t, path, bad, at)
			wantNoSnapshot(t, reader)
			if _, err := reader.Step(context.Background(), 0); err != nil {
				t.Fatal(err)
			}
			if again := allocated(func() { wantSnapshot(t, reader) }); again >= viewSnapshotPadding {
				t.Fatalf("View after a commit allocated %d bytes, so it read the file back", again)
			}

			// The file going away and coming back.
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			wantNoSnapshot(t, reader)
			replaceSnapshot(t, path, []byte(good), at)
			wantSnapshot(t, reader)
		})
	}
}

// Lookups run while a crawl commits: none may put back the answer from before
// the commit.
func TestViewDuringACommitDoesNotKeepTheOldAnswer(t *testing.T) {
	engine, path := newViewEngine(t)
	bad := []byte(unusableSnapshots["other settings"](readFile(t, path), engine.fingerprint))
	for range 3 {
		reader := restartedEngine(t, engine)
		replaceSnapshot(t, path, bad, time.Now())
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for {
					select {
					case <-stop:
						return
					default:
					}
					if _, err := reader.View(); err != nil && !errors.Is(err, ErrNoSnapshot) {
						t.Errorf("View during a commit = %v", err)
						return
					}
				}
			})
		}
		_, err := reader.Step(context.Background(), 0)
		if err == nil {
			wantSnapshot(t, reader)
		}
		close(stop)
		wg.Wait()
		if err != nil {
			t.Fatal(err)
		}
		wantSnapshot(t, reader)
	}
}

// A file that could not be read or decoded says nothing about the snapshot. It
// is reported as an error and read again, even when the file is mended in place
// and its size and time stay the same.
func TestViewDoesNotRememberAFailedRead(t *testing.T) {
	engine, path := newViewEngine(t)
	good := readFile(t, path)
	at := time.Now().Truncate(time.Second)
	inPlace := func(data string) func() error {
		return func() error {
			return errors.Join(os.WriteFile(path, []byte(data), 0o600), os.Chtimes(path, at, at))
		}
	}
	older := unusableSnapshots["older version"](good, engine.fingerprint)
	for _, test := range []struct {
		name        string
		spoil, mend func() error
	}{
		{"corrupt", inPlace(strings.Repeat("x", len(good))), inPlace(good)},
		{"corrupt after its version", inPlace(older[:len(older)-3] + "x\n\n"), inPlace(good)},
		{"truncated", inPlace(older[:len(older)/2]), inPlace(good)},
		{"empty", inPlace(""), inPlace(good)},
		{"no permission", func() error { return os.Chmod(path, 0) }, func() error { return os.Chmod(path, 0o600) }},
		{"not a file", func() error {
			return errors.Join(os.Rename(path, path+".kept"), os.Mkdir(path, 0o755))
		}, func() error {
			return errors.Join(os.Remove(path), os.Rename(path+".kept", path))
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.name == "no permission" && os.Geteuid() == 0 {
				t.Skip("root reads every file")
			}
			replaceSnapshot(t, path, []byte(good), at)
			reader := restartedEngine(t, engine)
			if err := test.spoil(); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, err := reader.View(); err == nil || errors.Is(err, ErrNoSnapshot) {
					t.Fatalf("View = %v, want the read error", err)
				}
			}
			if err := test.mend(); err != nil {
				t.Fatal(err)
			}
			wantSnapshot(t, reader)

			// An unusable snapshot judged before does not hide the failure.
			reader = restartedEngine(t, engine)
			replaceSnapshot(t, path, []byte(older), at.Add(-time.Hour))
			wantNoSnapshot(t, reader)
			if err := test.spoil(); err != nil {
				t.Fatal(err)
			}
			// Losing only the permission leaves the file that was judged, whose
			// answer stands.
			_, err := reader.View()
			if errors.Is(err, ErrNoSnapshot) != (test.name == "no permission") || err == nil {
				t.Fatalf("View = %v", err)
			}
			if err := test.mend(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
