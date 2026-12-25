package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// listedLibrary has 40 groups of one series with one file, and in front of
// them two groups of three seasons: 101 to 103 in group 1, whose air dates give
// their order, and 201 to 203 in group 2, which share a date.
func listedLibrary(lists int) *fakeShoko {
	fake := &fakeShoko{
		files:       map[int]fakeFile{},
		seriesGroup: map[int]int{},
		episodes:    map[int][2]int{},
		groupNames:  map[int]string{},
		seriesNames: map[int]string{},
		airDates:    map[int]string{101: "2001-01-01", 102: "2002-01-01", 103: "2003-01-01"},
		anidbIDs:    true,
		lists:       lists,
		listCap:     15,
		padding:     "unread",
	}
	for _, series := range []int{101, 102, 103, 201, 202, 203} {
		fake.add(series, series/100)
	}
	for id := 1; id <= 40; id++ {
		fake.add(1000+id, 1000+id)
	}
	return fake
}

// add gives a group a new series with one episode and its file.
func (f *fakeShoko) add(series, group int) {
	f.seriesGroup[series] = group
	f.episodes[series*10] = [2]int{series, 1}
	f.files[series*10] = fakeFile{path: fmt.Sprintf("%d.mkv", series), series: series, episode: series * 10}
}

func (f *fakeShoko) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	total := 0
	for _, count := range f.requests {
		total += count
	}
	return total
}

func (f *fakeShoko) resetRequests() {
	f.update(func() { f.requests = make(map[string]int) })
}

// crawled returns an engine whose snapshot is settled: crawled and swept once.
func crawled(t *testing.T, fake *fakeShoko) (*Engine, string) {
	t.Helper()
	engine, root := newSweepEngine(t, fake)
	if _, err := engine.Step(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if outcome, err := engine.Sweep(context.Background()); err != nil || changedLinks(outcome) != 0 {
		t.Fatalf("sweep after the crawl = %d changed, %v", changedLinks(outcome), err)
	}
	fake.resetRequests()
	return engine, root
}

// written describes every file the plugin keeps in the VFS root, to tell
// whether one was written. Of the snapshot, which says itself when it was
// written, it leaves the file's date out: a sweep moves that.
func written(t *testing.T, root string) string {
	t.Helper()
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		if path := filepath.Join(root, entry.Name()); path == vfs.SnapshotPath(root) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			fmt.Fprintf(&b, "%s %s\n", entry.Name(), data)
		} else if info.Mode().IsRegular() {
			fmt.Fprintln(&b, entry.Name(), info.Size(), info.ModTime().UnixNano())
		}
	}
	return b.String()
}

func snapshotJSON(t *testing.T, engine *Engine) string {
	t.Helper()
	snapshot, err := engine.SnapshotData(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.MarshalIndent(snapshot, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// A sweep that finds nothing reads lists and the groups they cannot vouch for,
// and writes nothing.
func TestSweepWithNothingToFindIsCheap(t *testing.T) {
	// The file list, 3 pages of 42 groups, 4 of 46 series, and the series of
	// the one group whose series share an air date. Shoko 5 lists the AniDB
	// data in 4 pages of its own.
	for lists, want := range map[int]int{5: 1 + 3 + 4 + 4 + 1, 6: 1 + 3 + 4 + 1} {
		t.Run(fmt.Sprintf("Shoko %d", lists), func(t *testing.T) {
			fake := listedLibrary(lists)
			engine, root := crawled(t, fake)
			before := written(t, root)
			for range 3 {
				fake.resetRequests()
				outcome, err := engine.Sweep(context.Background())
				if err != nil || !outcome.Complete || len(outcome.Plan.Entries) != len(fake.files) {
					t.Fatalf("sweep = %+v, %v", outcome, err)
				}
				if got := fake.total(); got != want {
					t.Fatalf("sweep sent %d requests, want %d: %v", got, want, fake.requests)
				}
			}
			if after := written(t, root); after != before {
				t.Fatalf("a sweep with nothing to find wrote files:\n%s\nbefore\n%s", after, before)
			}
		})
	}
}

// The lists send far more than the snapshot stores, and 0.9.2 stored all of it.
// Neither makes a sweep see a change where there is none.
func TestSweepComparesListsAsStored(t *testing.T) {
	ctx := context.Background()
	for lists, want := range map[int]int{5: 1 + 3 + 4 + 4 + 1, 6: 1 + 3 + 4 + 1} {
		t.Run(fmt.Sprintf("Shoko %d", lists), func(t *testing.T) {
			fake := listedLibrary(lists)
			engine, root := newSweepEngine(t, fake)
			if _, err := engine.Step(ctx, 0); err != nil {
				t.Fatal(err)
			}
			sweep := func(engine *Engine, when string, writes bool) {
				t.Helper()
				before := written(t, root)
				fake.resetRequests()
				if _, err := engine.Sweep(ctx); err != nil {
					t.Fatal(err)
				}
				if got := fake.total(); got != want {
					t.Fatalf("the sweep %s sent %d requests, want %d: %v", when, got, want, fake.requests)
				}
				if (written(t, root) != before) != writes {
					t.Fatalf("the sweep %s wrote = %v, want %v", when, !writes, writes)
				}
			}
			sweep(engine, "after the crawl", false)

			// Put the whole records in the snapshot, as 0.9.2 stored them.
			path := vfs.SnapshotPath(root)
			stored, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			whole := readWhole(t, path)
			for id := range whole.Series {
				if whole.Series[id], err = engine.client.Series(ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			for id := range whole.Groups {
				if whole.Groups[id], err = engine.client.Group(ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			for index, file := range whole.Files {
				if whole.Files[index], err = engine.client.File(ctx, file.ID); err != nil {
					t.Fatal(err)
				}
			}
			data, err := json.Marshal(whole)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(string(data), fake.padding) {
				t.Fatal("the fake sent no unread fields")
			}
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			restarted, err := New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap})
			if err != nil {
				t.Fatal(err)
			}
			sweep(restarted, "after an update from 0.9.2", true)
			if info, err := os.Stat(path); err != nil || info.Size() > stored.Size()+100 {
				t.Fatalf("the snapshot has %d bytes, %v, want about %d", info.Size(), err, stored.Size())
			}
			sweep(restarted, "after that", false)
		})
	}
}

// A sweep that finds nothing dates the snapshot, since a plugin that starts
// soon after the last date skips its crawl.
func TestSweepWithNothingToFindDatesTheSnapshot(t *testing.T) {
	ctx := context.Background()
	fake := listedLibrary(6)
	engine, root := crawled(t, fake)
	path := vfs.SnapshotPath(root)
	// As if the engine had committed it an hour ago.
	hourAgo := time.Now().Add(-time.Hour)
	if err := os.Chtimes(path, hourAgo, hourAgo); err != nil {
		t.Fatal(err)
	}
	stamp, _ := stampFile(path)
	engine.view.CommittedAt = hourAgo
	engine.viewStamp, engine.applyStamp = stamp, stamp
	old, err := engine.View()
	if err != nil {
		t.Fatal(err)
	}
	before := written(t, root)
	if _, err := engine.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if written(t, root) != before {
		t.Fatal("the sweep wrote files")
	}
	if !old.CommittedAt.Equal(hourAgo) {
		t.Fatal("the sweep changed a view that others may be reading")
	}
	restarted, err := New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap})
	if err != nil {
		t.Fatal(err)
	}
	for name, engine := range map[string]*Engine{"the engine": engine, "a restarted one": restarted} {
		if info, err := engine.Snapshot(ctx); err != nil || !info.Exists || time.Since(info.CommittedAt) > 5*time.Minute {
			t.Fatalf("%s has the snapshot %+v, %v, want one dated now", name, info, err)
		}
	}
	// Nothing in memory was lost to the new date.
	stamp, _ = stampFile(path)
	if view, err := engine.View(); err != nil || &view.Plan.Entries[0] != &old.Plan.Entries[0] || engine.applyState == nil || engine.applyStamp != stamp {
		t.Fatalf("the engine reads the snapshot again after the sweep, %v", err)
	}
}

// Whatever changed in Shoko, a sweep that reads the lists leaves the same links
// and the same snapshot as one that reads every group.
func TestSweepFromListsMatchesReadingEveryGroup(t *testing.T) {
	changes := map[string]func(f *fakeShoko){
		"new file": func(f *fakeShoko) {
			f.episodes[11] = [2]int{101, 2}
			f.files[11] = fakeFile{path: "new.mkv", series: 101, episode: 11}
		},
		"moved file":   func(f *fakeShoko) { f.files[1010] = fakeFile{path: "sub/moved.mkv", series: 101, episode: 1010} },
		"deleted file": func(f *fakeShoko) { delete(f.files, 1020) },
		"relinked file": func(f *fakeShoko) {
			f.files[1010] = fakeFile{path: "101.mkv", series: 202, episode: 2020}
		},
		"renamed group":  func(f *fakeShoko) { f.groupNames[1005] = "Renamed" },
		"renamed series": func(f *fakeShoko) { f.seriesNames[1005], f.seriesNames[102] = "Renamed", "Renamed too" },
		"season added":   func(f *fakeShoko) { f.airDates[104] = "2001-06-01"; f.add(104, 1) },
		"season without files added": func(f *fakeShoko) {
			f.airDates[104] = "2001-06-01"
			f.seriesGroup[104] = 1
		},
		"season removed": func(f *fakeShoko) { delete(f.seriesGroup, 101); delete(f.files, 1010); delete(f.episodes, 1010) },
		"season without files removed": func(f *fakeShoko) {
			delete(f.files, 1010)
			delete(f.seriesGroup, 101)
		},
		"seasons reordered by date":             func(f *fakeShoko) { f.airDates[103] = "1999-01-01" },
		"seasons reordered with the same date":  func(f *fakeShoko) { f.memberOrder = []int{203, 201, 202} },
		"seasons reordered into the same date":  func(f *fakeShoko) { f.airDates[102] = "2001-01-01"; f.memberOrder = []int{102, 101} },
		"season loses its date":                 func(f *fakeShoko) { f.airDates[101] = "" },
		"season date changes but not the order": func(f *fakeShoko) { f.airDates[103] = "2004-01-01" },
		"series moves to a known group":         func(f *fakeShoko) { f.airDates[103] = "2010-01-01"; f.seriesGroup[103] = 1001 },
		"two groups swap a series":              func(f *fakeShoko) { f.seriesGroup[1001], f.seriesGroup[1002] = 1002, 1001 },
		"series moves to a new group":           func(f *fakeShoko) { f.seriesGroup[103] = 5000 },
		"group merged into another":             func(f *fakeShoko) { f.seriesGroup[1001] = 1002 },
		"new group":                             func(f *fakeShoko) { f.add(1041, 1041) },
		"group hidden":                          func(f *fakeShoko) { f.hiddenSeries = map[int]bool{1003: true} },
		"season hidden":                         func(f *fakeShoko) { f.hiddenSeries = map[int]bool{102: true} },
		"everything renamed": func(f *fakeShoko) {
			for id, group := range f.seriesGroup {
				f.seriesNames[id], f.groupNames[group] = fmt.Sprint("S", id), fmt.Sprint("G", group)
			}
		},
	}
	for name, change := range changes {
		for _, lists := range []int{5, 6} {
			t.Run(fmt.Sprintf("%s, Shoko %d", name, lists), func(t *testing.T) {
				t.Parallel()
				old, listed := listedLibrary(0), listedLibrary(lists)
				oldEngine, oldRoot := crawled(t, old)
				engine, root := crawled(t, listed)
				before := snapshotJSON(t, engine)
				old.update(func() { change(old) })
				listed.update(func() { change(listed) })
				for _, engine := range []*Engine{oldEngine, engine} {
					if _, err := engine.Sweep(context.Background()); err != nil {
						t.Fatal(err)
					}
				}
				if want, got := vfsLinks(t, oldRoot), vfsLinks(t, root); strings.Join(want, "\n") != strings.Join(got, "\n") {
					t.Errorf("links from the lists =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
				}
				after := snapshotJSON(t, engine)
				if want := snapshotJSON(t, oldEngine); after != want {
					t.Errorf("snapshot from the lists differs:\n%s\nwant\n%s", after, want)
				}
				if after == before {
					t.Error("the change did not reach the snapshot")
				}
				if got, limit := listed.total(), old.total()/2; got > limit {
					t.Errorf("the sweep sent %d requests, more than half of the %d without lists", got, old.total())
				}
				// It settles: another sweep has nothing left to do.
				state := written(t, root)
				if _, err := engine.Sweep(context.Background()); err != nil {
					t.Fatal(err)
				}
				if written(t, root) != state {
					t.Error("a second sweep wrote again")
				}
			})
		}
	}
}

// Whatever happens to the lists while they are read, nothing is dropped that
// Shoko still has, and what did change is found.
func TestSweepSurvivesBrokenLists(t *testing.T) {
	drop := func(w http.ResponseWriter) bool {
		w.Header().Set("Content-Length", "5000")
		_, _ = w.Write([]byte(`{"total":46,"list":[`))
		w.(http.Flusher).Flush()
		connection, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = connection.Close()
		}
		return true
	}
	answer := func(status int, body string) func(http.ResponseWriter) bool {
		return func(w http.ResponseWriter) bool {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
			return true
		}
	}
	for name, broken := range map[string]func(http.ResponseWriter) bool{
		"connection dropped mid-page": drop,
		"route missing":               answer(http.StatusNotFound, ""),
		"server error":                answer(http.StatusInternalServerError, "NullReferenceException"),
		"empty list":                  answer(http.StatusOK, `{"total":0,"list":[]}`),
		"empty page":                  answer(http.StatusOK, `{"total":46,"list":[]}`),
		"no body":                     answer(http.StatusOK, ""),
		"proxy page":                  answer(http.StatusOK, "<html>"),
	} {
		for _, path := range []string{"/Group", "/Series", "/Series/AniDB"} {
			for _, page := range []int{1, 2} {
				t.Run(fmt.Sprintf("%s, %s page %d", name, path, page), func(t *testing.T) {
					t.Parallel()
					fake := listedLibrary(5)
					engine, root := crawled(t, fake)
					hit := false
					fake.update(func() {
						fake.groupNames[1005] = "Renamed"
						fake.onList = func(w http.ResponseWriter, got string, number int) bool {
							if got != path || number != page {
								return false
							}
							fake.update(func() { hit = true })
							return broken(w)
						}
					})
					outcome, err := engine.Sweep(context.Background())
					if err != nil {
						t.Fatal(err)
					}
					if !hit {
						t.Fatal("the broken page was not read")
					}
					links := vfsLinks(t, root)
					if len(links) != 46 || !strings.Contains(strings.Join(links, "\n"), "Renamed (2020)/") {
						t.Fatalf("%d links after the sweep, want 46 and the rename: %v", len(links), links)
					}
					// The renamed group's one link moved.
					if changed := changedLinks(outcome); changed > 2 {
						t.Fatalf("the sweep changed %d links", changed)
					}
				})
			}
		}
	}
}

// Series that are added or removed while the pages are read shift the others
// between pages, so some are never listed.
func TestSweepWhileTheListsShift(t *testing.T) {
	for name, shift := range map[string]func(f *fakeShoko){
		"shrinking": func(f *fakeShoko) { delete(f.seriesGroup, 1001); delete(f.files, 10010); delete(f.episodes, 10010) },
		"growing":   func(f *fakeShoko) { f.add(1, 1) },
		"both": func(f *fakeShoko) {
			delete(f.seriesGroup, 1001)
			delete(f.files, 10010)
			delete(f.episodes, 10010)
			f.add(2000, 2000)
		},
	} {
		for _, path := range []string{"/Group", "/Series", "/Series/AniDB"} {
			t.Run(name+" "+path, func(t *testing.T) {
				fake := listedLibrary(5)
				engine, root := crawled(t, fake)
				var once sync.Once
				fake.update(func() {
					fake.onList = func(_ http.ResponseWriter, got string, page int) bool {
						if got == path && page > 1 {
							once.Do(func() { fake.update(func() { shift(fake) }) })
						}
						return false
					}
				})
				if _, err := engine.Sweep(context.Background()); err != nil {
					t.Fatal(err)
				}
				// The file list was read before the change, so the added file
				// waits for the next sweep, but no other link may be gone.
				links := strings.Join(vfsLinks(t, root), "\n")
				for id := range fake.files {
					if id != 10 && id != 20000 && !strings.Contains(links, fmt.Sprintf("[Shoko File=%d]", id)) {
						t.Errorf("the link of file %d is gone", id)
					}
				}
				if _, err := engine.Sweep(context.Background()); err != nil {
					t.Fatal(err)
				}
				if got := vfsLinks(t, root); len(got) != len(fake.files) {
					t.Fatalf("%d links after the next sweep, want %d", len(got), len(fake.files))
				}
			})
		}
	}
}

// A season that joins a group is found when only one of the two lists shows it.
func TestSweepFindsASeasonThatOneListMisses(t *testing.T) {
	join := func(fake *fakeShoko) {
		fake.airDates[104] = "2001-06-01"
		fake.seriesGroup[104] = 1
	}
	for name, change := range map[string]func(fake *fakeShoko){
		"skipped by the list of series": func(fake *fakeShoko) {
			join(fake)
			fake.skippedSeries = 104
		},
		"joined after the list of groups": func(fake *fakeShoko) {
			var once sync.Once
			fake.onList = func(_ http.ResponseWriter, path string, _ int) bool {
				if path == "/Series" {
					once.Do(func() { fake.update(func() { join(fake) }) })
				}
				return false
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			fake := listedLibrary(6)
			engine, _ := crawled(t, fake)
			fake.update(func() { change(fake) })
			if _, err := engine.Sweep(context.Background()); err != nil {
				t.Fatal(err)
			}
			snapshot, err := engine.SnapshotData(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if got := fmt.Sprint(snapshot.GroupSeries[1]); got != "[101 104 102 103]" {
				t.Fatalf("seasons = %s", got)
			}
		})
	}
}

// While daily Shoko's APIv3 is off every route answers 404 with an empty body,
// also when it is turned off in the middle of the lists.
func TestSweepWithAPIv3TurnedOffMidway(t *testing.T) {
	for _, path := range []string{"/Group", "/Series"} {
		fake := listedLibrary(6)
		engine, root := crawled(t, fake)
		before := written(t, root)
		fake.update(func() {
			fake.onList = func(_ http.ResponseWriter, got string, page int) bool {
				if got == path && page == 2 {
					fake.update(func() { fake.apiOff = true })
				}
				return false
			}
		})
		if _, err := engine.Sweep(context.Background()); err == nil {
			t.Fatal("a sweep succeeded while APIv3 was off")
		}
		if len(vfsLinks(t, root)) != 46 || written(t, root) != before {
			t.Fatalf("a sweep changed the VFS while APIv3 was off")
		}
	}
}

// The lists of a server with far more groups than the VFS has would cost more
// than reading the VFS's groups.
func TestSweepSkipsListsThatCostMoreThanTheySave(t *testing.T) {
	fake := listedLibrary(6)
	fake.listCap = 2
	engine, _ := crawled(t, fake)
	if _, err := engine.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if lists := fake.count("/Group") + fake.count("/Series"); lists != 1 {
		t.Fatalf("read %d list pages, want only the one that shows how many there are", lists)
	}
	if fake.count("/Group/1005/Series") != 1 {
		t.Fatal("the groups were not read")
	}
}

// Sweeps read Shoko without the VFS lock, so Apply can commit meanwhile. What
// it applied must stay, and the sweep must still add what it found.
func TestSweepAlongsideApply(t *testing.T) {
	for _, alsoSweepable := range []bool{false, true} {
		fake := listedLibrary(6)
		engine, root := crawled(t, fake)
		var once sync.Once
		applied := make(chan error, 1)
		var committed fileStamp
		fake.update(func() {
			if alsoSweepable {
				fake.groupNames[1005] = "Renamed"
			}
			fake.onList = func(_ http.ResponseWriter, path string, page int) bool {
				if path == "/Series" && page == 2 {
					once.Do(func() {
						fake.update(func() {
							fake.episodes[11] = [2]int{1001, 2}
							fake.files[11] = fakeFile{path: "new.mkv", series: 1001, episode: 11}
						})
						_, err := engine.Apply(context.Background(), Changes{Files: []int{11}})
						committed, _ = stampFile(vfs.SnapshotPath(root))
						applied <- err
					})
				}
				return false
			}
		})
		if _, err := engine.Sweep(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := <-applied; err != nil {
			t.Fatal(err)
		}
		// A sweep that found nothing did not look at what the update brought,
		// so it does not vouch for it either.
		if stamp, _ := stampFile(vfs.SnapshotPath(root)); (stamp != committed) != alsoSweepable {
			t.Fatalf("the sweep changed the snapshot's date = %v, want %v", stamp != committed, alsoSweepable)
		}
		if _, err := engine.Apply(context.Background(), Changes{Series: []int{1002}}); err != nil {
			t.Fatal(err)
		}
		links := strings.Join(vfsLinks(t, root), "\n")
		if !strings.Contains(links, "[Shoko File=11]") || strings.Contains(links, "Renamed (2020)/") != alsoSweepable {
			t.Fatalf("links after a sweep and an update at once =\n%s", links)
		}
		snapshot, err := engine.SnapshotData(context.Background())
		if err != nil || len(snapshot.Files) != 47 {
			t.Fatalf("snapshot has %d files, %v", len(snapshot.Files), err)
		}
	}
}

// Every reconnect starts a sweep, and a connection that keeps dropping starts
// several at once.
func TestManySweepsAtOnce(t *testing.T) {
	fake := listedLibrary(6)
	engine, root := crawled(t, fake)
	storm := func() {
		t.Helper()
		var wg sync.WaitGroup
		errs := make([]error, 8)
		for index := range errs {
			wg.Go(func() { _, errs[index] = engine.Sweep(context.Background()) })
			wg.Go(func() { _, _ = engine.Snapshot(context.Background()) })
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatal(err)
		}
	}
	before := written(t, root)
	storm()
	if written(t, root) != before {
		t.Fatal("sweeps with nothing to find wrote files")
	}
	if got := fake.total(); got != 8*(1+3+4+1) {
		t.Fatalf("8 sweeps sent %d requests", got)
	}
	fake.update(func() { fake.groupNames[1005] = "Renamed" })
	storm()
	if links := vfsLinks(t, root); len(links) != 46 || !strings.Contains(strings.Join(links, "\n"), "Renamed (2020)/") {
		t.Fatalf("links after the storm = %v", links)
	}
}

// A link that could not be made is tried again by every sweep, also when
// nothing changed in Shoko.
func TestSweepWithNothingNewRetriesFailedLinks(t *testing.T) {
	fake := listedLibrary(6)
	engine, root := newSweepEngine(t, fake)
	ctx := context.Background()
	// A file sits where the show folder has to go.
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
	for range 2 {
		if outcome, err := engine.Sweep(ctx); err != nil || len(outcome.Result.Failures) != 1 {
			t.Fatalf("sweep failures = %v, %v, want the link tried again", outcome.Result.Failures, err)
		}
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if links := vfsLinks(t, root); len(links) != 46 {
		t.Fatalf("%d links once the folder could be made, want 46", len(links))
	}
}

// An update whose context ends once its links are made, before it syncs the
// themes, leaves theme pairs unsaved. The next sweep commits again to save
// them, though nothing changed in Shoko.
func TestSweepWithNothingNewSavesThemesAnEarlierCommitDidNot(t *testing.T) {
	fake := listedLibrary(6)
	// Shows only have themes in folders of their own.
	fake.files[10050] = fakeFile{path: "Show/1005.mkv", series: 1005, episode: 10050}
	engine, root := crawled(t, fake)
	pairs := func() string {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(root, ".shokoanime-themes.json"))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	fake.update(func() { fake.groupNames[1005] = "Renamed" })
	ctx, cancel := context.WithCancel(context.Background())
	afterReconcileHook = cancel
	defer func() { afterReconcileHook = nil }()
	outcome, err := engine.Apply(ctx, Changes{Groups: []int{1005}})
	if err != nil || changedLinks(outcome) == 0 || outcome.Result.Themes == nil || len(outcome.Result.Themes.Failures) == 0 {
		t.Fatalf("the update = %+v, %v, want links made and no themes synced", outcome.Result, err)
	}
	if strings.Contains(pairs(), "Renamed") {
		t.Fatal("the theme pairs were saved after the context ended")
	}
	afterReconcileHook = nil
	if _, err := engine.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(pairs(), "Renamed") {
		t.Fatal("the sweep did not save the theme pairs")
	}
	// With nothing left to do, sweeps write nothing again.
	before := written(t, root)
	if _, err := engine.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if written(t, root) != before {
		t.Fatal("a sweep after the themes were saved wrote files")
	}
}

// A sweep repairs the file of theme pairs when it is gone or damaged, though
// nothing changed in Shoko, also as the first one after a restart.
func TestSweepWithNothingNewRepairsTheThemeFile(t *testing.T) {
	fake := listedLibrary(6)
	// Shows only have themes in folders of their own.
	fake.files[10050] = fakeFile{path: "Show/1005.mkv", series: 1005, episode: 10050}
	engine, root := crawled(t, fake)
	path := filepath.Join(root, ".shokoanime-themes.json")
	pairs := func() string {
		var state struct {
			Pairs []map[string]string `json:"pairs"`
		}
		if data, err := os.ReadFile(path); err != nil || json.Unmarshal(data, &state) != nil {
			return ""
		}
		return fmt.Sprint(state.Pairs)
	}
	want := pairs()
	if !strings.Contains(want, "Group 1005") {
		t.Fatalf("pairs = %s, want one for group 1005", want)
	}
	damage := map[string]func() error{
		"missing":  func() error { return os.Remove(path) },
		"corrupt":  func() error { return os.WriteFile(path, []byte("{"), 0o644) },
		"no pairs": func() error { return os.WriteFile(path, []byte(`{"version":1,"pairs":[]}`), 0o644) },
	}
	for name, breakIt := range damage {
		for _, restart := range []bool{false, true} {
			if restart {
				var err error
				if engine, err = New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap}); err != nil {
					t.Fatal(err)
				}
			}
			if err := breakIt(); err != nil {
				t.Fatal(err)
			}
			if _, err := engine.Sweep(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got := pairs(); got != want {
				t.Errorf("%s, restart %v: pairs = %s, want %s", name, restart, got, want)
			}
			before := written(t, root)
			if _, err := engine.Sweep(context.Background()); err != nil {
				t.Fatal(err)
			}
			if written(t, root) != before {
				t.Errorf("%s, restart %v: a sweep after the repair wrote files", name, restart)
			}
		}
	}
}

// A sweep reports a change journal it cannot read, though it has no change to
// add to it.
func TestSweepWithNothingNewReportsABadJournal(t *testing.T) {
	engine, root := crawled(t, listedLibrary(6))
	if err := os.WriteFile(vfs.ChangeJournalPath(root), []byte("{\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Sweep(context.Background()); err == nil || !strings.Contains(err.Error(), "change journal") {
		t.Fatalf("Sweep = %v, want an error about the change journal", err)
	}
}

// A process that has just started cannot tell how the VFS was planned, so its
// first sweep commits, and the ones after it do not.
func TestFirstSweepOfAProcessCommits(t *testing.T) {
	fake := listedLibrary(6)
	engine, root := crawled(t, fake)
	restarted, err := New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap})
	if err != nil {
		t.Fatal(err)
	}
	for sweep, commits := range []bool{true, false, false} {
		before := written(t, root)
		if _, err := restarted.Sweep(context.Background()); err != nil {
			t.Fatal(err)
		}
		if (written(t, root) != before) != commits {
			t.Fatalf("sweep %d after the restart wrote = %v, want %v", sweep+1, !commits, commits)
		}
	}
	// A manifest that is gone is written again, with every link in it.
	if err := os.Remove(vfs.ManifestPath(root)); err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(vfs.ManifestPath(root)); err != nil {
		t.Fatal(err)
	}
}
