package reconcile

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// A crawl keeps the file list it read. When Shoko then says it has no series,
// group or episode from that list, or does not let the user see it, the crawl
// must leave it out and finish: every later step would ask for it again.
func TestStepLeavesOutWhatShokoNoLongerHas(t *testing.T) {
	for status, message := range map[int]string{
		http.StatusNotFound:  "No Series entry for the given seriesID",
		http.StatusForbidden: "Accessing Series is not allowed for the current user",
	} {
		for _, tt := range []struct {
			path  string
			links int
		}{
			{"/Series/2", 2}, {"/Series/2/Episode", 2}, {"/Group/2", 3}, {"/Group/2/Series", 3}, {"/Episode/102", 2},
		} {
			t.Run(fmt.Sprintf("%d%s", status, strings.ReplaceAll(tt.path, "/", " ")), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					path := strings.TrimPrefix(r.URL.Path, "/api/v3")
					if path == tt.path {
						http.Error(w, message, status)
						return
					}
					var id int
					switch {
					case path == "/ManagedFolder":
						fmt.Fprint(w, `[{"id":1,"name":"a","path":"/x"}]`)
					case path == "/ManagedFolder/1/File":
						var files []string
						for i := 1; i <= 3; i++ {
							files = append(files, fmt.Sprintf(`{"id":%d,"locations":[{"managedFolderId":1,"relativePath":"f%d.mkv","isAccessible":true}],"seriesIds":[{"seriesId":{"id":%d},"episodeIds":[{"id":%d}]}]}`, i, i, i, i+100))
						}
						fmt.Fprintf(w, `{"total":3,"list":[%s]}`, strings.Join(files, ","))
					case strings.HasPrefix(path, "/Episode/"):
						fmt.Sscanf(path, "/Episode/%d", &id)
						fmt.Fprintf(w, `{"ids":{"id":%d,"parentSeries":%d},"name":"e","aniDB":{"type":"Episode","episodeNumber":1}}`, id, id-100)
					case strings.HasSuffix(path, "/Episode"):
						fmt.Fprint(w, `{"total":0,"list":[]}`)
					case strings.HasPrefix(path, "/Series/"):
						fmt.Sscanf(path, "/Series/%d", &id)
						fmt.Fprintf(w, `{"ids":{"id":%d,"parentGroup":%d},"name":"S%d","aniDB":{"type":"TV","airDate":"2020-01-01"}}`, id, id, id)
					case strings.HasSuffix(path, "/Series"):
						fmt.Sscanf(path, "/Group/%d", &id)
						fmt.Fprintf(w, `[{"ids":{"id":%d,"parentGroup":%d},"name":"S%d","aniDB":{"type":"TV","airDate":"2020-01-01"}}]`, id, id, id)
					default:
						fmt.Sscanf(path, "/Group/%d", &id)
						fmt.Fprintf(w, `{"ids":{"id":%d},"name":"S%d"}`, id, id)
					}
				}))
				defer server.Close()
				client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
				if err != nil {
					t.Fatal(err)
				}
				source := t.TempDir()
				reconciler, err := vfs.NewReconciler(vfs.Config{Root: filepath.Join(t.TempDir(), "vfs"), AllowedSourceRoots: []string{source}})
				if err != nil {
					t.Fatal(err)
				}
				engine, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: source}})
				if err != nil {
					t.Fatal(err)
				}
				outcome, err := engine.Step(context.Background(), 0)
				if err != nil {
					t.Fatal(err)
				}
				if !outcome.Complete || len(outcome.Plan.Entries) != tt.links {
					t.Fatalf("complete = %v, links = %d, want %d", outcome.Complete, len(outcome.Plan.Entries), tt.links)
				}
			})
		}
	}
}

// refusals are answers to a lookup that say nothing about the entry asked for,
// apart from the last two: those are Shoko's own words.
var refusals = map[string]struct {
	status int
	body   string
}{
	"403 empty":   {http.StatusForbidden, ""},
	"403 HTML":    {http.StatusForbidden, "<html>403 Forbidden</html>"},
	"403 text":    {http.StatusForbidden, "Access denied"},
	"404 empty":   {http.StatusNotFound, ""},
	"404 text":    {http.StatusNotFound, "404 page not found"},
	"404 JSON":    {http.StatusNotFound, `{"error":"not found"}`},
	"403 Shoko's": {http.StatusForbidden, "Accessing Series is not allowed for the current user"},
	"404 Shoko's": {http.StatusNotFound, "No Series entry for the given seriesID"},
}

func isList(path string) bool { return strings.HasPrefix(path, "/ManagedFolder") }

// Refusing every lookup, for whatever reason, must not cost the VFS a link:
// not in a new crawl, not in one that is resumed while its lists are refused
// too, and not in a check.
func TestRefusedLookupsKeepTheVFS(t *testing.T) {
	ctx := context.Background()
	for name, refusal := range refusals {
		for _, tt := range []struct {
			name    string
			refused func(path string) bool
			run     func(*Engine) (Outcome, error)
		}{
			{"crawl", func(path string) bool { return !isList(path) }, func(e *Engine) (Outcome, error) { return e.Step(ctx, 0) }},
			{"groups", func(path string) bool { return strings.HasPrefix(path, "/Group") }, func(e *Engine) (Outcome, error) { return e.Step(ctx, 0) }},
			{"check", func(path string) bool { return !isList(path) }, func(e *Engine) (Outcome, error) { return e.Sweep(ctx) }},
			{"event", func(path string) bool { return !isList(path) }, func(e *Engine) (Outcome, error) {
				return e.Apply(ctx, Changes{Series: []int{1005, 1006, 1007, 1008, 1009, 1010, 1011}})
			}},
		} {
			t.Run(name+" "+tt.name, func(t *testing.T) {
				fake := listedLibrary(6)
				engine, root := crawled(t, fake)
				links, manifest := vfsLinks(t, root), readFile(t, vfs.ManifestPath(root))
				fake.update(func() {
					fake.refuse = func(path string) (int, string) {
						if tt.refused(path) {
							return refusal.status, refusal.body
						}
						return 0, ""
					}
				})
				if outcome, err := tt.run(engine); err == nil {
					t.Fatalf("no error, complete = %v, skipped %d", outcome.Complete, len(outcome.Skipped))
				}
				if got := vfsLinks(t, root); len(got) != len(links) || readFile(t, vfs.ManifestPath(root)) != manifest {
					t.Fatalf("%d links are left of %d", len(got), len(links))
				}
				fake.update(func() { fake.refuse = nil })
				if outcome, err := engine.Step(ctx, 0); err != nil || !outcome.Complete || len(outcome.Plan.Entries) != len(links) {
					t.Fatalf("crawl afterwards = %d links, %v, want %d", len(outcome.Plan.Entries), err, len(links))
				}
			})
		}
		t.Run(name+" resumed crawl", func(t *testing.T) {
			fake := listedLibrary(6)
			engine, root := crawled(t, fake)
			links := vfsLinks(t, root)
			listed, down := false, true
			fake.update(func() {
				fake.refuse = func(path string) (int, string) {
					listed = listed || !isList(path)
					if listed && down {
						return refusal.status, refusal.body
					}
					return 0, ""
				}
			})
			for range 3 {
				if outcome, err := engine.Step(ctx, 0); err == nil {
					t.Fatalf("no error, complete = %v", outcome.Complete)
				}
				if got := vfsLinks(t, root); len(got) != len(links) {
					t.Fatalf("%d links are left of %d", len(got), len(links))
				}
			}
			fake.update(func() { down = false })
			if outcome, err := engine.Step(ctx, 0); err != nil || !outcome.Complete || len(vfsLinks(t, root)) != len(links) {
				t.Fatalf("crawl afterwards: complete = %v, %d links, %v", outcome.Complete, len(vfsLinks(t, root)), err)
			}
		})
	}
}

// Shows that were deleted after a crawl read its lists are gone from the lists
// too when it reads them again, so however many they are, the crawl finishes,
// with what was added meanwhile.
func TestCrawlReadsItsListsAgainWhenShowsAreGone(t *testing.T) {
	fake := listedLibrary(6)
	engine, _ := crawled(t, fake)
	first := true
	fake.update(func() {
		fake.refuse = func(path string) (int, string) {
			if first && !isList(path) {
				first = false
				for series := 1005; series < 1035; series++ {
					delete(fake.seriesGroup, series)
					for id, file := range fake.files {
						if file.series == series {
							delete(fake.files, id)
							delete(fake.episodes, file.episode)
						}
					}
				}
				fake.add(2000, 2000)
			}
			return 0, ""
		}
	})
	outcome, err := engine.Step(context.Background(), 0)
	if err != nil || !outcome.Complete || len(outcome.Plan.Entries) != len(fake.files) {
		t.Fatalf("complete = %v, %d links, %v, want %d links", outcome.Complete, len(outcome.Plan.Entries), err, len(fake.files))
	}
}

// A check drops any number of shows whose files are gone as well.
func TestSweepDropsManyDeletedShows(t *testing.T) {
	fake := listedLibrary(6)
	engine, _ := crawled(t, fake)
	fake.update(func() {
		for id, file := range fake.files {
			if file.series >= 1005 && file.series < 1035 {
				delete(fake.files, id)
				delete(fake.episodes, file.episode)
				delete(fake.seriesGroup, file.series)
			}
		}
	})
	outcome, err := engine.Sweep(context.Background())
	if err != nil || len(outcome.Plan.Entries) != len(fake.files) {
		t.Fatalf("%d links, %v, want %d", len(outcome.Plan.Entries), err, len(fake.files))
	}
}

// refuseOnly answers the given paths, and those under them, as Shoko does for
// what the API key's user may not see.
func refuseOnly(paths ...string) func(string) (int, string) {
	return func(path string) (int, string) {
		for _, refused := range paths {
			if path == refused || strings.HasPrefix(path, refused+"/") {
				return http.StatusForbidden, "Accessing it is not allowed for the current user"
			}
		}
		return 0, ""
	}
}

// Stable Shoko hides a group from a user who may not see one of its series, but
// lists the files of both. The series that are visible get folders of their
// own, and that must not count as a loss in every later crawl and check.
func TestCrawlsAndChecksGoOnWithHiddenGroups(t *testing.T) {
	ctx := context.Background()
	fake := &fakeShoko{files: map[int]fakeFile{}, seriesGroup: map[int]int{}, episodes: map[int][2]int{}, groupNames: map[int]string{}, lists: 5}
	for id := 1; id <= 20; id++ {
		fake.add(100+id, (id+1)/2)
	}
	var hidden []string
	for group := 1; group <= 4; group++ {
		series := 100 + 2*group
		hidden = append(hidden, fmt.Sprintf("/Group/%d", group), fmt.Sprintf("/Series/%d", series), fmt.Sprintf("/Episode/%d", 10*series))
	}
	fake.refuse = refuseOnly(hidden...)
	// The lists leave out what this user may not see, too.
	fake.skipped = map[string]bool{}
	for _, path := range hidden {
		fake.skipped[path] = true
	}
	engine, _ := newSweepEngine(t, fake)
	for run, want := 1, 16; run <= 4; run++ {
		step := func() (Outcome, error) { return engine.Step(ctx, 0) }
		if run%2 == 0 {
			step = func() (Outcome, error) { return engine.Sweep(ctx) }
		}
		outcome, err := step()
		if err != nil || !outcome.Complete || len(outcome.Plan.Entries) != want {
			t.Fatalf("run %d: %d links, %v, want %d", run, len(outcome.Plan.Entries), err, want)
		}
		want++
		fake.update(func() { fake.add(200+run, 200+run) })
	}
}

// Files that Shoko matched to other series are not lost, even if it then
// deletes the series they were in.
func TestFilesMovedToOtherSeriesAreNoLoss(t *testing.T) {
	ctx := context.Background()
	fake := smallLibrary(10)
	engine, root := crawled(t, fake)
	fake.update(func() {
		var gone []string
		for id := 1; id <= 3; id++ {
			fake.add(100+id, 100+id)
			delete(fake.files, (100+id)*10)
			fake.files[id*10] = fakeFile{path: fmt.Sprintf("%d.mkv", id), series: 100 + id, episode: (100 + id) * 10}
			gone = append(gone, fmt.Sprintf("/Series/%d", id), fmt.Sprintf("/Group/%d", id))
		}
		fake.refuse = refuseOnly(gone...)
	})
	if _, err := engine.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(vfsLinks(t, root)); got != 10 {
		t.Fatalf("%d links, want 10", got)
	}
}

// One reply that is not Shoko's own is enough to stop a crawl or a check, and
// costs no link.
func TestOneRefusalThatIsNotShokosIsAnError(t *testing.T) {
	ctx := context.Background()
	for name, refusal := range refusals {
		if strings.HasSuffix(name, "Shoko's") {
			continue
		}
		fake := listedLibrary(0)
		engine, root := crawled(t, fake)
		links := len(vfsLinks(t, root))
		fake.update(func() {
			fake.refuse = func(path string) (int, string) {
				if path == "/Series/1005" || path == "/Group/1005" {
					return refusal.status, refusal.body
				}
				return 0, ""
			}
		})
		if _, err := engine.Sweep(ctx); err == nil {
			t.Errorf("%s: a check gave no error", name)
		}
		if _, err := engine.Step(ctx, 0); err == nil {
			t.Errorf("%s: a crawl gave no error", name)
		}
		if got := len(vfsLinks(t, root)); got != links {
			t.Errorf("%s: %d links are left of %d", name, got, links)
		}
	}
}

// smallLibrary has the given number of groups of one series each.
func smallLibrary(shows int) *fakeShoko {
	fake := &fakeShoko{files: map[int]fakeFile{}, seriesGroup: map[int]int{}, episodes: map[int][2]int{}, groupNames: map[int]string{}}
	for id := 1; id <= shows; id++ {
		fake.add(id, id)
	}
	return fake
}

// However small the library, all of its shows are not lost at once, and a first
// crawl does not end with an empty VFS.
func TestRefusingEveryShowOfASmallLibrary(t *testing.T) {
	ctx := context.Background()
	all := refuseOnly("/Series", "/Group", "/Episode")
	for _, shows := range []int{1, 2} {
		fake := smallLibrary(shows)
		engine, root := newSweepEngine(t, fake)
		fake.refuse = all
		if outcome, err := engine.Step(ctx, 0); err == nil {
			t.Fatalf("first crawl of %d: complete = %v, no error", shows, outcome.Complete)
		}
		fake.update(func() { fake.refuse = nil })
		if _, err := engine.Step(ctx, 0); err != nil {
			t.Fatal(err)
		}
		// Only the groups: the plan still has a link for every file.
		for _, refuse := range []func(string) (int, string){all, refuseOnly("/Group")} {
			fake.update(func() { fake.refuse = refuse })
			before := strings.Join(vfsLinks(t, root), "\n")
			if _, err := engine.Sweep(ctx); err == nil {
				t.Fatalf("a check of %d gave no error", shows)
			}
			if _, err := engine.Step(ctx, 0); err == nil {
				t.Fatalf("a crawl of %d gave no error", shows)
			}
			if strings.Join(vfsLinks(t, root), "\n") != before {
				t.Fatalf("the links of %d shows changed", shows)
			}
		}
	}
}

// What one check left out has nothing to do with the next.
func TestSkippedEntriesAreForgottenByTheNextCheck(t *testing.T) {
	ctx := context.Background()
	fake := listedLibrary(0)
	engine, _ := crawled(t, fake)
	for round := range 3 {
		fake.update(func() {
			fake.refuse = refuseOnly(fmt.Sprintf("/Series/%d", 1005+round), fmt.Sprintf("/Group/%d", 1005+round))
			fake.groupNames[1030] = fmt.Sprintf("Renamed %d", round)
		})
		outcome, err := engine.Sweep(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range outcome.Skipped {
			if !strings.HasSuffix(entry, fmt.Sprint(1005+round)) {
				t.Fatalf("round %d: skipped %v", round, outcome.Skipped)
			}
		}
	}
}

// Links that go for a reason of their own are not blamed on an entry that
// happens to be left out in the same crawl.
func TestLossesAreCountedOnlyForWhatWasLeftOut(t *testing.T) {
	fake := listedLibrary(0)
	engine, _ := crawled(t, fake)
	fake.update(func() {
		fake.refuse = refuseOnly("/Series/1005", "/Group/1005")
		// Fifteen files are matched to an episode of another show.
		for series := 1010; series < 1025; series++ {
			file := fake.files[series*10]
			file.series, file.episode = 1030, 10300
			fake.files[series*10] = file
		}
	})
	outcome, err := engine.Step(context.Background(), 0)
	if err != nil || !outcome.Complete {
		t.Fatalf("complete = %v, %v", outcome.Complete, err)
	}
}

// A Shoko that lists no files has lost its data more likely than its shows.
func TestNoFilesAtAllKeepsTheVFS(t *testing.T) {
	ctx := context.Background()
	for shows, kept := range map[int]bool{2: false, 3: true} {
		fake := smallLibrary(shows)
		engine, root := newSweepEngine(t, fake)
		if _, err := engine.Step(ctx, 0); err != nil {
			t.Fatal(err)
		}
		fake.update(func() {
			clear(fake.files)
			clear(fake.seriesGroup)
			clear(fake.episodes)
		})
		_, sweepErr := engine.Sweep(ctx)
		_, stepErr := engine.Step(ctx, 0)
		if (sweepErr != nil) != kept || (stepErr != nil) != kept {
			t.Fatalf("%d shows: check = %v, crawl = %v", shows, sweepErr, stepErr)
		}
		if left := len(vfsLinks(t, root)); (left == shows) != kept || !kept && left != 0 {
			t.Fatalf("%d shows: %d links are left", shows, left)
		}
	}
}
