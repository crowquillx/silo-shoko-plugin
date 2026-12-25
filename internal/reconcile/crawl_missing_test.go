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
