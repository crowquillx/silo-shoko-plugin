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
	for _, status := range []int{http.StatusNotFound, http.StatusForbidden} {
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
						http.Error(w, `"No entry for the given ID"`, status)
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
