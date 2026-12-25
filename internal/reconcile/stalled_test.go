package reconcile

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// A crawl without a time budget must end when one lookup never gets an answer.
func TestStepEndsWhenALookupKeepsTimingOut(t *testing.T) {
	// Without the lists, which would answer the lookup that hangs.
	fake := listedLibrary(0)
	engine, _ := newSweepEngine(t, fake)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/Series/1005") {
			<-r.Context().Done()
			return
		}
		fake.handler(w, r)
	}))
	defer server.Close()
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key", HTTPClient: &http.Client{Timeout: time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	engine.client = client
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if outcome, err := engine.Step(ctx, 0); err == nil || ctx.Err() != nil {
		t.Fatalf("complete = %v, %v, want an error well before the deadline", outcome.Complete, err)
	}
}

// Folders without files are progress, not lookups that time out.
func TestStepReadsManyEmptyFolders(t *testing.T) {
	fake := listedLibrary(6)
	engine, root := newSweepEngine(t, fake)
	// The files are in the last of the folders.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/v3")
		switch {
		case path == "/ManagedFolder":
			folders := make([]map[string]any, 0, 9)
			for id := 1; id <= 9; id++ {
				folders = append(folders, map[string]any{"id": id, "name": "a", "path": "/x"})
			}
			json.NewEncoder(w).Encode(folders)
		case path == "/ManagedFolder/9/File":
			r.URL.Path = "/api/v3/ManagedFolder/1/File"
			fake.handler(w, r)
		case strings.HasPrefix(path, "/ManagedFolder/"):
			json.NewEncoder(w).Encode(map[string]any{"total": 0, "list": []any{}})
		default:
			fake.handler(w, r)
		}
	}))
	defer server.Close()
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	engine.client = client
	engine.folderIDs = []int{1, 2, 3, 4, 5, 6, 7, 8, 9}
	outcome, err := engine.Step(context.Background(), 0)
	if err != nil || !outcome.Complete {
		t.Fatalf("complete = %v, %v", outcome.Complete, err)
	}
	if len(vfsLinks(t, root)) == 0 {
		t.Fatal("no links")
	}
}
