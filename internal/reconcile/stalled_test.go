package reconcile

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// A crawl without a time budget must end when one lookup never gets an answer.
func TestStepEndsWhenALookupKeepsTimingOut(t *testing.T) {
	fake := listedLibrary(6)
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
