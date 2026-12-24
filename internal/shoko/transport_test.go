package shoko

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
)

// Connections are kept for every worker, and clients share them, so replacing a
// client, as saving the settings does, leaves none behind.
func TestClientsShareAConnectionPerWorker(t *testing.T) {
	var connections atomic.Int32
	var arrived atomic.Int32
	var rounds [5]chan struct{}
	for i := range rounds {
		rounds[i] = make(chan struct{})
	}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Answer only once every worker's request is here.
		n := int(arrived.Add(1)) - 1
		if n%defaultConcurrency == defaultConcurrency-1 {
			close(rounds[n/defaultConcurrency])
		}
		<-rounds[n/defaultConcurrency]
		_, _ = io.WriteString(w, `{"ID":1}`)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.Start()
	defer server.Close()
	for range rounds {
		client, err := NewClient(Config{BaseURL: server.URL, APIKey: "key"})
		if err != nil {
			t.Fatal(err)
		}
		var workers sync.WaitGroup
		for range defaultConcurrency {
			workers.Go(func() {
				if _, err := client.CurrentUser(context.Background()); err != nil {
					t.Error(err)
				}
			})
		}
		workers.Wait()
	}
	if got := connections.Load(); got != defaultConcurrency {
		t.Fatalf("%d connections for %d clients of %d workers, want %d", got, len(rounds), defaultConcurrency, defaultConcurrency)
	}
}
