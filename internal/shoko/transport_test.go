package shoko

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

// cutReply sends half of a reply and closes the connection, or on HTTP/2 resets
// the stream.
func cutReply(w http.ResponseWriter) {
	w.Header().Set("Content-Length", "20")
	_, _ = io.WriteString(w, `{"ID":1,"U`)
	_ = http.NewResponseController(w).Flush()
	panic(http.ErrAbortHandler)
}

func droppingClient(t *testing.T, http2 bool, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = http2
	cfg := Config{APIKey: "key"}
	if http2 {
		server.StartTLS()
		own := transport.Clone()
		own.TLSClientConfig.RootCAs = x509.NewCertPool()
		own.TLSClientConfig.RootCAs.AddCert(server.Certificate())
		t.Cleanup(own.CloseIdleConnections)
		cfg.HTTPClient = &http.Client{Transport: own}
	} else {
		server.Start()
	}
	t.Cleanup(server.Close)
	cfg.BaseURL = server.URL
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestReadsAreRetriedWhenTheConnectionDrops(t *testing.T) {
	for _, tc := range []struct {
		name  string
		http2 bool
		drop  func(http.ResponseWriter)
	}{
		{"half a reply", false, cutReply},
		{"no reply", false, func(http.ResponseWriter) { panic(http.ErrAbortHandler) }},
		{"half a reply on HTTP/2", true, cutReply},
		{"no reply on HTTP/2", true, func(http.ResponseWriter) { panic(http.ErrAbortHandler) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests, drops atomic.Int32
			drops.Store(maxRetries)
			client := droppingClient(t, tc.http2, func(w http.ResponseWriter, r *http.Request) {
				if tc.http2 != (r.ProtoMajor == 2) {
					t.Errorf("request used %s", r.Proto)
				}
				if requests.Add(1) <= drops.Load() {
					tc.drop(w)
				}
				_, _ = io.WriteString(w, `{"ID":1,"Username":"me"}`)
			})
			user, err := client.CurrentUser(context.Background())
			if err != nil || user.Username != "me" || requests.Load() != maxRetries+1 {
				t.Fatalf("user = %+v, err = %v after %d requests", user, err, requests.Load())
			}

			// A server that always drops the connection is given up on. Go
			// itself sends a request again on a kept connection that closed.
			client.httpClient.CloseIdleConnections()
			requests.Store(0)
			drops.Store(1000)
			if _, err := client.CurrentUser(context.Background()); err == nil {
				t.Fatal("no error from a server that drops every connection")
			}
			if requests.Load() != maxRetries+1 {
				t.Fatalf("%d requests, want %d", requests.Load(), maxRetries+1)
			}
		})
	}
}

func TestOnlyDroppedReadsAreRetried(t *testing.T) {
	var requests atomic.Int32
	drop, status := true, http.StatusOK
	client := droppingClient(t, false, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if drop {
			cutReply(w)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"ID":`)
	})
	ctx := context.Background()
	if err := client.MarkEpisodeWatched(ctx, 1); err == nil || requests.Load() != 1 {
		t.Fatalf("a dropped write = %v after %d requests, want an error after 1", err, requests.Load())
	}
	drop = false
	requests.Store(0)
	if _, err := client.CurrentUser(ctx); err == nil || requests.Load() != 1 {
		t.Fatalf("a reply that is not JSON = %v after %d requests, want an error after 1", err, requests.Load())
	}
	for _, status = range []int{http.StatusUnauthorized, http.StatusNotFound, http.StatusInternalServerError, http.StatusServiceUnavailable} {
		requests.Store(0)
		var httpErr *HTTPError
		if _, err := client.CurrentUser(ctx); !errors.As(err, &httpErr) || requests.Load() != 1 {
			t.Fatalf("HTTP %d = %v after %d requests, want an HTTP error after 1", status, err, requests.Load())
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func fakeTransportClient(t *testing.T, timeout time.Duration, trip roundTripFunc) *Client {
	t.Helper()
	client, err := NewClient(Config{BaseURL: "http://shoko.test", APIKey: "key", HTTPClient: &http.Client{Timeout: timeout, Transport: trip}})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// Shoko being off, or not answering, is reported by the first attempt.
func TestReadsAreNotRetriedWhenShokoIsOff(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	attempts := 0
	client := fakeTransportClient(t, 45*time.Second, func(*http.Request) (*http.Response, error) {
		attempts++
		_, err := net.Dial("tcp", address)
		return nil, err
	})
	if _, err := client.ManagedFolders(context.Background()); err == nil || attempts != 1 {
		t.Fatalf("refused connection = %v after %d attempts, want an error after 1", err, attempts)
	}

	attempts = 0
	client = fakeTransportClient(t, 20*time.Millisecond, func(r *http.Request) (*http.Response, error) {
		attempts++
		<-r.Context().Done()
		return nil, r.Context().Err()
	})
	if _, err := client.ManagedFolders(context.Background()); err == nil || attempts != 1 {
		t.Fatalf("hanging server = %v after %d attempts, want an error after 1", err, attempts)
	}
}

func TestRetriesDoNotMultiplyTheWait(t *testing.T) {
	// Every attempt must end when the first would have.
	var started, deadlines []time.Time
	client := fakeTransportClient(t, 45*time.Second, func(r *http.Request) (*http.Response, error) {
		deadline, _ := r.Context().Deadline()
		started, deadlines = append(started, time.Now()), append(deadlines, deadline)
		return nil, io.ErrUnexpectedEOF
	})
	if _, err := client.CurrentUser(context.Background()); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want the dropped connection", err)
	}
	if len(deadlines) != maxRetries+1 {
		t.Fatalf("%d attempts, want %d", len(deadlines), maxRetries+1)
	}
	for i := 1; i < len(deadlines); i++ {
		if later, waited := deadlines[i].Sub(deadlines[0]), started[i].Sub(started[0]); later > waited/2 {
			t.Errorf("attempt %d started %v after the first and may end %v after it", i+1, waited, later)
		}
	}

	// A server that answers slowly and then drops is not asked again.
	old := retryWindow
	retryWindow = 0
	defer func() { retryWindow = old }()
	deadlines = nil
	if _, err := client.CurrentUser(context.Background()); err == nil || len(deadlines) != 1 {
		t.Fatalf("slow drop = %v after %d attempts, want an error after 1", err, len(deadlines))
	}
}

func TestCanceledReadIsNotRetried(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	attempts := 0
	client := fakeTransportClient(t, 0, func(*http.Request) (*http.Response, error) {
		attempts++
		time.AfterFunc(5*time.Millisecond, cancel) // during the wait before the retry
		return nil, io.ErrUnexpectedEOF
	})
	if _, err := client.CurrentUser(ctx); !errors.Is(err, context.Canceled) || attempts != 1 {
		t.Fatalf("err = %v after %d attempts, want context.Canceled after 1", err, attempts)
	}
}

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

func TestReplyCutOffIsUnreachable(t *testing.T) {
	for _, http2 := range []bool{false, true} {
		client := droppingClient(t, http2, func(w http.ResponseWriter, _ *http.Request) { cutReply(w) })
		if _, err := client.EpisodeWatched(context.Background(), 1); err == nil || !IsUnreachable(err) {
			t.Errorf("HTTP/2 %t: IsUnreachable(%v) = false, want true", http2, err)
		}
	}
}

// A server that shuts down announces it with a GOAWAY and may close the
// connection before it has sent a whole reply. That is a dropped connection
// too.
func TestReadIsRetriedWhenTheServerGoesAway(t *testing.T) {
	const reply = `{"IDs":{"ID":7}}`
	var conns atomic.Int32
	server := httptest.NewUnstartedServer(nil)
	server.TLS = &tls.Config{NextProtos: []string{"h2"}}
	server.Config.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){
		"h2": func(_ *http.Server, conn *tls.Conn, _ http.Handler) {
			defer conn.Close()
			first := conns.Add(1) == 1
			if _, err := io.ReadFull(conn, make([]byte, len(http2.ClientPreface))); err != nil {
				return
			}
			framer := http2.NewFramer(conn, conn)
			framer.WriteSettings()
			for {
				frame, err := framer.ReadFrame()
				if err != nil {
					return
				}
				request, ok := frame.(*http2.HeadersFrame)
				if !ok {
					continue
				}
				var header bytes.Buffer
				hpack.NewEncoder(&header).WriteField(hpack.HeaderField{Name: ":status", Value: "200"})
				framer.WriteHeaders(http2.HeadersFrameParam{StreamID: request.StreamID, BlockFragment: header.Bytes(), EndHeaders: true})
				if first {
					framer.WriteData(request.StreamID, false, []byte(reply[:5]))
					framer.WriteGoAway(request.StreamID, http2.ErrCodeNo, nil)
					return
				}
				framer.WriteData(request.StreamID, true, []byte(reply))
			}
		},
	}
	server.StartTLS()
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	client, err := NewClient(Config{BaseURL: server.URL, APIKey: "key", HTTPClient: &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}, ForceAttemptHTTP2: true},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if series, err := client.Series(context.Background(), 7); err != nil || series.IDs.ID != 7 {
		t.Fatalf("series = %+v, %v", series.IDs, err)
	}
	if got := conns.Load(); got != 2 {
		t.Fatalf("%d connections, want the read sent again on a second", got)
	}
}

// An error that Shoko replied with is not a dropped connection, even if it
// quotes the text of one.
func TestErrorReplyThatQuotesAGoAwayIsNotRetried(t *testing.T) {
	var requests atomic.Int32
	client := droppingClient(t, false, func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		http.Error(w, goAwayMessage, http.StatusBadGateway)
	})
	var reply *HTTPError
	if _, err := client.Series(context.Background(), 7); !errors.As(err, &reply) {
		t.Fatalf("error = %v, want Shoko's reply", err)
	}
	if got := requests.Load(); got != 1 {
		t.Fatalf("%d requests, want 1", got)
	}
}
