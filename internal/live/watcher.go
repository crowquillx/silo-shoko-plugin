package live

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/signalr"
)

// Handler does the work that Shoko's events call for.
type Handler interface {
	// Connected is called after each successful connection. reconnect is
	// false for the first one. Events sent while the watcher was not
	// connected are lost, so this is where to catch up on them. It runs
	// alongside reading events, so it may block, for example on a lock a
	// crawl holds, without the server's buffer for this client filling up.
	Connected(ctx context.Context, reconnect bool)
	// Apply is called with the merged work of a burst of events. Calls never
	// overlap; events that arrive meanwhile wait for the next call. It returns
	// the work that could not be done and should be tried again, which comes
	// back in a later call, after a delay that grows with each failure.
	Apply(ctx context.Context, batch Batch) (retry Batch)
}

// Config configures a Watcher.
type Config struct {
	BaseURL string
	APIKey  string
	// Quiet is how long events must stop before a batch is applied, so an
	// import of many files becomes one batch.
	Quiet time.Duration
	// MaxDelay bounds how long a batch can wait while events keep arriving.
	MaxDelay time.Duration
	// RetryDelay is how long work a handler returned waits before it is tried
	// again. It doubles with each failure in a row, up to MaxRetryDelay.
	RetryDelay    time.Duration
	MaxRetryDelay time.Duration
	// Logf reports connection problems.
	Logf func(format string, args ...any)
	// OnEvent, if set, is called for every event Shoko sends.
	OnEvent func(target string)
	// OnDisconnect, if set, is called when a connection attempt or an open
	// connection fails.
	OnDisconnect func(err error)
	// Dial overrides signalr.Dial in tests.
	Dial func(context.Context, signalr.Config) (Stream, error)
}

// Stream is an open event connection.
type Stream interface {
	Next(context.Context) (signalr.Invocation, error)
	Close() error
}

const (
	defaultQuiet    = 10 * time.Second
	defaultMaxDelay = time.Minute
	defaultRetry    = 15 * time.Second
	defaultMaxRetry = 5 * time.Minute
	minBackoff      = 2 * time.Second
	// maxDialBackoff is the longest wait after an attempt that could not
	// connect, as while Shoko restarts. An attempt is one small request, and
	// changes reach Silo only once one succeeds.
	maxDialBackoff = 10 * time.Second
	// maxBackoff is the longest wait after a connection that opened and then
	// dropped. Each of those makes the plugin catch up, which costs far more
	// than an attempt.
	maxBackoff = 2 * time.Minute
	// stableAfter is how long a connection must last for the next failure
	// to start backing off from the beginning again.
	stableAfter = time.Minute
)

var portNumber = regexp.MustCompile(`:\d+\b`)

// backoff decides how long to wait before connecting again. The zero value is
// ready to use.
type backoff struct {
	// dial and drop are the next waits after an attempt that could not
	// connect and after a connection that dropped.
	dial, drop time.Duration
	// refused is the next wait after Shoko refused the API key.
	refused time.Duration
}

// after returns the wait after an attempt that ended. lasted is how long its
// connection was open, and opened is false if there was none. A refused API key
// is tried less and less often, as it seldom starts to work by itself, and a
// ban tool may count the attempts.
func (b *backoff) after(opened bool, lasted time.Duration, err error) time.Duration {
	var httpErr *signalr.HTTPError
	if errors.As(err, &httpErr) && (httpErr.StatusCode == http.StatusUnauthorized || httpErr.StatusCode == http.StatusForbidden) {
		wait := max(b.refused, minBackoff)
		b.refused = min(2*wait, maxBackoff)
		return wait
	}
	b.refused = 0
	if !opened {
		wait := max(b.dial, minBackoff)
		b.dial = min(2*wait, maxDialBackoff)
		return wait
	}
	b.dial = 0
	if lasted > stableAfter {
		b.drop = 0
	}
	wait := max(b.drop, minBackoff)
	b.drop = min(2*wait, maxBackoff)
	return wait
}

// Watcher keeps a connection to Shoko's event hub open and hands debounced
// batches of work to a Handler.
type Watcher struct {
	config  Config
	handler Handler

	mu        sync.Mutex
	pending   Batch
	first     time.Time
	last      time.Time
	wake      chan struct{}
	connected bool
	// failures counts the Apply calls in a row that returned work to retry,
	// and notBefore is when that work may be tried again.
	failures  int
	notBefore time.Time
}

// New returns a watcher that is not running yet.
func New(config Config, handler Handler) *Watcher {
	if config.Quiet <= 0 {
		config.Quiet = defaultQuiet
	}
	if config.MaxDelay < config.Quiet {
		config.MaxDelay = max(defaultMaxDelay, config.Quiet)
	}
	if config.RetryDelay <= 0 {
		config.RetryDelay = defaultRetry
	}
	if config.MaxRetryDelay < config.RetryDelay {
		config.MaxRetryDelay = max(defaultMaxRetry, config.RetryDelay)
	}
	if config.Logf == nil {
		config.Logf = func(string, ...any) {}
	}
	if config.Dial == nil {
		config.Dial = func(ctx context.Context, cfg signalr.Config) (Stream, error) {
			return signalr.Dial(ctx, cfg)
		}
	}
	return &Watcher{config: config, handler: handler, wake: make(chan struct{}, 1)}
}

// Connected reports whether the watcher is connected to Shoko now.
func (w *Watcher) Connected() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.connected
}

// Run listens until ctx ends, reconnecting with backoff when the connection
// fails.
func (w *Watcher) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		w.dispatch(ctx)
	}()
	defer wg.Wait()

	var next backoff
	var logged string
	everConnected := false
	for ctx.Err() == nil {
		var openedAt time.Time
		err := w.listen(ctx, everConnected, func() { everConnected, openedAt = true, time.Now() })
		if ctx.Err() != nil {
			return
		}
		opened := !openedAt.IsZero()
		wait := next.after(opened, time.Since(openedAt), err)
		// While Shoko is off the same failure repeats every few seconds: it is
		// logged once, whatever local port it names.
		line := fmt.Sprintf("shokoanime: Shoko event connection lost, retrying in %s: %v", wait, err)
		if same := portNumber.ReplaceAllString(line, ":"); opened || same != logged {
			w.config.Logf("%s", line)
			logged = same
		}
		if w.config.OnDisconnect != nil {
			w.config.OnDisconnect(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

func (w *Watcher) listen(ctx context.Context, reconnect bool, onConnect func()) error {
	stream, err := w.config.Dial(ctx, signalr.Config{
		BaseURL: w.config.BaseURL,
		HubPath: HubPath,
		Query:   url.Values{"feeds": {Feeds}},
		Header: http.Header{
			"Apikey":        {w.config.APIKey},
			"Authorization": {"Bearer " + w.config.APIKey},
		},
	})
	if err != nil {
		return err
	}
	defer stream.Close()
	w.setConnected(true)
	defer w.setConnected(false)
	onConnect()
	if reconnect {
		w.config.Logf("shokoanime: reconnected to Shoko events")
	} else {
		w.config.Logf("shokoanime: listening to Shoko events")
	}
	go w.handler.Connected(ctx, reconnect)
	for {
		invocation, err := stream.Next(ctx)
		if err != nil {
			return err
		}
		if w.config.OnEvent != nil {
			w.config.OnEvent(invocation.Target)
		}
		if invocation.Target == "feed.joined" {
			// Daily servers say which feeds they joined; a feed missing here
			// is one the server does not have.
			var joined []string
			if len(invocation.Arguments) > 0 && json.Unmarshal(invocation.Arguments[0], &joined) == nil {
				w.config.Logf("shokoanime: receiving Shoko's %s events", strings.Join(joined, ", "))
			}
			continue
		}
		if batch, ok := Translate(invocation.Target, invocation.Arguments); ok {
			w.add(batch)
		} else if fileID, sources, ok := LinkedOnlyElsewhere(invocation.Target, invocation.Arguments); ok {
			w.config.Logf("shokoanime: Shoko links file %d only to %s, not AniDB, so the VFS leaves it out", fileID, strings.Join(sources, ", "))
		}
	}
}

func (w *Watcher) setConnected(value bool) {
	w.mu.Lock()
	w.connected = value
	w.mu.Unlock()
}

func (w *Watcher) add(batch Batch) {
	now := time.Now()
	w.mu.Lock()
	if w.pending.Empty() {
		w.first = now
	}
	w.pending.Merge(batch)
	w.last = now
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// requeue puts work a handler could not do back with the pending work, to be
// tried again after a delay. An empty retry ends the run of failures.
func (w *Watcher) requeue(retry Batch) {
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	if retry.Empty() {
		w.failures, w.notBefore = 0, time.Time{}
		return
	}
	delay := w.config.MaxRetryDelay
	if w.failures < 16 {
		delay = min(w.config.RetryDelay<<w.failures, w.config.MaxRetryDelay)
	}
	w.failures++
	w.notBefore = now.Add(delay)
	if w.pending.Empty() {
		w.first, w.last = now, now
	}
	retry.Merge(w.pending)
	w.pending = retry
}

// dispatch applies pending work once events have been quiet for Quiet, or
// once the oldest pending event is MaxDelay old.
func (w *Watcher) dispatch(ctx context.Context) {
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	for {
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-w.wake:
		case <-timer.C:
		}
		w.mu.Lock()
		if w.pending.Empty() {
			w.mu.Unlock()
			continue
		}
		due := w.last.Add(w.config.Quiet)
		if limit := w.first.Add(w.config.MaxDelay); limit.Before(due) {
			due = limit
		}
		if due.Before(w.notBefore) {
			due = w.notBefore
		}
		wait := time.Until(due)
		if wait > 0 {
			w.mu.Unlock()
			timer.Reset(wait)
			continue
		}
		batch := w.pending
		w.pending = Batch{}
		w.mu.Unlock()
		w.requeue(w.handler.Apply(ctx, batch))
		// Events that arrived during Apply are due now or soon.
		select {
		case w.wake <- struct{}{}:
		default:
		}
	}
}
