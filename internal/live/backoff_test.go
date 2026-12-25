package live

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/signalr"
)

// However long Shoko was off, the plugin connects again within seconds of its
// return.
func TestBackoffStaysShortWhileShokoIsOff(t *testing.T) {
	var next backoff
	if wait := next.after(true, time.Hour, nil); wait != minBackoff {
		t.Fatalf("first wait = %s, want %s", wait, minBackoff)
	}
	for attempt := range 50 {
		if wait := next.after(false, 0, nil); wait < minBackoff || wait > maxDialBackoff {
			t.Fatalf("wait %d = %s, want at most %s", attempt, wait, maxDialBackoff)
		}
	}
}

// Connections that open and drop at once are tried less and less often, also
// with failed attempts between them, until one lasts.
func TestBackoffGrowsForConnectionsThatDrop(t *testing.T) {
	var next backoff
	want := minBackoff
	for range 10 {
		if wait := next.after(true, time.Second, nil); wait != want {
			t.Fatalf("wait = %s, want %s", wait, want)
		}
		want = min(2*want, maxBackoff)
		if wait := next.after(false, 0, nil); wait != minBackoff {
			t.Fatalf("wait after one failed attempt = %s, want %s", wait, minBackoff)
		}
	}
	if want != maxBackoff {
		t.Fatalf("the wait grew to %s, want %s", want, maxBackoff)
	}
	if wait := next.after(true, 2*stableAfter, nil); wait != minBackoff {
		t.Fatalf("wait after a connection that lasted = %s, want %s", wait, minBackoff)
	}
}

// Shoko is off for eight hours, less a time that varies so as not to meet the
// attempts by chance. The plugin connects again soon after, and has not filled
// the log.
func TestWatcherConnectsSoonAfterShokoIsBack(t *testing.T) {
	for early := range 12 {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			back := time.Now().Add(8*time.Hour - time.Duration(early)*time.Second)
			lines := 0
			var late time.Duration
			New(Config{
				Logf: func(string, ...any) { lines++ },
				Dial: func(context.Context, signalr.Config) (Stream, error) {
					if time.Now().Before(back) {
						return nil, errors.New("connection refused")
					}
					late = time.Since(back)
					cancel()
					return nil, ctx.Err()
				},
			}, nil).Run(ctx)
			if late > maxDialBackoff {
				t.Errorf("connected %s after Shoko was back, want at most %s", late, maxDialBackoff)
			}
			if lines > 5 {
				t.Errorf("logged %d lines, want one for each new wait", lines)
			}
		})
	}
}

// A refused API key is tried less and less often, and failures that differ only
// in the local port are logged as one.
func TestWatcherWithARefusedAPIKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		attempts := 0
		New(Config{Dial: func(context.Context, signalr.Config) (Stream, error) {
			attempts++
			return nil, &signalr.HTTPError{StatusCode: http.StatusForbidden}
		}}, nil).Run(ctx)
		if attempts > 40 {
			t.Errorf("%d attempts in an hour, want about one every two minutes", attempts)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		lines, port := 0, 40000
		New(Config{
			Logf: func(string, ...any) { lines++ },
			Dial: func(context.Context, signalr.Config) (Stream, error) {
				port++
				return nil, fmt.Errorf("read tcp 10.0.0.2:%d->10.0.0.3:8111: connection reset by peer", port)
			},
		}, nil).Run(ctx)
		if lines > 5 {
			t.Errorf("logged %d lines, want one for each new wait", lines)
		}
	})
}
