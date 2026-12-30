package introdb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestBounds(t *testing.T) {
	at := func(seconds float64) *time.Duration {
		d := time.Duration(seconds * float64(time.Second))
		return &d
	}
	const duration = 24 * time.Minute
	for _, test := range []struct {
		name, segment string
		start, end    *time.Duration
		want          string // "" when refused
	}{
		{"intro", "intro", at(30.0004), at(120), "30000-120000"},
		{"intro from the start", "intro", at(0), at(90), "nil-90000"},
		{"intro without end", "intro", at(30), nil, ""},
		{"intro of no length", "intro", at(0), at(0), ""},
		{"intro too short", "intro", at(30), at(34), ""},
		{"intro too long", "intro", at(0), at(301), ""},
		{"backwards", "intro", at(90), at(30), ""},
		{"credits", "credits", at(1300), at(1390), "1300000-1390000"},
		{"credits to the end", "credits", at(1300), at(1440), "1300000-nil"},
		{"open credits", "credits", at(1300), nil, "1300000-nil"},
		{"credits from the start", "credits", at(0), at(90), ""},
		{"credits past the file", "credits", at(1500), nil, ""},
		{"unknown", "advert", at(30), at(60), ""},
	} {
		start, end, err := Bounds(test.segment, test.start, test.end, duration)
		if test.want == "" {
			var refused *RefusedError
			if !errors.As(err, &refused) {
				t.Errorf("%s: err = %v, want a refusal", test.name, err)
			}
			continue
		}
		text := func(v *int64) string {
			if v == nil {
				return "nil"
			}
			return fmt.Sprint(*v)
		}
		if got := text(start) + "-" + text(end); err != nil || got != test.want {
			t.Errorf("%s: %s, %v, want %s", test.name, got, err, test.want)
		}
	}
}

func TestMapIsCachedAndARejectedKeyIsNotSentAgain(t *testing.T) {
	calls, code := 0, http.StatusOK
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		fmt.Fprint(w, `{"tvdb_id":5,"type":"tv","error":"no"}`)
	}))
	defer server.Close()
	client := New(server.URL, "key")
	target := Target{Param: AniDBParam, ID: "1", Episode: true, Number: 1}
	for range 2 {
		if mapped, err := client.Map(context.Background(), target); err != nil || mapped.Series != 5 {
			t.Fatalf("mapped = %+v, err = %v", mapped, err)
		}
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
	code = http.StatusUnauthorized
	for range 2 {
		if _, err := client.Submit(context.Background(), Submission{Target: target, Segment: "intro"}); !errors.Is(err, ErrKeyRejected) {
			t.Fatalf("err = %v", err)
		}
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}
	if _, err := New(server.URL, "").Map(context.Background(), target); !errors.Is(err, ErrNoKey) || calls != 2 {
		t.Fatalf("err = %v, calls = %d", err, calls)
	}
}
