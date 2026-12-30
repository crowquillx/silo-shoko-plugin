// Package introdb looks up playback markers in TheIntroDB's v4 API
// (https://theintrodb.org) and shares markers with it.
package introdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// DefaultBaseURL is TheIntroDB's v4 API.
const DefaultBaseURL = "https://api.theintrodb.org/v4"

const (
	userAgent       = "silo-shoko-plugin (+https://github.com/crowquillx/silo-shoko-plugin)"
	requestTimeout  = 15 * time.Second
	maxResponseBody = 1 << 20
	maxServerErrors = 2
	// TheIntroDB allows 30 lookups per 10 seconds without a key and 120 with
	// one. Spacing requests a little below that keeps a library sync from
	// running into its burst limit.
	anonymousInterval = 400 * time.Millisecond
	keyInterval       = 100 * time.Millisecond
	// A Cloudflare block is not about one title, so every lookup pauses.
	blockedCooldown = 5 * time.Minute
	// TheIntroDB reports the daily reset as 0 once the day's budget is spent.
	exhaustedCooldown = time.Hour
	maxRetryAfter     = 25 * time.Hour

	completeTTL   = 24 * time.Hour
	incompleteTTL = 15 * time.Minute
	maxCached     = 2048
)

// AniDBParam addresses a title by its AniDB anime ID.
const AniDBParam = "anidb_id"

// ErrUnplaced means TheIntroDB does not know which title an AniDB ID and
// episode number stand for, which is not the same as having no markers for it.
var ErrUnplaced = errors.New("introdb: TheIntroDB cannot place this AniDB episode")

// Target names a title the way TheIntroDB addresses it: exactly one of its
// TVDB, TMDB, IMDb or AniDB IDs. For an episode, Season and Number are in that
// provider's order, which is why the caller must choose the provider whose
// numbering it has. An AniDB anime has no seasons, so Season is not sent with
// it, and Number is that of a regular episode, the only kind TheIntroDB reads.
type Target struct {
	Param   string // "tvdb_id", "tmdb_id", "imdb_id" or AniDBParam
	ID      string
	Episode bool
	Season  int
	Number  int
}

// Segment is one occurrence of a marker kind. A nil Start means the segment
// starts with the file, a nil End that it runs to the end of the release.
type Segment struct {
	StartMs         *int64   `json:"start_ms"`
	EndMs           *int64   `json:"end_ms"`
	Confidence      *float64 `json:"confidence"`
	SubmissionCount *int     `json:"submission_count"`
}

// Media is TheIntroDB's answer for one title. GroupDurationMs is the length of
// the release the timestamps were taken from, when TheIntroDB knows it.
type Media struct {
	GroupDurationMs *int64    `json:"group_duration_ms"`
	Intro           []Segment `json:"intro"`
	Recap           []Segment `json:"recap"`
	Credits         []Segment `json:"credits"`
	Preview         []Segment `json:"preview"`
}

// RetryError asks the caller to stop looking anything up for RetryAfter.
type RetryError struct {
	RetryAfter time.Duration
	Message    string
}

func (e *RetryError) Error() string { return e.Message }

// Client is safe for concurrent use. Lookups are spaced to stay under
// TheIntroDB's rate limit, cached, and shared between concurrent callers.
type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
	now     func() time.Time

	paceMu    sync.Mutex
	nextSlot  time.Time
	nextWrite time.Time

	cacheMu  sync.Mutex
	cache    map[string]cacheEntry
	inFlight map[string]*flight
	blocked  time.Time
	// mapped holds Map's answers, and keyRejected is until when the key is not
	// tried again.
	mapped      map[string]mapEntry
	keyRejected time.Time
}

type cacheEntry struct {
	media   *Media
	err     error // nil or ErrUnplaced
	expires time.Time
}

type flight struct {
	done  chan struct{}
	media *Media
	err   error
}

// New returns a client for baseURL, or DefaultBaseURL when it is empty. An
// empty apiKey looks markers up anonymously, which TheIntroDB allows with a
// smaller daily budget.
func New(baseURL, apiKey string) *Client {
	if strings.TrimSpace(baseURL) == "" {
		baseURL = DefaultBaseURL
	}
	return &Client{
		baseURL:  strings.TrimRight(baseURL, "/"),
		apiKey:   strings.TrimSpace(apiKey),
		http:     &http.Client{Timeout: requestTimeout},
		now:      time.Now,
		cache:    make(map[string]cacheEntry),
		inFlight: make(map[string]*flight),
	}
}

// APIKey returns the key the client was built with.
func (c *Client) APIKey() string { return c.apiKey }

// Lookup returns TheIntroDB's markers for target, or nil when TheIntroDB has
// none. It returns ErrUnplaced for an AniDB target TheIntroDB's mapping does
// not place. durationMs, when positive, lets TheIntroDB pick the release closest to
// the file's length.
func (c *Client) Lookup(ctx context.Context, target Target, durationMs int64) (*Media, error) {
	query := url.Values{}
	query.Set(target.Param, target.ID)
	if target.Episode {
		if target.Param != AniDBParam { // refused with an anime ID
			query.Set("season", strconv.Itoa(target.Season))
		}
		query.Set("episode", strconv.Itoa(target.Number))
	}
	if durationMs > 0 {
		query.Set("duration_ms", strconv.FormatInt(durationMs, 10))
	}
	query.Set("details", "true")
	key := query.Encode()

	c.cacheMu.Lock()
	if wait := c.blocked.Sub(c.now()); wait > 0 {
		c.cacheMu.Unlock()
		return nil, &RetryError{RetryAfter: wait, Message: fmt.Sprintf("introdb: lookups paused for %s", wait.Round(time.Second))}
	}
	if entry, ok := c.cache[key]; ok && c.now().Before(entry.expires) {
		c.cacheMu.Unlock()
		return entry.media, entry.err
	}
	if current, ok := c.inFlight[key]; ok {
		c.cacheMu.Unlock()
		select {
		case <-current.done:
			return current.media, current.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	current := &flight{done: make(chan struct{})}
	c.inFlight[key] = current
	c.cacheMu.Unlock()

	// The shared request must not end because the first caller gave up.
	go func() {
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestTimeout*2)
		defer cancel()
		media, err := c.fetch(fetchCtx, c.baseURL+"/media?"+key, target.Param == AniDBParam)
		c.cacheMu.Lock()
		delete(c.inFlight, key)
		if err == nil || errors.Is(err, ErrUnplaced) {
			c.store(key, media, err)
		}
		var retry *RetryError
		if errors.As(err, &retry) && retry.RetryAfter > 0 {
			c.blocked = c.now().Add(retry.RetryAfter)
		}
		c.cacheMu.Unlock()
		current.media, current.err = media, err
		close(current.done)
	}()
	select {
	case <-current.done:
		return current.media, current.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// store caches a response, keeping one without both an intro and credits only
// briefly so newly contributed markers are found soon. That TheIntroDB cannot
// place a target is kept longer, since its mapping rarely changes. The caller
// holds cacheMu.
func (c *Client) store(key string, media *Media, err error) {
	if len(c.cache) >= maxCached {
		now := c.now()
		for k, entry := range c.cache {
			if !now.Before(entry.expires) {
				delete(c.cache, k)
			}
		}
		if len(c.cache) >= maxCached {
			c.cache = make(map[string]cacheEntry)
		}
	}
	ttl := incompleteTTL
	if err != nil || (media != nil && len(media.Intro) > 0 && len(media.Credits) > 0) {
		ttl = completeTTL
	}
	c.cache[key] = cacheEntry{media: media, err: err, expires: c.now().Add(ttl)}
}

func (c *Client) fetch(ctx context.Context, target string, anidb bool) (*Media, error) {
	for attempt := 0; ; attempt++ {
		interval := anonymousInterval
		if c.apiKey != "" {
			interval = keyInterval
		}
		if err := c.pace(ctx, &c.nextSlot, interval); err != nil {
			return nil, err
		}
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
		if err != nil {
			return nil, fmt.Errorf("introdb: create request: %w", err)
		}
		request.Header.Set("Accept", "application/json")
		request.Header.Set("User-Agent", userAgent)
		if c.apiKey != "" {
			request.Header.Set("Authorization", "Bearer "+c.apiKey)
		}
		response, err := c.http.Do(request)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("introdb: request failed: %w", stripURL(err))
		}
		media, retry, err := c.read(response, anidb)
		if !retry || attempt >= maxServerErrors {
			return media, err
		}
		select {
		case <-time.After(time.Duration(1<<attempt) * time.Second):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// read decodes one response, to a lookup by AniDB ID when anidb is set. retry
// reports a server error worth trying again.
func (c *Client) read(response *http.Response, anidb bool) (*Media, bool, error) {
	defer closeBody(response)
	jsonBody := isJSON(response.Header.Get("Content-Type"))
	switch {
	case response.StatusCode == http.StatusOK:
		var media Media
		if err := json.NewDecoder(io.LimitReader(response.Body, maxResponseBody)).Decode(&media); err != nil {
			return nil, false, fmt.Errorf("introdb: decode response: %w", err)
		}
		return &media, false, nil
	case response.StatusCode == http.StatusNotFound && jsonBody:
		// TheIntroDB answers a title it has nothing for with a JSON 404. Any
		// other 404 means the endpoint moved, which must not read as no markers.
		if anidb {
			var body struct {
				Code string `json:"code"`
			}
			_ = json.NewDecoder(io.LimitReader(response.Body, maxResponseBody)).Decode(&body)
			switch body.Code {
			case "anime_not_mapped", "anime_mapping_default_only", "media_not_found":
				return nil, false, ErrUnplaced
			}
			// "no_submissions" and "anime_episode_unmapped", which states that
			// the episode is on no TheTVDB episode, both mean no markers.
		}
		return nil, false, nil
	case (response.StatusCode == http.StatusBadRequest || response.StatusCode == http.StatusConflict) && jsonBody && anidb:
		// An episode number past those the mapping lists for the anime, an
		// anime the mapping does not state to be a film asked for as one, or,
		// as a conflict, an episode that is several TheTVDB episodes.
		return nil, false, ErrUnplaced
	case response.StatusCode == http.StatusTooManyRequests:
		after := retryAfter(response.Header, c.now())
		var body struct {
			Code string `json:"code"`
		}
		_ = json.NewDecoder(io.LimitReader(response.Body, maxResponseBody)).Decode(&body)
		if body.Code == "specific_media_usage_limit_exceeded" {
			// Only this title is limited for the day; other lookups go on.
			return nil, false, fmt.Errorf("introdb: daily lookup limit for this title reached; retry after %s", after)
		}
		return nil, false, &RetryError{RetryAfter: after, Message: fmt.Sprintf("introdb: rate or usage limit reached; retry after %s", after)}
	case response.StatusCode == http.StatusForbidden && !jsonBody && fromCloudflare(response):
		return nil, false, &RetryError{RetryAfter: blockedCooldown, Message: fmt.Sprintf("introdb: Cloudflare blocked the request; retry after %s", blockedCooldown)}
	case response.StatusCode >= 500:
		return nil, true, fmt.Errorf("introdb: HTTP %d", response.StatusCode)
	default:
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		return nil, false, fmt.Errorf("introdb: HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(detail)))
	}
}

func closeBody(response *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxResponseBody))
	_ = response.Body.Close()
}

func fromCloudflare(response *http.Response) bool {
	return response.Header.Get("CF-Ray") != "" || strings.Contains(strings.ToLower(response.Header.Get("Server")), "cloudflare")
}

// pace waits for the request slot next holds and moves it on by interval.
func (c *Client) pace(ctx context.Context, next *time.Time, interval time.Duration) error {
	c.paceMu.Lock()
	now := c.now()
	slot := *next
	if slot.Before(now) {
		slot = now
	}
	*next = slot.Add(interval)
	c.paceMu.Unlock()
	wait := slot.Sub(now)
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// retryAfter reads how long TheIntroDB asks clients to wait, from Retry-After
// or, for a spent budget, its rate and usage headers.
func retryAfter(headers http.Header, now time.Time) time.Duration {
	after := seconds(headers.Get("Retry-After"))
	if date, err := http.ParseTime(headers.Get("Retry-After")); err == nil {
		after = max(after, date.Sub(now))
	}
	for _, prefix := range []string{"X-UsageLimit-", "X-RateLimit-"} {
		remaining, err := strconv.ParseInt(strings.TrimSpace(headers.Get(prefix+"Remaining")), 10, 64)
		if err == nil && remaining > 0 {
			continue
		}
		reset := seconds(headers.Get(prefix + "Reset"))
		if reset <= 0 && prefix == "X-UsageLimit-" && err == nil {
			reset = exhaustedCooldown
		}
		after = max(after, reset)
	}
	if after <= 0 {
		after = 10 * time.Second
	}
	return min(after, maxRetryAfter)
}

func seconds(value string) time.Duration {
	parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil || parsed <= 0 {
		return 0
	}
	return time.Duration(parsed) * time.Second
}

func isJSON(contentType string) bool {
	mediaType, _, _ := mime.ParseMediaType(contentType)
	mediaType = strings.ToLower(mediaType)
	return mediaType == "application/json" || strings.HasSuffix(mediaType, "+json")
}

// stripURL drops the request URL from a transport error. Lookups carry no
// secret in the URL, but the error is stored by Silo per item and the URL adds
// nothing to it.
func stripURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}
