package introdb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	// TheIntroDB allows 40 requests per 10 seconds on /submit and on /map.
	writeInterval = 300 * time.Millisecond
	// A key TheIntroDB refused is not sent again for this long, as every
	// marker would draw the same answer. A new key makes a new client.
	rejectedKeyPause = time.Hour
	mappedTTL        = 24 * time.Hour
	// TheIntroDB is asked again soon whether it can place a title it refused,
	// but not for each marker of one file.
	mapRefusedTTL = 15 * time.Minute
	maxReason     = 300

	minSegment   = 5 * time.Second
	maxTimestamp = 6 * time.Hour
	minDuration  = 5 * time.Minute
	maxDuration  = 6 * time.Hour
)

// maxSegment is the longest segment of each kind TheIntroDB takes.
var maxSegment = map[string]time.Duration{
	"intro":   5 * time.Minute,
	"recap":   20 * time.Minute,
	"credits": 30 * time.Minute,
	"preview": 30 * time.Minute,
}

// ErrNoKey means a request needs a TheIntroDB account and no key is set.
var ErrNoKey = errors.New("introdb: a TheIntroDB API key is required")

// ErrKeyRejected means TheIntroDB does not take the key.
var ErrKeyRejected = errors.New("introdb: TheIntroDB rejected the API key")

// RefusedError is TheIntroDB's refusal of what was sent, which sending it
// again does not change. Duplicate is set when the account has a submission
// there already.
type RefusedError struct {
	Message   string
	Duplicate bool
}

func (e *RefusedError) Error() string { return "introdb: refused: " + e.Message }

// Mapped is the title TheIntroDB would store a submission under, in TheTVDB's
// default order. EpisodeID is TheTVDB's ID of the episode, or 0 when unknown.
type Mapped struct {
	Type      string `json:"type"`
	Series    int    `json:"tvdb_id"`
	Season    int    `json:"season"`
	Episode   int    `json:"episode"`
	EpisodeID int64  `json:"tvdb_episode_id"`
}

// Submission is one marker to share. A nil StartMs means the segment starts
// with the file, a nil EndMs that it runs to the end; see Bounds. Algorithm is
// the detector that timed it.
type Submission struct {
	Target     Target
	Segment    string
	StartMs    *int64
	EndMs      *int64
	DurationMs int64
	Algorithm  string
}

// Submitted is what became of a submission.
type Submitted struct {
	ID     string  `json:"id"`
	Status string  `json:"status"` // "pending", "accepted" or "rejected"
	Weight float64 `json:"weight"`
}

// Stats counts the account's submissions.
type Stats struct {
	Total          int     `json:"total"`
	Accepted       int     `json:"accepted"`
	Pending        int     `json:"pending"`
	Rejected       int     `json:"rejected"`
	AcceptanceRate float64 `json:"acceptance_rate"`
	CurrentStreak  int     `json:"current_streak"`
	BestStreak     int     `json:"best_streak"`
}

type mapEntry struct {
	mapped  Mapped
	err     error
	expires time.Time
}

// Bounds writes a segment's times as TheIntroDB takes them. It refuses what
// TheIntroDB would: a missing bound, a segment too short or too long, and
// above all one it would read as a vote that there is no such segment.
func Bounds(segment string, start, end *time.Duration, duration time.Duration) (startMs, endMs *int64, err error) {
	longest, ok := maxSegment[segment]
	if !ok {
		return nil, nil, &RefusedError{Message: fmt.Sprintf("unknown segment %q", segment)}
	}
	startMs, endMs = milliseconds(start), milliseconds(end)
	if segment == "intro" || segment == "recap" {
		if endMs == nil || *endMs <= 0 {
			return nil, nil, &RefusedError{Message: segment + " needs an end"}
		}
		if startMs != nil && *startMs <= 0 {
			startMs = nil
		}
	} else {
		if startMs == nil || *startMs <= 0 {
			return nil, nil, &RefusedError{Message: segment + " needs a start after the file's"}
		}
		if endMs != nil && duration > 0 && *endMs >= duration.Milliseconds() {
			endMs = nil
		}
	}
	from, to := int64(0), duration.Milliseconds()
	if startMs != nil {
		from = *startMs
	}
	if endMs != nil {
		to = *endMs
	}
	length := time.Duration(to-from) * time.Millisecond
	if endMs == nil && duration <= 0 {
		length = minSegment // the length is not known, and not sent
	}
	switch {
	case length < minSegment:
		return nil, nil, &RefusedError{Message: fmt.Sprintf("%s is shorter than %s", segment, minSegment)}
	case length > longest:
		return nil, nil, &RefusedError{Message: fmt.Sprintf("%s is longer than %s", segment, longest)}
	case from > maxTimestamp.Milliseconds() || to > maxTimestamp.Milliseconds():
		return nil, nil, &RefusedError{Message: fmt.Sprintf("%s is past %s", segment, maxTimestamp)}
	}
	return startMs, endMs, nil
}

func milliseconds(value *time.Duration) *int64 {
	if value == nil {
		return nil
	}
	ms := value.Round(time.Millisecond).Milliseconds()
	return &ms
}

// Map asks TheIntroDB where it would store a submission for target, which
// stores nothing.
func (c *Client) Map(ctx context.Context, target Target) (Mapped, error) {
	body, err := target.body()
	if err != nil {
		return Mapped{}, err
	}
	key, err := json.Marshal(body)
	if err != nil {
		return Mapped{}, fmt.Errorf("introdb: encode request: %w", err)
	}
	c.cacheMu.Lock()
	entry, ok := c.mapped[string(key)]
	c.cacheMu.Unlock()
	if ok && c.now().Before(entry.expires) {
		return entry.mapped, entry.err
	}
	var mapped Mapped
	err = c.account(ctx, http.MethodPost, "/map", body, userAgent, &mapped)
	var refused *RefusedError
	if err != nil && !errors.As(err, &refused) {
		return Mapped{}, err
	}
	entry = mapEntry{mapped: mapped, err: err, expires: c.now().Add(mappedTTL)}
	if err != nil {
		entry.expires = c.now().Add(mapRefusedTTL)
	}
	c.cacheMu.Lock()
	if c.mapped == nil || len(c.mapped) >= maxCached {
		c.mapped = make(map[string]mapEntry)
	}
	c.mapped[string(key)] = entry
	c.cacheMu.Unlock()
	return mapped, err
}

// Submit shares one marker under the key's account.
func (c *Client) Submit(ctx context.Context, submission Submission) (Submitted, error) {
	body, err := submission.Target.body()
	if err != nil {
		return Submitted{}, err
	}
	body["segment"] = submission.Segment
	body["start_ms"], body["end_ms"] = submission.StartMs, submission.EndMs
	if submission.DurationMs >= minDuration.Milliseconds() && submission.DurationMs <= maxDuration.Milliseconds() {
		body["video_duration_ms"] = submission.DurationMs
	}
	var answer struct {
		Submissions []Submitted `json:"submissions"`
	}
	if err := c.account(ctx, http.MethodPost, "/submit", body, submitUserAgent(submission.Algorithm), &answer); err != nil {
		return Submitted{}, err
	}
	// TheIntroDB counts the account's own submissions in its answers at once.
	c.cacheMu.Lock()
	c.cache = make(map[string]cacheEntry)
	c.cacheMu.Unlock()
	if len(answer.Submissions) == 0 {
		return Submitted{Status: "pending"}, nil
	}
	return answer.Submissions[0], nil
}

// Stats returns the submission counts of the key's account.
func (c *Client) Stats(ctx context.Context) (Stats, error) {
	var stats Stats
	err := c.account(ctx, http.MethodGet, "/user/stats", nil, userAgent, &stats)
	return stats, err
}

// body names the target in a request that submits or maps.
func (t Target) body() (map[string]any, error) {
	id, err := strconv.ParseInt(t.ID, 10, 64)
	if err != nil || id < 1 {
		return nil, fmt.Errorf("introdb: %s %q is not a number", t.Param, t.ID)
	}
	body := map[string]any{t.Param: id, "type": "movie"}
	if t.Episode {
		body["type"], body["episode"] = "tv", t.Number
		if t.Param != AniDBParam { // refused with an anime ID
			body["season"] = t.Season
		}
	}
	return body, nil
}

// account sends one request that needs the key and decodes the answer. It is
// not repeated on a failure: the marker is offered again another day.
func (c *Client) account(ctx context.Context, method, path string, body map[string]any, agent string, out any) error {
	if c.apiKey == "" {
		return ErrNoKey
	}
	c.cacheMu.Lock()
	rejected := c.now().Before(c.keyRejected)
	c.cacheMu.Unlock()
	if rejected {
		return ErrKeyRejected
	}
	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("introdb: encode request: %w", err)
		}
		payload = bytes.NewReader(encoded)
	}
	if err := c.pace(ctx, &c.nextWrite, writeInterval); err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, payload)
	if err != nil {
		return fmt.Errorf("introdb: create request: %w", err)
	}
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", agent)
	request.Header.Set("Authorization", "Bearer "+c.apiKey)
	if payload != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := c.http.Do(request)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("introdb: request failed: %w", stripURL(err))
	}
	defer closeBody(response)
	if response.StatusCode == http.StatusOK || response.StatusCode == http.StatusCreated {
		if err := json.NewDecoder(io.LimitReader(response.Body, maxResponseBody)).Decode(out); err != nil {
			return fmt.Errorf("introdb: decode %s response: %w", path, err)
		}
		return nil
	}
	return c.accountError(path, response)
}

func (c *Client) accountError(path string, response *http.Response) error {
	code := response.StatusCode
	if code == http.StatusTooManyRequests {
		after := retryAfter(response.Header, c.now())
		return &RetryError{RetryAfter: after, Message: fmt.Sprintf("introdb: rate or usage limit reached on %s; retry after %s", path, after)}
	}
	if !isJSON(response.Header.Get("Content-Type")) {
		if (code == http.StatusForbidden || code == http.StatusServiceUnavailable) && fromCloudflare(response) {
			return &RetryError{RetryAfter: blockedCooldown, Message: fmt.Sprintf("introdb: Cloudflare blocked the request; retry after %s", blockedCooldown)}
		}
		// Not TheIntroDB's own answer, so it says nothing about the marker.
		return fmt.Errorf("introdb: %s answered HTTP %d", path, code)
	}
	var body struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	_ = json.NewDecoder(io.LimitReader(response.Body, maxResponseBody)).Decode(&body)
	reason := strings.TrimSpace(body.Error)
	if len(reason) > maxReason {
		reason = strings.ToValidUTF8(reason[:maxReason], "")
	}
	switch code {
	case http.StatusUnauthorized, http.StatusForbidden:
		c.cacheMu.Lock()
		c.keyRejected = c.now().Add(rejectedKeyPause)
		c.cacheMu.Unlock()
		return fmt.Errorf("%w: %s", ErrKeyRejected, reason)
	case http.StatusServiceUnavailable:
		// The account or TheIntroDB's anime mapping is not ready.
		after := max(seconds(response.Header.Get("Retry-After")), blockedCooldown)
		return &RetryError{RetryAfter: min(after, maxRetryAfter), Message: "introdb: " + reason}
	case http.StatusBadRequest, http.StatusNotFound, http.StatusUnprocessableEntity:
		return &RefusedError{Message: reason}
	case http.StatusConflict:
		// Only a duplicate or overlap comes without a code. With one, the
		// anime ID does not name a single TheTVDB episode.
		return &RefusedError{Message: reason, Duplicate: body.Code == ""}
	}
	return fmt.Errorf("introdb: %s answered HTTP %d: %s", path, code, reason)
}

var algorithmPattern = regexp.MustCompile(`^[A-Za-z0-9:._-]{1,64}$`)

// submitUserAgent names the detector in the User-Agent, which TheIntroDB shows
// its moderators as the submission's source.
func submitUserAgent(algorithm string) string {
	if !algorithmPattern.MatchString(algorithm) {
		return userAgent
	}
	return strings.TrimSuffix(userAgent, ")") + "; detection=" + algorithm + ")"
}
