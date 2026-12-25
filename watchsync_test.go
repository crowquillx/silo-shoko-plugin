package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/config"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

const (
	testShokoUserKey = "shoko-user-key"
	testSiloKey      = "silo-key"
	testProfileID    = "profile-1"
	testVFSFile      = "/srv/vfs/Show (2014)/Season 01/Show - S01E03 [Shoko Series=7] [AniDB Anime=100] [Shoko Episode=42] [Shoko File=9].mkv"
)

// fakeBackends serves both Silo's catalog API and Shoko's API, and records
// the Shoko episodes marked watched.
type fakeBackends struct {
	t *testing.T

	mu      sync.Mutex
	items   map[string]string // item ID -> JSON body
	shokoUp int               // HTTP status for Shoko writes; 0 means 200
	marked  []string
	siloHit int
	// primary is the account's primary profile. Item reads as it answer from
	// primaryItems.
	primary      string
	primaryItems map[string]string
	// watched holds the watched-episode list pages by page number.
	watched      map[string]string
	watchedQuery []string
	// shokoWatched holds the episodes the Shoko user has watched, by ID.
	shokoWatched map[string]bool
	episodeReads int
	// markedAt holds when each episode was last marked.
	markedAt map[string]time.Time
}

func newFakeBackends(t *testing.T) (*fakeBackends, *httptest.Server) {
	backends := &fakeBackends{t: t, items: map[string]string{}, watched: map[string]string{}, shokoWatched: map[string]bool{}, markedAt: map[string]time.Time{}}
	server := httptest.NewServer(http.HandlerFunc(backends.serve))
	t.Cleanup(server.Close)
	return backends, server
}

func (b *fakeBackends) serve(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch {
	case strings.HasPrefix(r.URL.Path, "/api/v2/"):
		b.siloHit++
		if r.Header.Get("Authorization") != "Bearer "+testSiloKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/api/v2/profiles" {
			// Without X-Profile-Id, Silo lists every profile of the account.
			if profile := r.Header.Get("X-Profile-Id"); profile != "" && profile != testProfileID {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, `{"type":"https://siloserver.org/docs/api/v2/problems/not_found","status":404,"detail":"Profile not found"}`)
				return
			}
			fmt.Fprintf(w, `{"items":[{"id":"other","name":"Guest","is_primary":%t},{"id":%q,"name":"Tan","is_primary":%t}]}`, b.primary == "other", testProfileID, b.primary == testProfileID)
			return
		}
		items := b.items
		if profile := r.Header.Get("X-Profile-Id"); profile != testProfileID {
			if profile == "" || profile != b.primary {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			items = b.primaryItems
		}
		id := strings.TrimPrefix(r.URL.Path, "/api/v2/catalog/items/")
		body, ok := items[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"type":"https://siloserver.org/docs/api/v2/problems/not_found","title":"Not found","status":404,"detail":"item not found"}`)
			return
		}
		fmt.Fprint(w, body)
	case strings.HasPrefix(r.URL.Path, "/api/v3/"):
		if r.Header.Get("apikey") != testShokoUserKey {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/v3/User/Current" {
			fmt.Fprint(w, `{"ID":5,"Username":"tan","IsAdmin":false}`)
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/api/v3/Episode" {
			b.watchedQuery = append(b.watchedQuery, r.URL.RawQuery)
			body, ok := b.watched[r.URL.Query().Get("page")]
			if !ok {
				body = `{"total":0,"list":[]}`
			}
			fmt.Fprint(w, body)
			return
		}
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/v3/Episode/") {
			b.episodeReads++
			id := strings.TrimPrefix(r.URL.Path, "/api/v3/Episode/")
			if at, ok := b.markedAt[id]; ok {
				fmt.Fprintf(w, `{"watched":%q,"watchCount":1}`, at.UTC().Format(time.RFC3339Nano))
				return
			}
			if b.shokoWatched[id] {
				fmt.Fprint(w, `{"watched":"2024-05-01T10:00:00Z","watchCount":1}`)
				return
			}
			fmt.Fprint(w, `{}`)
			return
		}
		if r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/api/v3/Episode/") && strings.HasSuffix(r.URL.Path, "/Watched/true") {
			if b.shokoUp != 0 {
				w.WriteHeader(b.shokoUp)
				return
			}
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/api/v3/Episode/"), "/Watched/true")
			b.marked = append(b.marked, id)
			b.markedAt[id] = time.Now()
			return
		}
		b.t.Errorf("unexpected Shoko request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	default:
		b.t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusNotFound)
	}
}

func (b *fakeBackends) markedEpisodes() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]string(nil), b.marked...)
}

func itemJSON(id string, played bool, files ...string) string {
	versions := make([]string, 0, len(files))
	for _, file := range files {
		versions = append(versions, fmt.Sprintf(`{"file_id":1,"file_name":%q,"file_path":%q}`, filepath.Base(file), file))
	}
	return fmt.Sprintf(`{"content_id":%q,"type":"episode","user_state":{"played":%t},"versions":[%s]}`, id, played, strings.Join(versions, ","))
}

func configuredWatchSync(t *testing.T, baseURL string) *watchSyncServer {
	t.Helper()
	rt := serverFor(t, baseURL).runtime
	rt.cfg = config.Connection{BaseURL: baseURL, APIKey: "admin-key"}
	return &watchSyncServer{runtime: rt}
}

func watchContext(baseURL string) *pluginv1.WatchSyncAuthenticatedContext {
	return &pluginv1.WatchSyncAuthenticatedContext{
		CapabilityId: watchSyncCapability,
		Credentials: &pluginv1.WatchSyncCredentials{
			AccessToken: testShokoUserKey,
			SecretAttributes: map[string]string{
				siloBaseURLKey:   baseURL,
				siloAPIKeyKey:    testSiloKey,
				siloProfileIDKey: testProfileID,
			},
		},
	}
}

func stopEvent(itemID string, completed bool, position, duration float64) *pluginv1.WatchSyncEvent {
	completion := 0.0
	if duration > 0 {
		completion = position / duration * 100
	}
	return &pluginv1.WatchSyncEvent{
		EventId:           "scrobble:stop:" + itemID,
		Operation:         pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_STOP,
		Origin:            pluginv1.WatchSyncOrigin_WATCH_SYNC_ORIGIN_PLAYBACK_COMPLETION,
		PositionSeconds:   position,
		DurationSeconds:   duration,
		CompletionPercent: completion,
		Completed:         completed,
		Media: &pluginv1.WatchSyncMedia{
			MediaItemId: itemID,
			MediaType:   pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE,
		},
	}
}

func applyOne(t *testing.T, srv *watchSyncServer, baseURL string, event *pluginv1.WatchSyncEvent) *pluginv1.WatchSyncApplyResult {
	t.Helper()
	response, err := srv.ApplyEvents(context.Background(), &pluginv1.WatchSyncApplyEventsRequest{
		Context: watchContext(baseURL),
		Events:  []*pluginv1.WatchSyncEvent{event},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetFault() != nil {
		t.Fatalf("batch fault = %v", response.GetFault())
	}
	if len(response.GetResults()) != 1 || response.GetResults()[0].GetEventId() != event.GetEventId() {
		t.Fatalf("results = %v", response.GetResults())
	}
	return response.GetResults()[0]
}

func TestManifestAdvertisesShokoWatchSync(t *testing.T) {
	manifest, err := loadManifest()
	if err != nil {
		t.Fatal(err)
	}
	for _, capability := range manifest.GetCapabilities() {
		if capability.GetType() != "watch_sync_provider.v1" || capability.GetId() != watchSyncCapability {
			continue
		}
		descriptor := capability.GetWatchSyncProvider()
		if !descriptor.GetScrobblePlayback() {
			t.Fatal("watch sync capability must scrobble playback")
		}
		// Exporting watched history would send every play the profile ever
		// finished to Shoko on connect, not only new completions.
		if !descriptor.GetExportWatched() || !descriptor.GetImportWatched() {
			t.Fatalf("watch sync capability must import and export watched history: %v", descriptor)
		}
		// Silo's import switch is on for every new connection, so the
		// plugin's own switch keeps importing off until a profile wants it.
		settings := descriptor.GetConnectionSettings()
		if len(settings) != 1 || settings[0].GetKey() != importWatchedSetting || settings[0].GetDefaultValue().GetBoolValue() {
			t.Fatalf("connection settings = %v, want %q off by default", settings, importWatchedSetting)
		}
		if descriptor.GetMaxBatchSize() != int32(shoko.MaxPageSize) {
			t.Fatalf("max batch size = %d, want Shoko's page size %d", descriptor.GetMaxBatchSize(), shoko.MaxPageSize)
		}
		if !reflect.DeepEqual(descriptor.GetAuthMethods(), []pluginv1.WatchSyncAuthMethod{pluginv1.WatchSyncAuthMethod_WATCH_SYNC_AUTH_METHOD_API_KEY}) {
			t.Fatalf("auth methods = %v", descriptor.GetAuthMethods())
		}
		var fields []string
		for _, schema := range capability.GetConfigSchema() {
			for _, field := range schema.GetAdminForm().GetFields() {
				fields = append(fields, schema.GetKey()+"."+field.GetKey())
			}
		}
		if want := []string{siloBaseURLKey, siloAPIKeyKey, siloProfileIDKey}; !reflect.DeepEqual(fields, want) {
			t.Fatalf("connection fields = %v, want %v", fields, want)
		}
		return
	}
	t.Fatalf("watch_sync_provider.v1 capability missing: %v", manifest.GetCapabilities())
}

func TestApplyEventsMarksFinishedEpisodeWatched(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["item-1"] = itemJSON("item-1", false, testVFSFile)
	srv := configuredWatchSync(t, server.URL)

	result := applyOne(t, srv, server.URL, stopEvent("item-1", true, 1400, 1420))
	if result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED {
		t.Fatalf("status = %v, fault = %v", result.GetStatus(), result.GetFault())
	}
	if got := backends.markedEpisodes(); !reflect.DeepEqual(got, []string{"42"}) {
		t.Fatalf("marked = %v, want [42]", got)
	}
}

func TestApplyEventsMarksEachVersionsEpisodeOnce(t *testing.T) {
	backends, server := newFakeBackends(t)
	other := strings.Replace(testVFSFile, "[Shoko File=9]", "[Shoko File=10]", 1)
	backends.items["item-1"] = itemJSON("item-1", false, testVFSFile, other)
	srv := configuredWatchSync(t, server.URL)

	applyOne(t, srv, server.URL, stopEvent("item-1", true, 1400, 1420))
	if got := backends.markedEpisodes(); !reflect.DeepEqual(got, []string{"42"}) {
		t.Fatalf("marked = %v, want [42]", got)
	}
}

func TestApplyEventsIgnoresUnfinishedPlays(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["item-1"] = itemJSON("item-1", true, testVFSFile)
	srv := configuredWatchSync(t, server.URL)

	for name, event := range map[string]*pluginv1.WatchSyncEvent{
		"stopped partway": stopEvent("item-1", false, 300, 1420),
		"start": {
			EventId:   "scrobble:start",
			Operation: pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_START,
			Media:     &pluginv1.WatchSyncMedia{MediaItemId: "item-1", MediaType: pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE},
		},
		"pause": {
			EventId:   "scrobble:pause",
			Operation: pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_SCROBBLE_PAUSE,
			Media:     &pluginv1.WatchSyncMedia{MediaItemId: "item-1", MediaType: pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE},
		},
	} {
		t.Run(name, func(t *testing.T) {
			result := applyOne(t, srv, server.URL, event)
			if result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE {
				t.Fatalf("status = %v, fault = %v", result.GetStatus(), result.GetFault())
			}
		})
	}
	if got := backends.markedEpisodes(); len(got) != 0 {
		t.Fatalf("marked = %v, want none", got)
	}
	if backends.siloHit != 0 {
		t.Fatalf("Silo was asked %d times for plays that were not finished", backends.siloHit)
	}
}

// Some players report a finished play as a stop at position zero. Silo's
// saved played state decides whether it counts.
func TestApplyEventsZeroStopUsesSiloPlayedState(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["played"] = itemJSON("played", true, testVFSFile)
	backends.items["unplayed"] = itemJSON("unplayed", false, strings.Replace(testVFSFile, "Episode=42", "Episode=43", 1))
	srv := configuredWatchSync(t, server.URL)

	if result := applyOne(t, srv, server.URL, stopEvent("unplayed", false, 0, 1420)); result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE {
		t.Fatalf("unplayed status = %v, fault = %v", result.GetStatus(), result.GetFault())
	}
	if result := applyOne(t, srv, server.URL, stopEvent("played", false, 0, 1420)); result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED {
		t.Fatalf("played status = %v, fault = %v", result.GetStatus(), result.GetFault())
	}
	if got := backends.markedEpisodes(); !reflect.DeepEqual(got, []string{"42"}) {
		t.Fatalf("marked = %v, want [42]", got)
	}
}

func TestApplyEventsSkipsItemsOutsideTheShokoVFS(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["movie"] = itemJSON("movie", false, "/media/movies/Some Movie (2020)/Some Movie (2020).mkv")
	srv := configuredWatchSync(t, server.URL)

	for _, id := range []string{"movie", "deleted"} {
		result := applyOne(t, srv, server.URL, stopEvent(id, true, 5000, 5010))
		if result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE {
			t.Fatalf("%s: status = %v, fault = %v", id, result.GetStatus(), result.GetFault())
		}
	}
	if got := backends.markedEpisodes(); len(got) != 0 {
		t.Fatalf("marked = %v, want none", got)
	}
}

// Silo shows file names only to an administrator's primary profile, so for any
// other profile the plugin reads them as the account's primary one. The played
// state still comes from the connected profile.
func TestApplyEventsFindsTheEpisodeWhenSiloHidesFileNames(t *testing.T) {
	hidden := func(played bool) string {
		return fmt.Sprintf(`{"content_id":"ep","user_state":{"played":%t},"versions":[{"file_id":"1","resolution":"1080p"}]}`, played)
	}
	zeroStop := stopEvent("ep", false, 0, 1420)
	for name, test := range map[string]struct {
		event    *pluginv1.WatchSyncEvent
		played   bool
		admin    bool
		want     pluginv1.WatchSyncApplyStatus
		wantMark bool
	}{
		"finished play":                    {stopEvent("ep", true, 1400, 1420), true, true, pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED, true},
		"exported play":                    {exportEvent("ep", "ep"), true, true, pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED, true},
		"stop at zero the profile played":  {zeroStop, true, true, pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED, true},
		"stop at zero only others played":  {zeroStop, false, true, pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE, false},
		"finished play, not administrator": {stopEvent("ep", true, 1400, 1420), true, false, pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY, false},
		"exported play, not administrator": {exportEvent("ep", "ep"), true, false, pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY, false},
	} {
		t.Run(name, func(t *testing.T) {
			backends, server := newFakeBackends(t)
			backends.primary = "other"
			backends.items["ep"] = hidden(test.played)
			backends.primaryItems = map[string]string{"ep": hidden(true)}
			if test.admin {
				backends.primaryItems["ep"] = itemJSON("ep", true, testVFSFile)
			}
			result := applyOne(t, configuredWatchSync(t, server.URL), server.URL, test.event)
			if result.GetStatus() != test.want {
				t.Fatalf("status = %v, fault = %v, want %v", result.GetStatus(), result.GetFault(), test.want)
			}
			if !test.admin && (result.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMISSION_DENIED || !strings.Contains(result.GetFault().GetSafeMessage(), "administrator")) {
				t.Fatalf("fault = %v", result.GetFault())
			}
			if marked := backends.markedEpisodes(); (len(marked) == 1) != test.wantMark {
				t.Fatalf("marked = %v, want marked = %t", marked, test.wantMark)
			}
		})
	}
}

func exportEvent(historyID, itemID string) *pluginv1.WatchSyncEvent {
	return &pluginv1.WatchSyncEvent{
		EventId:        historyID,
		Operation:      pluginv1.WatchSyncOperation_WATCH_SYNC_OPERATION_MARK_WATCHED,
		Origin:         pluginv1.WatchSyncOrigin_WATCH_SYNC_ORIGIN_RECONCILIATION,
		WatchHistoryId: historyID,
		Media: &pluginv1.WatchSyncMedia{
			MediaItemId: itemID,
			MediaType:   pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE,
		},
	}
}

func TestApplyEventsExportsWatchHistory(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["new"] = itemJSON("new", true, testVFSFile)
	backends.items["seen"] = itemJSON("seen", true, strings.Replace(testVFSFile, "Episode=42", "Episode=43", 1))
	backends.items["movie"] = itemJSON("movie", true, "/media/movies/Some Movie (2020)/Some Movie (2020).mkv")
	backends.shokoWatched["43"] = true
	srv := configuredWatchSync(t, server.URL)

	events := []*pluginv1.WatchSyncEvent{
		exportEvent("h1", "new"),
		exportEvent("h2", "new"), // a second play of the same episode
		exportEvent("h3", "seen"),
		exportEvent("h4", "movie"),
		exportEvent("h5", "deleted"),
	}
	response, err := srv.ApplyEvents(context.Background(), &pluginv1.WatchSyncApplyEventsRequest{Context: watchContext(server.URL), Events: events})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetFault() != nil {
		t.Fatalf("batch fault = %v", response.GetFault())
	}
	want := map[string]pluginv1.WatchSyncApplyStatus{
		"h1": pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED,
		"h2": pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE,
		"h3": pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE,
		"h4": pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED,
		"h5": pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED,
	}
	if len(response.GetResults()) != len(want) {
		t.Fatalf("results = %v", response.GetResults())
	}
	for _, result := range response.GetResults() {
		if result.GetStatus() != want[result.GetEventId()] {
			t.Errorf("%s: status = %v, fault = %v", result.GetEventId(), result.GetStatus(), result.GetFault())
		}
	}
	// Episode 43 keeps Shoko's own watched date, and 42 is marked once.
	if got := backends.markedEpisodes(); !reflect.DeepEqual(got, []string{"42"}) {
		t.Fatalf("marked = %v, want [42]", got)
	}
	if backends.episodeReads != 2 {
		t.Fatalf("Shoko episode reads = %d, want 2", backends.episodeReads)
	}
}

func TestApplyEventsRetriesExportWhenShokoIsDown(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["new"] = itemJSON("new", true, testVFSFile)
	backends.shokoUp = http.StatusServiceUnavailable
	srv := configuredWatchSync(t, server.URL)

	result := applyOne(t, srv, server.URL, exportEvent("h1", "new"))
	if result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY {
		t.Fatalf("status = %v, fault = %v", result.GetStatus(), result.GetFault())
	}
}

func TestApplyEventsReportsRejectedShokoKeyForTheBatch(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["item-1"] = itemJSON("item-1", false, testVFSFile)
	srv := configuredWatchSync(t, server.URL)
	ctx := watchContext(server.URL)
	ctx.Credentials.AccessToken = "revoked"

	response, err := srv.ApplyEvents(context.Background(), &pluginv1.WatchSyncApplyEventsRequest{
		Context: ctx,
		Events:  []*pluginv1.WatchSyncEvent{stopEvent("item-1", true, 1400, 1420)},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL {
		t.Fatalf("fault = %v, results = %v", response.GetFault(), response.GetResults())
	}
	if strings.Contains(response.GetFault().GetSafeMessage(), "revoked") {
		t.Fatalf("fault leaks the key: %q", response.GetFault().GetSafeMessage())
	}
}

func TestApplyEventsRetriesWhenShokoIsDown(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["item-1"] = itemJSON("item-1", false, testVFSFile)
	backends.shokoUp = http.StatusServiceUnavailable
	srv := configuredWatchSync(t, server.URL)

	result := applyOne(t, srv, server.URL, stopEvent("item-1", true, 1400, 1420))
	if result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY ||
		result.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY {
		t.Fatalf("status = %v, fault = %v", result.GetStatus(), result.GetFault())
	}
}

// Silo sends a stop again when it could not be applied. What the first try
// marked is not marked again, as Shoko would count it as another watch, while a
// new play of the same item is.
func TestApplyEventsMarksAResentPlayOnce(t *testing.T) {
	const applied, retry = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED, pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY
	for name, test := range map[string]struct {
		refuse bool // the second mark is refused instead of losing its reply
	}{
		"refused":    {refuse: true},
		"reply lost": {},
	} {
		t.Run(name, func(t *testing.T) {
			backends, server := newFakeBackends(t)
			backends.items["item-1"] = itemJSON("item-1", true, episodeFile(11), episodeFile(12))
			srv := configuredWatchSync(t, server.URL)
			posts := 0
			srv.httpClient = &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPost {
					posts++
				}
				if r.Method != http.MethodPost || posts != 2 {
					return http.DefaultTransport.RoundTrip(r)
				}
				if test.refuse {
					return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
				}
				response, err := http.DefaultTransport.RoundTrip(r)
				if err == nil {
					response.Body.Close()
				}
				return nil, context.DeadlineExceeded
			})}

			event := stopEvent("item-1", true, 1400, 1420)
			for i, want := range []pluginv1.WatchSyncApplyStatus{retry, applied, applied} {
				if result := applyOne(t, srv, server.URL, event); result.GetStatus() != want {
					t.Fatalf("try %d: status = %v, fault = %v, want %v", i+1, result.GetStatus(), result.GetFault(), want)
				}
			}
			if got := backends.markedEpisodes(); !reflect.DeepEqual(got, []string{"11", "12"}) {
				t.Fatalf("marked = %v, want [11 12]", got)
			}
			event.EventId = "scrobble:stop:rewatch"
			applyOne(t, srv, server.URL, event)
			if got := backends.markedEpisodes(); !reflect.DeepEqual(got, []string{"11", "12", "11", "12"}) {
				t.Fatalf("marked after a rewatch = %v, want both episodes again", got)
			}
		})
	}
}

// A key rejected partway through a batch makes Silo send the whole batch again
// after a reconnect with a new key. What the first try marked stays marked once.
func TestApplyEventsMarksAPlayOnceAcrossAReconnect(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["item-1"] = itemJSON("item-1", true, episodeFile(11))
	backends.items["item-2"] = itemJSON("item-2", true, episodeFile(12))
	srv := configuredWatchSync(t, server.URL)
	posts := 0
	srv.httpClient = &http.Client{Transport: transportFunc(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPost {
			if posts++; posts == 2 {
				return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
			}
		}
		if strings.HasPrefix(r.URL.Path, "/api/v3/") {
			// The fake Shoko only knows the first key.
			r = r.Clone(r.Context())
			r.Header.Set("apikey", testShokoUserKey)
		}
		return http.DefaultTransport.RoundTrip(r)
	})}
	request := &pluginv1.WatchSyncApplyEventsRequest{
		Context: watchContext(server.URL),
		Events:  []*pluginv1.WatchSyncEvent{stopEvent("item-1", true, 1400, 1420), stopEvent("item-2", true, 1400, 1420)},
	}
	response, err := srv.ApplyEvents(context.Background(), request)
	if err != nil || response.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL {
		t.Fatalf("first try = %v, %v, want a rejected key", response, err)
	}
	request.Context.Credentials.AccessToken = "new-key"
	response, err = srv.ApplyEvents(context.Background(), request)
	if err != nil || response.GetFault() != nil || len(response.GetResults()) != 2 {
		t.Fatalf("second try = %v, %v", response, err)
	}
	if got := backends.markedEpisodes(); !reflect.DeepEqual(got, []string{"11", "12"}) {
		t.Fatalf("marked = %v, want [11 12]", got)
	}
}

type transportFunc func(*http.Request) (*http.Response, error)

func (f transportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// flakyShoko answers Silo's requests normally and each Shoko request as answer
// says: 0 passes it on, -1 times out, and any other value is an HTTP status.
type flakyShoko struct {
	answer   func(request int) int
	requests int
}

func (f *flakyShoko) RoundTrip(r *http.Request) (*http.Response, error) {
	if !strings.HasPrefix(r.URL.Path, "/api/v3/") {
		return http.DefaultTransport.RoundTrip(r)
	}
	f.requests++
	switch answer := f.answer(f.requests); answer {
	case 0:
		return http.DefaultTransport.RoundTrip(r)
	case -1:
		return nil, context.DeadlineExceeded
	default:
		return &http.Response{StatusCode: answer, Header: http.Header{}, Body: http.NoBody, Request: r}, nil
	}
}

func episodeFile(id int) string {
	return strings.Replace(testVFSFile, "Episode=42", fmt.Sprintf("Episode=%d", id), 1)
}

// Once Shoko stops answering, only the plays that need it are put off, and
// every event still gets the result it would have got by asking.
func TestApplyEventsStopsAskingAShokoThatDoesNotAnswer(t *testing.T) {
	backends, server := newFakeBackends(t)
	for i := 1; i <= 6; i++ {
		id := fmt.Sprint("item-", i)
		backends.items[id] = itemJSON(id, true, episodeFile(i))
	}
	backends.items["known-and-new"] = itemJSON("known-and-new", true, episodeFile(1), episodeFile(7))
	backends.items["movie"] = itemJSON("movie", true, "/media/movies/Some Movie (2020)/Some Movie (2020).mkv")
	backends.items["broken"] = "{"
	srv := configuredWatchSync(t, server.URL)
	// The first play is read and marked; nothing is answered after that.
	remote := &flakyShoko{answer: func(request int) int {
		if request <= 2 {
			return 0
		}
		return -1
	}}
	srv.httpClient = &http.Client{Transport: remote}

	const (
		applied   = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_APPLIED
		unchanged = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_NO_CHANGE
		retry     = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY
		rejected  = pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_REJECTED

		none      = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_UNSPECIFIED
		temporary = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY
		permanent = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT
		invalid   = pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_REQUEST

		noShoko = "could not reach Shoko; try again"
		badSilo = "Silo returned an unreadable response"
	)
	tests := []struct {
		event   *pluginv1.WatchSyncEvent
		status  pluginv1.WatchSyncApplyStatus
		code    pluginv1.WatchSyncFaultCode
		message string
	}{
		{exportEvent("", "item-1"), applied, none, ""},
		{exportEvent("", "item-2"), retry, temporary, noShoko}, // first miss
		// Neither a Silo failure nor a play Shoko is not asked about says
		// anything about Shoko, so the count stands.
		{exportEvent("", "broken"), retry, temporary, badSilo},
		{exportEvent("", "item-1"), unchanged, none, ""},
		{stopEvent("item-3", true, 1400, 1420), retry, temporary, noShoko}, // second miss
		{exportEvent("", "item-4"), retry, temporary, noShoko},
		{stopEvent("item-5", true, 1400, 1420), retry, temporary, noShoko},
		{exportEvent("", "item-1"), unchanged, none, ""},
		{exportEvent("", "known-and-new"), retry, temporary, noShoko},
		{exportEvent("", "movie"), rejected, permanent, "the item is not from the Shoko VFS"},
		{stopEvent("movie", true, 1400, 1420), unchanged, none, ""},
		{exportEvent("", "deleted"), rejected, permanent, "the item is no longer in Silo"},
		{exportEvent("", ""), rejected, invalid, "the watch event has no Silo item ID"},
		{exportEvent("", "broken"), retry, temporary, badSilo},
		{stopEvent("item-6", false, 300, 1420), unchanged, none, ""},
		{exportEvent("", "item-6"), retry, temporary, noShoko},
	}
	var events []*pluginv1.WatchSyncEvent
	for i, test := range tests {
		test.event.EventId = fmt.Sprint("event-", i)
		events = append(events, test.event)
	}
	response, err := srv.ApplyEvents(context.Background(), &pluginv1.WatchSyncApplyEventsRequest{Context: watchContext(server.URL), Events: events})
	if err != nil || response.GetFault() != nil || len(response.GetResults()) != len(tests) {
		t.Fatalf("err = %v, response = %v", err, response)
	}
	for i, result := range response.GetResults() {
		test := tests[i]
		if result.GetEventId() != test.event.GetEventId() || result.GetStatus() != test.status ||
			result.GetFault().GetCode() != test.code || result.GetFault().GetSafeMessage() != test.message {
			t.Errorf("result %d = %v, want %v, %v, %q", i, result, test.status, test.code, test.message)
		}
	}
	if remote.requests != 4 {
		t.Errorf("Shoko requests = %d, want 4: a read and a mark, then 2 without an answer", remote.requests)
	}
	if got := backends.markedEpisodes(); !reflect.DeepEqual(got, []string{"1"}) {
		t.Errorf("marked = %v, want [1]", got)
	}
}

// Failures that are not in a row, and error statuses however many, put
// nothing off.
func TestApplyEventsKeepsAskingAShokoThatAnswers(t *testing.T) {
	for name, test := range map[string]struct {
		answers []int // repeated
		marked  int
	}{
		"every other request times out": {[]int{-1, 0}, 5},
		"timeouts between errors":       {[]int{-1, http.StatusInternalServerError}, 0},
		"only errors":                   {[]int{http.StatusServiceUnavailable}, 0},
		"only gateway timeouts":         {[]int{http.StatusGatewayTimeout}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			backends, server := newFakeBackends(t)
			srv := configuredWatchSync(t, server.URL)
			remote := &flakyShoko{answer: func(request int) int { return test.answers[(request-1)%len(test.answers)] }}
			srv.httpClient = &http.Client{Transport: remote}
			var events []*pluginv1.WatchSyncEvent
			for i := 1; i <= 10; i++ {
				id := fmt.Sprint("item-", i)
				backends.items[id] = itemJSON(id, true, episodeFile(i))
				events = append(events, stopEvent(id, true, 1400, 1420))
			}
			response, err := srv.ApplyEvents(context.Background(), &pluginv1.WatchSyncApplyEventsRequest{Context: watchContext(server.URL), Events: events})
			if err != nil || response.GetFault() != nil || len(response.GetResults()) != len(events) {
				t.Fatalf("err = %v, response = %v", err, response)
			}
			if remote.requests != len(events) || len(backends.markedEpisodes()) != test.marked {
				t.Fatalf("Shoko requests = %d, marked = %v; want %d and %d marks", remote.requests, backends.markedEpisodes(), len(events), test.marked)
			}
		})
	}
}

// A rejected Silo key still fails the whole batch after Shoko is given up on,
// and a canceled batch still answers every event.
func TestApplyEventsBatchFailuresWhileShokoDoesNotAnswer(t *testing.T) {
	backends, server := newFakeBackends(t)
	var events []*pluginv1.WatchSyncEvent
	for i := 1; i <= 5; i++ {
		id := fmt.Sprint("item-", i)
		backends.items[id] = itemJSON(id, true, episodeFile(i))
		events = append(events, exportEvent(id, id))
	}
	for name, cancelAt := range map[string]int{"rejected Silo key": 0, "canceled": 1, "canceled once given up": 2} {
		t.Run(name, func(t *testing.T) {
			srv := configuredWatchSync(t, server.URL)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			remote := &flakyShoko{}
			remote.answer = func(request int) int {
				if request == cancelAt {
					cancel()
				}
				return -1
			}
			srv.httpClient = &http.Client{Transport: remote}
			if cancelAt == 0 {
				srv.httpClient.Transport = rejectSiloAfter{remote}
			}
			response, err := srv.ApplyEvents(ctx, &pluginv1.WatchSyncApplyEventsRequest{Context: watchContext(server.URL), Events: events})
			if err != nil {
				t.Fatal(err)
			}
			if cancelAt == 0 {
				if response.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL || len(response.GetResults()) != 0 || remote.requests != 2 {
					t.Fatalf("response = %v after %d Shoko requests", response, remote.requests)
				}
				return
			}
			if remote.requests != cancelAt || len(response.GetResults()) != len(events) {
				t.Fatalf("Shoko requests = %d, results = %v", remote.requests, response.GetResults())
			}
			for i, result := range response.GetResults() {
				if result.GetEventId() != events[i].GetEventId() || result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY ||
					result.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY {
					t.Errorf("result %d = %v", i, result)
				}
			}
		})
	}
}

// rejectSiloAfter answers Silo's requests with 401 once Shoko was asked twice.
type rejectSiloAfter struct{ shoko *flakyShoko }

func (r rejectSiloAfter) RoundTrip(request *http.Request) (*http.Response, error) {
	if r.shoko.requests == 2 && strings.HasPrefix(request.URL.Path, "/api/v2/") {
		return &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Body: http.NoBody, Request: request}, nil
	}
	return r.shoko.RoundTrip(request)
}

func TestApplyEventsRetriesWhileThePluginIsNotConfigured(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.items["item-1"] = itemJSON("item-1", false, testVFSFile)
	srv := &watchSyncServer{runtime: &runtimeServer{}}

	result := applyOne(t, srv, server.URL, stopEvent("item-1", true, 1400, 1420))
	if result.GetStatus() != pluginv1.WatchSyncApplyStatus_WATCH_SYNC_APPLY_STATUS_RETRY {
		t.Fatalf("status = %v, fault = %v", result.GetStatus(), result.GetFault())
	}
}

func TestExchangeAPIKeyChecksShokoAndSilo(t *testing.T) {
	_, server := newFakeBackends(t)
	srv := configuredWatchSync(t, server.URL)
	request := func(shokoKey, siloKey string) *pluginv1.WatchSyncExchangeAPIKeyRequest {
		return &pluginv1.WatchSyncExchangeAPIKeyRequest{
			CapabilityId: watchSyncCapability,
			ApiKey:       shokoKey,
			ProviderConfig: &pluginv1.WatchSyncProviderConfig{
				Values:       map[string]string{siloBaseURLKey: server.URL, siloProfileIDKey: testProfileID},
				SecretValues: map[string]string{siloAPIKeyKey: siloKey},
			},
		}
	}

	response, err := srv.ExchangeAPIKey(context.Background(), request(" "+testShokoUserKey+" ", testSiloKey))
	if err != nil {
		t.Fatal(err)
	}
	if response.GetFault() != nil {
		t.Fatalf("fault = %v", response.GetFault())
	}
	if response.GetCredentials().GetAccessToken() != testShokoUserKey {
		t.Fatalf("access token = %q", response.GetCredentials().GetAccessToken())
	}
	wantAttributes := map[string]string{siloBaseURLKey: server.URL, siloAPIKeyKey: testSiloKey, siloProfileIDKey: testProfileID}
	if got := response.GetCredentials().GetSecretAttributes(); !reflect.DeepEqual(got, wantAttributes) {
		t.Fatalf("secret attributes = %v", got)
	}
	if account := response.GetAccount(); account.GetExternalSubject() != "5" || account.GetUsername() != "tan" {
		t.Fatalf("account = %v", account)
	}

	for name, req := range map[string]*pluginv1.WatchSyncExchangeAPIKeyRequest{
		"bad Shoko key": request("wrong", testSiloKey),
		"bad Silo key":  request(testShokoUserKey, "wrong"),
	} {
		response, err := srv.ExchangeAPIKey(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		if response.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL || response.GetCredentials() != nil {
			t.Fatalf("%s: response = %v", name, response)
		}
	}
}

func TestExchangeAPIKeyFindsTheProfileByName(t *testing.T) {
	_, server := newFakeBackends(t)
	srv := configuredWatchSync(t, server.URL)
	exchange := func(profile string) *pluginv1.WatchSyncCredentialResponse {
		response, err := srv.ExchangeAPIKey(context.Background(), &pluginv1.WatchSyncExchangeAPIKeyRequest{
			CapabilityId: watchSyncCapability,
			ApiKey:       testShokoUserKey,
			ProviderConfig: &pluginv1.WatchSyncProviderConfig{
				Values:       map[string]string{siloBaseURLKey: server.URL, siloProfileIDKey: profile},
				SecretValues: map[string]string{siloAPIKeyKey: testSiloKey},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return response
	}

	response := exchange(" tan ")
	if response.GetFault() != nil {
		t.Fatalf("fault = %v", response.GetFault())
	}
	if got := response.GetCredentials().GetSecretAttributes()[siloProfileIDKey]; got != testProfileID {
		t.Fatalf("stored profile = %q, want %q", got, testProfileID)
	}

	response = exchange("1")
	fault := response.GetFault()
	if fault.GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_REQUEST || response.GetCredentials() != nil {
		t.Fatalf("response = %v", response)
	}
	if !strings.Contains(fault.GetSafeMessage(), "Guest, Tan") {
		t.Fatalf("message = %q, want the account's profile names", fault.GetSafeMessage())
	}
}

func TestShokoEpisodeIDsReadsOnlyTheFileName(t *testing.T) {
	got := shokoEpisodeIDs([]string{
		`/vfs/Odd [Shoko Episode=1] dir/Season 01/Show - S01E02 [Shoko Series=7] [Shoko Episode=12] [Shoko File=3].mkv`,
		`D:\vfs\Show\Show - S01E01 [Shoko Series=7] [Shoko Episode=11] [Shoko File=2].mkv`,
		`Show - S01E02 [Shoko Series=7] [Shoko Episode=12] [Shoko File=4].mkv`,
		`/media/elsewhere/Show - S01E03.mkv`,
	})
	if want := []int{11, 12}; !reflect.DeepEqual(got, want) {
		t.Fatalf("episodes = %v, want %v", got, want)
	}
}

func listContext(baseURL string, importOn bool) *pluginv1.WatchSyncAuthenticatedContext {
	ctx := watchContext(baseURL)
	ctx.ConnectionSettings = map[string]string{importWatchedSetting: fmt.Sprint(importOn)}
	return ctx
}

func TestListRemoteStateIsOffByDefault(t *testing.T) {
	backends, server := newFakeBackends(t)
	srv := configuredWatchSync(t, server.URL)
	for name, ctx := range map[string]*pluginv1.WatchSyncAuthenticatedContext{
		"turned off":   listContext(server.URL, false),
		"setting sent": watchContext(server.URL),
	} {
		response, err := srv.ListRemoteState(context.Background(), &pluginv1.WatchSyncListRemoteStateRequest{Context: ctx, PageSize: 1000})
		if err != nil {
			t.Fatal(err)
		}
		if len(response.GetItems()) != 0 || response.GetNextPageToken() != "" || response.GetFault() != nil || response.GetCompleteSnapshot() {
			t.Fatalf("%s: response = %v", name, response)
		}
	}
	if len(backends.watchedQuery) != 0 {
		t.Fatalf("Shoko was asked for watched episodes while importing is off: %v", backends.watchedQuery)
	}
}

func TestListRemoteStateListsWatchedEpisodes(t *testing.T) {
	backends, server := newFakeBackends(t)
	backends.watched["1"] = `{"total":4,"list":[
		{"IDs":{"ID":42,"ParentSeries":7,"AniDB":900,"TvDB":[5001],"TMDB":{"Episode":[7001,7002]},"IMDB":[]},"Name":"Episode 3","Watched":"2026-11-01T20:15:00Z","WatchCount":2},
		{"IDs":{"ID":43,"ParentSeries":7,"AniDB":901,"TvDB":[],"TMDB":{"Episode":[]}},"Name":"Unlinked","Watched":"2026-11-02T20:15:00Z","WatchCount":1}
	]}`
	backends.watched["2"] = `{"total":4,"list":[
		{"IDs":{"ID":44,"TMDB":{"Episode":[7003]}},"Name":"No date","Watched":null},
		{"IDs":{"ID":45,"IMDB":["tt0000045"]},"Name":"Local time","Watched":"2026-11-03T08:00:00.123","WatchCount":0}
	]}`
	srv := configuredWatchSync(t, server.URL)
	list := func(token string) *pluginv1.WatchSyncListRemoteStateResponse {
		t.Helper()
		response, err := srv.ListRemoteState(context.Background(), &pluginv1.WatchSyncListRemoteStateRequest{
			Context:    listContext(server.URL, true),
			PageSize:   2,
			PageToken:  token,
			StateKinds: []pluginv1.WatchSyncRemoteStateKind{pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_WATCHED},
		})
		if err != nil {
			t.Fatal(err)
		}
		if response.GetFault() != nil {
			t.Fatalf("fault = %v", response.GetFault())
		}
		return response
	}

	first := list("")
	if first.GetNextPageToken() != "2" || first.GetNextCursor() != "" {
		t.Fatalf("first page token = %q, cursor = %q", first.GetNextPageToken(), first.GetNextCursor())
	}
	if len(first.GetItems()) != 1 {
		t.Fatalf("first page items = %v", first.GetItems())
	}
	item := first.GetItems()[0]
	if item.GetProviderItemKey() != "episode:42" {
		t.Fatalf("provider item key = %q", item.GetProviderItemKey())
	}
	// The same IDs episodeIDs gives the Silo episode, so Silo's matcher finds
	// it, and no season or episode number for it to misread.
	if want := map[string]string{"tvdb": "5001", "tmdb": "7001"}; !reflect.DeepEqual(item.GetMedia().GetExternalIds(), want) {
		t.Fatalf("external IDs = %v, want %v", item.GetMedia().GetExternalIds(), want)
	}
	if item.GetMedia().GetMediaType() != pluginv1.WatchSyncMediaType_WATCH_SYNC_MEDIA_TYPE_EPISODE ||
		item.GetMedia().GetSeasonNumber() != 0 || item.GetMedia().GetEpisodeNumber() != 0 || len(item.GetMedia().GetSeriesExternalIds()) != 0 {
		t.Fatalf("media = %v", item.GetMedia())
	}
	if item.GetWatched().GetPlayCount() != 2 || item.GetWatched().GetLastWatchedAt().AsTime().Format("2006-01-02T15:04:05Z") != "2026-11-01T20:15:00Z" {
		t.Fatalf("watched = %v", item.GetWatched())
	}
	if len(first.GetWarnings()) != 1 || !strings.Contains(first.GetWarnings()[0], "1 watched Shoko episodes with no TVDB") {
		t.Fatalf("first page warnings = %v", first.GetWarnings())
	}

	second := list("2")
	if second.GetNextPageToken() != "" {
		t.Fatalf("last page token = %q", second.GetNextPageToken())
	}
	if len(second.GetItems()) != 1 || second.GetItems()[0].GetProviderItemKey() != "episode:45" ||
		second.GetItems()[0].GetWatched().GetPlayCount() != 1 ||
		second.GetItems()[0].GetWatched().GetLastWatchedAt().AsTime().Format("2006-01-02T15:04:05.000Z") != "2026-11-03T08:00:00.123Z" {
		t.Fatalf("second page items = %v", second.GetItems())
	}
	if len(second.GetWarnings()) != 1 || !strings.Contains(second.GetWarnings()[0], "no watched date") {
		t.Fatalf("second page warnings = %v", second.GetWarnings())
	}
	if want := []string{"includeWatched=only&page=1&pageSize=2", "includeWatched=only&page=2&pageSize=2"}; !reflect.DeepEqual(backends.watchedQuery, want) {
		t.Fatalf("Shoko queries = %v, want %v", backends.watchedQuery, want)
	}
}

func TestListRemoteStateFaults(t *testing.T) {
	_, server := newFakeBackends(t)
	srv := configuredWatchSync(t, server.URL)

	response, err := srv.ListRemoteState(context.Background(), &pluginv1.WatchSyncListRemoteStateRequest{Context: listContext(server.URL, true), PageToken: "x"})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_REQUEST {
		t.Fatalf("bad token: fault = %v", response.GetFault())
	}

	ctx := listContext(server.URL, true)
	ctx.Credentials.AccessToken = "revoked"
	response, err = srv.ListRemoteState(context.Background(), &pluginv1.WatchSyncListRemoteStateRequest{Context: ctx})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetFault().GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_INVALID_CREDENTIAL {
		t.Fatalf("revoked key: fault = %v", response.GetFault())
	}

	response, err = srv.ListRemoteState(context.Background(), &pluginv1.WatchSyncListRemoteStateRequest{
		Context:    listContext(server.URL, true),
		StateKinds: []pluginv1.WatchSyncRemoteStateKind{pluginv1.WatchSyncRemoteStateKind_WATCH_SYNC_REMOTE_STATE_KIND_PROGRESS},
	})
	if err != nil || len(response.GetItems()) != 0 || response.GetFault() != nil {
		t.Fatalf("progress request: response = %v, err = %v", response, err)
	}
}

// Daily Shoko answers 403 for an episode the profile's user may not see
// because of its restricted tags, which retrying cannot change.
func TestEpisodeFaultNamesAnEpisodeShokoHides(t *testing.T) {
	err := &shoko.HTTPError{Endpoint: "/Episode/42/Watched/true", StatusCode: http.StatusForbidden}
	fault := episodeFault(42, err, "mark watched")
	if fault.GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_PERMANENT || !strings.Contains(fault.GetSafeMessage(), "restricted tags") {
		t.Fatalf("fault = %v", fault)
	}
}

// A 404 with a message is an episode Shoko does not have; one with no body is
// a route it does not serve, as while its APIv3 is turned off, which is worth
// retrying.
func TestEpisodeFaultTellsAMissingEpisodeFromAMissingAPI(t *testing.T) {
	missing := episodeFault(42, &shoko.HTTPError{Endpoint: "/Episode/42", StatusCode: http.StatusNotFound, Detail: `"No Episode entry for the given episodeID"`}, "read")
	if !strings.Contains(missing.GetSafeMessage(), "has no episode 42") {
		t.Fatalf("missing episode fault = %v", missing)
	}
	off := episodeFault(42, &shoko.HTTPError{Endpoint: "/Episode/42", StatusCode: http.StatusNotFound}, "read")
	if off.GetCode() != pluginv1.WatchSyncFaultCode_WATCH_SYNC_FAULT_CODE_TEMPORARY || !strings.Contains(off.GetSafeMessage(), "APIv3") {
		t.Fatalf("missing route fault = %v", off)
	}
}
