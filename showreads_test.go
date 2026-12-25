package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/config"
	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
	"golang.org/x/net/websocket"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

// versionedShoko is a fake Shoko whose groups each have the series 1 to 3, the
// first with a special. Every name it sends carries its current version, so a
// response shows how old the data in it is.
type versionedShoko struct {
	version  atomic.Int64
	requests atomic.Int64
	// answer, if set, can answer a request itself.
	answer func(w http.ResponseWriter, r *http.Request) bool
}

func (f *versionedShoko) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.requests.Add(1)
	if f.answer != nil && f.answer(w, r) {
		return
	}
	version := f.version.Load()
	path := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v3/"), "/")
	id := 0
	if len(path) > 1 {
		id, _ = strconv.Atoi(path[1])
	}
	switch {
	case path[0] == "Group" && len(path) == 2:
		fmt.Fprintf(w, `{"ids":{"id":%d,"mainSeries":1},"name":"Show v%d.","images":{"posters":[{"id":1,"type":"Poster","source":"AniDB","available":true,"languageCode":"v%d."}]}}`, id, version, version)
	case path[0] == "Group":
		var list []string
		for series := 1; series <= 3; series++ {
			list = append(list, fmt.Sprintf(`{"ids":{"id":%d,"parentGroup":%d},"name":"Series %d v%d.","aniDB":{"type":"TV","airDate":"201%d-01-01"}}`, series, id, series, version, series))
		}
		fmt.Fprintf(w, `[%s]`, strings.Join(list, ","))
	case path[0] == "Series" && path[2] == "Episode":
		list := fmt.Sprintf(`{"ids":{"id":%d1},"name":"Pilot v%d.","aniDB":{"type":"Episode","episodeNumber":1,"titles":[{"name":"Pilot"}]}}`, id, version)
		total := 1
		if id == 1 {
			total = 2
			list += fmt.Sprintf(`,{"ids":{"id":%d2},"name":"Extra v%d.","aniDB":{"type":"Special","episodeNumber":1,"titles":[{"name":"Extra"}]}}`, id, version)
		}
		fmt.Fprintf(w, `{"total":%d,"list":[%s]}`, total, list)
	case path[0] == "Series" && path[2] == "Cast":
		fmt.Fprintf(w, `[{"roleName":"Actor","staff":{"id":1,"name":"Actor v%d."},"character":{"name":"Hero"}}]`, version)
	case path[0] == "Series":
		fmt.Fprint(w, `[]`)
	default:
		http.NotFound(w, r)
	}
}

func versionedServer(t *testing.T, fake *versionedShoko) *metadataServer {
	t.Helper()
	fake.version.Store(1)
	server := httptest.NewServer(fake)
	t.Cleanup(server.Close)
	return serverFor(t, server.URL)
}

func serverFor(t *testing.T, url string) *metadataServer {
	t.Helper()
	client, err := shoko.NewClient(shoko.Config{BaseURL: url, APIKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: filepath.Join(t.TempDir(), "vfs"), AllowedSourceRoots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	s := &metadataServer{runtime: &runtimeServer{client: client, reconciler: reconciler}}
	s.runtime.setShowPosters(client, nil)
	return s
}

var shokoVersion = regexp.MustCompile(` v(\d+)\.`)

// oldest is the oldest version of Shoko's data in a response.
func oldest(t *testing.T, message proto.Message) int64 {
	result := int64(-1)
	for _, match := range shokoVersion.FindAllStringSubmatch(" "+strings.ReplaceAll(prototext.Format(message), `"v`, `" v`), -1) {
		version, _ := strconv.ParseInt(match[1], 10, 64)
		if result < 0 || version < result {
			result = version
		}
	}
	if result < 0 {
		t.Errorf("no version in %v", message)
	}
	return result
}

// showCall makes one of the calls Silo refreshes group 5 with: "search",
// "metadata", "images", "seasons", or the number of a season.
func showCall(ctx context.Context, server *metadataServer, name string) (proto.Message, error) {
	return groupCall(ctx, server, 5, name)
}

func groupCall(ctx context.Context, server *metadataServer, group int, name string) (proto.Message, error) {
	id := fmt.Sprintf("group:%d", group)
	ids := stringStruct(map[string]string{"shoko": id, "shoko_group": strconv.Itoa(group)})
	switch name {
	case "search":
		return server.Search(ctx, &pluginv1.SearchMetadataRequest{ItemType: "series", ProviderIds: ids})
	case "metadata":
		return server.GetMetadata(ctx, &pluginv1.GetMetadataRequest{ItemType: "series", ProviderId: id, ProviderIds: ids})
	case "images":
		return server.GetImages(ctx, &pluginv1.GetImagesRequest{ItemType: "series", ProviderId: id, ProviderIds: ids})
	case "seasons":
		return server.GetSeasons(ctx, &pluginv1.GetSeasonsRequest{SeriesProviderId: id, ProviderIds: ids})
	}
	season, _ := strconv.Atoi(name)
	return server.GetEpisodes(ctx, &pluginv1.GetEpisodesRequest{SeriesProviderId: id, ProviderIds: ids, SeasonNumber: int32(season)})
}

func showCalls(t *testing.T, server *metadataServer, names ...string) {
	t.Helper()
	for _, name := range names {
		if _, err := showCall(t.Context(), server, name); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// requestsOf counts the requests the calls send.
func requestsOf(t *testing.T, server *metadataServer, fake *versionedShoko, names ...string) int64 {
	t.Helper()
	before := fake.requests.Load()
	showCalls(t, server, names...)
	return fake.requests.Load() - before
}

func TestRefreshReadsEachEpisodeListOnce(t *testing.T) {
	fake := &versionedShoko{}
	server := versionedServer(t, fake)
	// Search and GetMetadata each read the group and its series, GetMetadata
	// three details of every series, GetImages the group, and GetSeasons the
	// episodes of every series.
	if got, want := requestsOf(t, server, fake, "search", "metadata", "images", "seasons", "0", "1", "2", "3"), int64(2+2+9+1+3); got != want {
		t.Errorf("a refresh sent %d requests, want %d", got, want)
	}
	// Each season asked for again, as by an artwork picker, is read again.
	if got := requestsOf(t, server, fake, "1", "seasons"); got != 2+5 {
		t.Errorf("repeated calls sent %d requests, want 7", got)
	}
}

// What a refresh shares is never given to one that begins later, whichever
// call it begins with and wherever the one before it stopped. No event ends
// the earlier one: Shoko does not send one for every change, and the live
// connection can be down.
func TestRefreshNeverUsesAnEarlierOnes(t *testing.T) {
	refreshes := map[string][]string{
		"refresh of a show":    {"search", "metadata", "images", "seasons", "0", "1", "2", "3"},
		"identify":             {"metadata", "images", "seasons", "0", "1", "2", "3"},
		"refresh of a season":  {"search", "seasons", "2"},
		"refresh of a special": {"search", "seasons", "0"},
	}
	earlier := refreshes["refresh of a show"]
	for name, calls := range refreshes {
		for stopped := range len(earlier) + 1 {
			fake := &versionedShoko{}
			server := versionedServer(t, fake)
			showCalls(t, server, earlier[:stopped]...)
			fake.version.Store(2)
			for _, call := range calls {
				message, err := showCall(t.Context(), server, call)
				if err != nil {
					t.Fatal(err)
				}
				if got := oldest(t, message); got != 2 {
					t.Errorf("%s after %v: %s has data from before the change", name, earlier[:stopped], call)
				}
			}
		}
	}
}

// Silo can name the show in Search in other ways than in the calls after it.
func TestSearchEndsSharingHoweverItNamesTheShow(t *testing.T) {
	for name, ids := range map[string]map[string]string{
		"provider ID":                   {"shoko": "group:5"},
		"group ID":                      {"shoko_group": "5"},
		"file of a series since moved":  {"shoko_group": "5", "_filepath": "/vfs/Other [Shoko Group=7]/Season 01/x.mkv"},
		"group ID beside another group": {"shoko_group": "7", "shoko": "group:5"},
	} {
		fake := &versionedShoko{}
		server := versionedServer(t, fake)
		showCalls(t, server, "metadata")
		if _, err := server.Search(t.Context(), &pluginv1.SearchMetadataRequest{ItemType: "series", ProviderIds: stringStruct(ids)}); err != nil {
			t.Fatal(err)
		}
		if got := requestsOf(t, server, fake, "seasons"); got != 2+3 {
			t.Errorf("%s: GetSeasons sent %d requests after a Search, want 5", name, got)
		}
	}
}

// Several refreshes of one show run at once while Shoko changes all the time.
// No call may be given data from before its own refresh began.
func TestOverlappingRefreshesStayFresh(t *testing.T) {
	fake := &versionedShoko{}
	server := versionedServer(t, fake)
	done := make(chan struct{})
	var background, wg sync.WaitGroup
	background.Go(func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(200 * time.Microsecond):
				if fake.version.Add(1)%64 == 0 {
					server.runtime.reads.endAll()
				}
			}
		}
	})
	for worker := range 6 {
		wg.Go(func() {
			for range 15 {
				began := fake.version.Load()
				check := func(call string) {
					message, err := showCall(t.Context(), server, call)
					if err != nil {
						t.Error(err)
					} else if got := oldest(t, message); got < began {
						t.Errorf("%s has data of version %d in a refresh that began at %d", call, got, began)
					}
				}
				if worker%3 != 0 { // identify sends no Search
					check("search")
				}
				if worker%3 != 1 { // a season refresh sends no GetMetadata
					check("metadata")
				}
				check("seasons")
				var seasons sync.WaitGroup
				for season := range 4 {
					seasons.Go(func() { check(strconv.Itoa(season)) })
				}
				seasons.Wait()
			}
		})
	}
	wg.Wait()
	close(done)
	background.Wait()
}

// An event from Shoko ends sharing, also for the reads under way.
func TestEventDuringRefreshEndsSharing(t *testing.T) {
	fake := &versionedShoko{}
	server := versionedServer(t, fake)
	showCalls(t, server, "metadata")
	server.runtime.reads.endAll()
	if got := requestsOf(t, server, fake, "seasons"); got != 2+3 {
		t.Errorf("GetSeasons sent %d requests after an event, want 5", got)
	}
	var once sync.Once
	fake.answer = func(_ http.ResponseWriter, r *http.Request) bool {
		if strings.HasSuffix(r.URL.Path, "/Cast") {
			once.Do(server.runtime.reads.endAll)
		}
		return false
	}
	showCalls(t, server, "metadata")
	if got := requestsOf(t, server, fake, "seasons"); got != 2+3 {
		t.Errorf("GetSeasons sent %d requests after an event during GetMetadata, want 5", got)
	}
}

// Any event of a real event stream ends sharing, also one the plugin has no
// other use for.
func TestShokoEventStreamEndsSharing(t *testing.T) {
	delay := liveStartDelay
	liveStartDelay = 0
	t.Cleanup(func() { liveStartDelay = delay })
	liveUpdatesEnabled = true
	t.Cleanup(func() { liveUpdatesEnabled = false })

	fake := &versionedShoko{}
	fake.version.Store(1)
	send := make(chan struct{})
	mux := http.NewServeMux()
	mux.Handle("/", fake)
	mux.HandleFunc("/signalr/aggregate/negotiate", func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"negotiateVersion":1,"connectionId":"c","connectionToken":"t","availableTransports":[{"transport":"WebSockets","transferFormats":["Text"]}]}`)
	})
	mux.Handle("/signalr/aggregate", websocket.Server{
		Handshake: func(*websocket.Config, *http.Request) error { return nil },
		Handler: func(ws *websocket.Conn) {
			var message string
			_ = websocket.Message.Receive(ws, &message)
			_ = websocket.Message.Send(ws, "{}\x1e")
			for range send {
				_ = websocket.Message.Send(ws, `{"type":1,"target":"something:new","arguments":[]}`+"\x1e")
			}
		},
	})
	shokoServer := httptest.NewServer(mux)
	t.Cleanup(shokoServer.Close)
	t.Cleanup(func() { close(send) })
	server := serverFor(t, shokoServer.URL)
	engine, err := reconcile.New(reconcile.Config{Client: server.runtime.client, Reconciler: server.runtime.reconciler, ManagedFolderMap: map[int]string{1: t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	updates, stop := server.runtime.startLiveUpdates(configuredState{
		cfg:    config.Connection{BaseURL: shokoServer.URL, APIKey: "secret", LiveUpdates: true},
		client: server.runtime.client, reconciler: server.runtime.reconciler, engine: engine,
	})
	t.Cleanup(stop)

	showCalls(t, server, "metadata")
	select {
	case send <- struct{}{}:
	case <-time.After(10 * time.Second):
		t.Fatal("the plugin did not connect to the event stream")
	}
	events := func() (count int) {
		updates.status.update(func(s *liveStatus) { count = s.events })
		return count
	}
	for deadline := time.Now().Add(10 * time.Second); events() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the event did not arrive")
		}
	}
	if got := requestsOf(t, server, fake, "seasons"); got != 2+3 {
		t.Errorf("GetSeasons sent %d requests after an event, want 5", got)
	}
}

func TestSharedReadsEndWithTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := &shoko.Client{}
		var reads showReads
		share := func() {
			reads.shareGroup(reads.begin(client, 5), shoko.Group{}, []shoko.Series{{}})
		}
		share()
		time.Sleep(maxRunAge - time.Second)
		if run, _, _ := reads.forSeasons(client, 5); run == nil {
			t.Error("a run ended early")
		}
		share() // the first run's timer must not end the second
		time.Sleep(maxRunAge - time.Second)
		if run, _, _ := reads.forSeasons(client, 5); run == nil {
			t.Error("a run was ended by the timer of the one before it")
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if len(reads.runs) != 0 {
			t.Errorf("%d runs held after their time", len(reads.runs))
		}
	})
}

// A failed GetSeasons or GetMetadata fails no other call, and is not repeated
// to later ones.
func TestFailedReadIsNotShared(t *testing.T) {
	fake := &versionedShoko{}
	var failing atomic.Value
	failing.Store("/Series/2/Episode")
	fake.answer = func(w http.ResponseWriter, r *http.Request) bool {
		if part := failing.Load().(string); part == "" || !strings.HasSuffix(r.URL.Path, part) {
			return false
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return true
	}
	server := versionedServer(t, fake)
	showCalls(t, server, "metadata")
	if _, err := showCall(t.Context(), server, "seasons"); err == nil {
		t.Fatal("GetSeasons succeeded without a series' episodes")
	}
	showCalls(t, server, "1", "3") // their own series still answer
	failing.Store("")
	showCalls(t, server, "2", "seasons")

	failing.Store("/Group/5/Series")
	if _, err := showCall(t.Context(), server, "metadata"); err == nil {
		t.Fatal("GetMetadata succeeded without the group's series")
	}
	failing.Store("")
	if got := requestsOf(t, server, fake, "seasons"); got != 2+3 {
		t.Errorf("GetSeasons sent %d requests after a failed GetMetadata, want 5", got)
	}
}

// Canceling one call fails no other that runs at the same time or follows.
func TestCanceledCallFailsNoOther(t *testing.T) {
	fake := &versionedShoko{}
	started, release := make(chan struct{}, 64), make(chan struct{})
	var blocking atomic.Bool
	fake.answer = func(_ http.ResponseWriter, r *http.Request) bool {
		if blocking.Load() && strings.HasSuffix(r.URL.Path, "/Episode") {
			started <- struct{}{}
			<-release
		}
		return false
	}
	server := versionedServer(t, fake)
	showCalls(t, server, "metadata")
	blocking.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { _, err := showCall(ctx, server, "seasons"); first <- err }()
	<-started
	go func() { _, err := showCall(t.Context(), server, "seasons"); second <- err }()
	cancel()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Errorf("canceled call: %v", err)
	}
	blocking.Store(false)
	close(release)
	if err := <-second; err != nil {
		t.Errorf("call beside the canceled one: %v", err)
	}
	showCalls(t, server, "0", "1", "2", "3")
}

// A library of 100,000 files has thousands of shows. Only the last few are
// held, and none once they are done with.
func TestSharedReadsAreBounded(t *testing.T) {
	client := &shoko.Client{}
	var reads showReads
	var freed atomic.Int64
	const shows = 2000
	for id := 1; id <= shows; id++ {
		run := reads.begin(client, id)
		runtime.AddCleanup(run, func(int) { freed.Add(1) }, 0)
		reads.shareGroup(run, shoko.Group{}, make([]shoko.Series, 4))
		reads.shareEpisodes(run, map[int][]shoko.Episode{1: make([]shoko.Episode, 12)})
	}
	if len(reads.runs) != maxRuns || reads.runs[shows] == nil || reads.runs[shows-maxRuns+1] == nil {
		t.Errorf("%d runs held, want the last %d", len(reads.runs), maxRuns)
	}
	// Ended runs must not stay in memory until their timers would have fired.
	// The runtime does not promise when it frees each one, so a few may be late.
	const want = (shows - maxRuns) * 95 / 100
	for deadline := time.Now().Add(5 * time.Second); freed.Load() < want && time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		runtime.GC()
	}
	if got := freed.Load(); got < want {
		t.Errorf("%d of %d ended runs were freed, want at least %d", got, shows-maxRuns, want)
	}
	reads.endAll()
	if len(reads.runs) != 0 {
		t.Errorf("%d runs held after all ended", len(reads.runs))
	}
}

// Configure drops everything shared, and a call that was still using the old
// settings shares nothing with the new ones.
func TestConfigureEndsSharing(t *testing.T) {
	fake := &versionedShoko{}
	server := versionedServer(t, fake)
	old := server.runtime.client
	showCalls(t, server, "metadata")
	if len(server.runtime.reads.runs) != 1 {
		t.Fatal("GetMetadata shared nothing")
	}
	if _, err := server.runtime.Configure(t.Context(), &pluginv1.ConfigureRequest{}); err != nil {
		t.Fatal(err)
	}
	if held := len(server.runtime.reads.runs); held != 0 {
		t.Errorf("%d runs held after Configure", held)
	}

	other := &versionedShoko{}
	server = versionedServer(t, other)
	server.runtime.reads.shareGroup(server.runtime.reads.begin(old, 5), shoko.Group{Name: "Old server"}, []shoko.Series{{}})
	if got := requestsOf(t, server, other, "seasons"); got != 2+3 {
		t.Errorf("GetSeasons sent %d requests to the new server, want 5", got)
	}
}

// The VFS can gain a series between GetSeasons and GetEpisodes.
func TestSeriesMissingFromSharedEpisodesIsRead(t *testing.T) {
	fake := &versionedShoko{}
	server := versionedServer(t, fake)
	reads := &server.runtime.reads
	showCalls(t, server, "metadata")
	run, _, members := reads.forSeasons(server.runtime.client, 5)
	reads.shareEpisodes(run, map[int][]shoko.Episode{members[0].IDs.ID: nil})
	message, err := showCall(t.Context(), server, "2")
	if err != nil || len(message.(*pluginv1.GetEpisodesResponse).GetEpisodes()) != 1 {
		t.Errorf("season 2 = %v, %v", message, err)
	}
}
