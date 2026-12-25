package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/config"
	"github.com/crowquillx/silo-shoko-plugin/internal/imagestore"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
	"google.golang.org/protobuf/proto"
)

// These tests measure the metadata handlers and are skipped unless PERF=1.
//
//	SEASONS=1,5,30,100  RTT=0,20,100 (ms)  SVC=0 (ms per request)  RUNS=5  HTTPS=0
//	IDLE=0 (idle connections kept per host; 0 is what the plugin uses)
//
// Latency is slept, once per request on the server and once per TCP (and once
// per TLS 1.3) handshake in the dialer, so wall/RTT counts sequential round
// trips. The default HTTP transport is the one the plugin uses in production.

func perfInts(name, fallback string) []int {
	value := os.Getenv(name)
	if value == "" {
		value = fallback
	}
	var result []int
	for _, part := range strings.Split(value, ",") {
		number, err := strconv.Atoi(part)
		if err != nil {
			panic(err)
		}
		result = append(result, number)
	}
	return result
}

type perfShoko struct {
	groups   map[int][]int // group -> its series
	failNth  int64         // every nth request answers 503, or 0 for none
	rtt, svc time.Duration
	slots    chan struct{} // requests Shoko works on at once, or nil for any number
	fresh    atomic.Int64  // when set, replies carry it and are not cached
	mu       sync.Mutex
	counts   map[string]int
	bodies   sync.Map // URL -> encoded response, so the fake's own cost stays small
	requests atomic.Int64
	bytes    atomic.Int64
	conns    atomic.Int64
}

func (f *perfShoko) reset() {
	f.mu.Lock()
	f.counts = map[string]int{}
	f.mu.Unlock()
	f.requests.Store(0)
	f.bytes.Store(0)
	f.conns.Store(0)
}

func (f *perfShoko) duplicates() (total int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, count := range f.counts {
		total += count - 1
	}
	return total
}

var perfText = strings.Repeat("A quiet town hides an old promise, and the club that finds it has one summer to keep it. ", 5)

func perfUUID(kind, id int) string { return fmt.Sprintf("%08x-0000-4000-8000-%012x", kind, id) }

func perfImage(kind, id int, name string) map[string]any {
	return map[string]any{"primaryUID": perfUUID(kind, id), "resourceID": fmt.Sprintf("/abcdefghijklmnopqrst%08d.jpg", id), "contentType": "image/jpeg", "disabled": false, "desired": false, "id": id, "uid": perfUUID(kind, id), "type": name, "source": "TMDB", "available": true,
		"preferred": true, "languageCode": "en", "width": 2000, "height": 3000}
}

func perfTitles(name string) []any {
	var titles []any
	for i, language := range []string{"x-jat", "en", "ja", "de", "fr", "es", "it", "pt-BR", "ko", "zh-Hans", "ru", "pl", "tr", "ar", "th"} {
		kind := "Official"
		if i == 0 {
			kind = "Main"
		}
		titles = append(titles, map[string]any{"name": name + " " + language, "language": language, "type": kind, "source": "AniDB"})
	}
	return titles
}

func (f *perfShoko) series(group, id int) map[string]any {
	name := fmt.Sprintf("Long Running Show: Part %d", id)
	return map[string]any{
		"ids": map[string]any{"id": id, "parentGroup": group, "aniDB": 10000 + id}, "name": name, "description": perfText,
		"images": map[string]any{"posters": []any{perfImage(1, id, "Poster"), perfImage(2, id, "Poster")}, "backdrops": []any{perfImage(3, id, "Backdrop")}},
		"aniDB":  map[string]any{"id": 10000 + id, "type": "TV", "airDate": "2014-07-06", "endDate": "2014-09-28", "episodeCount": 12, "titles": perfTitles(name), "rating": map[string]any{"value": 780, "maxValue": 1000, "votes": 900}},
	}
}

// episodes gives every series 12 regular episodes, and every third one a
// special and a creditless opening too.
func (f *perfShoko) episodes(id int) map[string]any {
	var list []any
	add := func(number int, kind string) {
		episodeID := id*100 + len(list) + 1
		name := fmt.Sprintf("%s %d of series %d", kind, number, id)
		list = append(list, map[string]any{
			"ids": map[string]any{"id": episodeID, "parentSeries": id, "aniDB": 500000 + episodeID}, "name": name, "description": perfText,
			"images": map[string]any{"backdrops": []any{perfImage(4, episodeID, "Backdrop")}},
			"aniDB":  map[string]any{"id": 500000 + episodeID, "type": kind, "episodeNumber": number, "airDate": "2014-07-06", "titles": perfTitles(name)},
			"tmdb":   map[string]any{"episodes": []any{map[string]any{"id": episodeID, "showID": id, "seasonID": "0123456789abcdef01234567", "alternateOrderingID": "1", "tvdbEpisodeID": 1, "seasonNumber": 1, "episodeNumber": number, "isHidden": false, "runtime": "00:24:00", "airedAt": "2014-07-06", "createdAt": "2024-07-06T00:00:00Z", "lastUpdatedAt": "2024-07-06T00:00:00Z", "title": name, "overview": perfText, "userRating": map[string]any{"value": 7.9, "maxValue": 10, "votes": 40}}}},
		})
	}
	for number := 1; number <= 12; number++ {
		add(number, "Episode")
	}
	if id%3 == 1 {
		add(1, "Special")
		add(1, "Credits")
	}
	return map[string]any{"total": len(list), "list": list}
}

var (
	perfGroupPath  = regexp.MustCompile(`^/api/v3/Group/(\d+)(/Series)?$`)
	perfSeriesPath = regexp.MustCompile(`^/api/v3/Series/(\d+)(/.*)?$`)
)

func (f *perfShoko) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if n := f.requests.Add(1); f.failNth > 0 && n%f.failNth == 0 {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	f.mu.Lock()
	f.counts[r.URL.String()]++
	f.mu.Unlock()
	time.Sleep(f.rtt)
	if f.slots != nil {
		f.slots <- struct{}{}
		time.Sleep(f.svc)
		<-f.slots
	} else {
		time.Sleep(f.svc)
	}
	if data, ok := f.bodies.Load(r.URL.String()); ok {
		f.bytes.Add(int64(len(data.([]byte))))
		_, _ = w.Write(data.([]byte))
		return
	}
	var body any
	if match := perfGroupPath.FindStringSubmatch(r.URL.Path); match != nil {
		id, _ := strconv.Atoi(match[1])
		if match[2] != "" {
			list := []any{}
			for _, series := range f.groups[id] {
				list = append(list, f.series(id, series))
			}
			body = list
		} else {
			body = map[string]any{"ids": map[string]any{"id": id, "mainSeries": f.groups[id][0]}, "name": "Long Running Show", "description": perfText,
				"images": map[string]any{"posters": []any{perfImage(1, f.groups[id][0], "Poster")}, "backdrops": []any{perfImage(3, f.groups[id][0], "Backdrop")}}}
		}
	} else if match := perfSeriesPath.FindStringSubmatch(r.URL.Path); match != nil {
		id, _ := strconv.Atoi(match[1])
		switch match[2] {
		case "/Episode":
			body = f.episodes(id)
		case "/Tags":
			body = []any{map[string]any{"id": 1, "name": "action"}, map[string]any{"id": 2, "name": "slice of life"}}
		case "/Cast":
			roles := []any{map[string]any{"roleName": "Studio", "staff": map[string]any{"id": 1, "name": "Studio One", "type": "Company"}}}
			for i := range 25 {
				roles = append(roles, map[string]any{"roleName": "Actor", "roleDetails": "Main Character", "character": map[string]any{"id": id*100 + i, "name": fmt.Sprintf("Character %d-%d", id, i)},
					"staff": map[string]any{"id": 100 + i, "name": fmt.Sprintf("Actor %d", i), "type": "Person", "image": perfImage(5, 100+i, "Staff")}})
			}
			for i := range 35 { // credits Silo has no use for
				roles = append(roles, map[string]any{"roleName": "Staff", "roleDetails": "Key Animation", "staff": map[string]any{"id": 200 + i, "name": fmt.Sprintf("Animator %d", i), "type": "Person", "image": perfImage(5, 200+i, "Staff")}})
			}
			body = roles
		case "/TMDB/Show":
			body = []any{map[string]any{"contentRatings": []any{map[string]any{"rating": "TV-14", "country": "US"}}}}
		}
	} else if strings.HasPrefix(r.URL.Path, "/api/v3/Image/") {
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write(make([]byte, 300<<10))
		return
	}
	if body == nil {
		http.NotFound(w, r)
		return
	}
	data, _ := json.Marshal(body)
	if version := f.fresh.Load(); version > 0 {
		data = bytes.ReplaceAll(data, []byte("Long Running"), []byte(fmt.Sprintf("v%d Running", version)))
		_, _ = w.Write(bytes.ReplaceAll(data, []byte(" of series"), []byte(fmt.Sprintf(" v%d of series", version))))
		return
	}
	f.bodies.Store(r.URL.String(), data)
	f.bytes.Add(int64(len(data)))
	_, _ = w.Write(data)
}

// slowListener delays the first read of each connection by its handshake.
type slowListener struct {
	net.Listener
	delay time.Duration
}

type slowConn struct {
	net.Conn
	once  sync.Once
	delay time.Duration
}

func (l slowListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &slowConn{Conn: conn, delay: l.delay}, nil
}

func (c *slowConn) Read(p []byte) (int, error) {
	c.once.Do(func() { time.Sleep(c.delay) })
	return c.Conn.Read(p)
}

func perfCPU() time.Duration {
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

func perfServer(t *testing.T, fake *perfShoko) (*metadataServer, *shoko.Client) {
	t.Helper()
	fake.reset()
	if slots := perfInts("CAP", "0")[0]; slots > 0 {
		fake.slots = make(chan struct{}, slots)
	}
	server := httptest.NewUnstartedServer(fake)
	server.Config.ErrorLog = log.New(io.Discard, "", 0) // dropped connections
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			fake.conns.Add(1)
		}
	}
	secure := os.Getenv("HTTPS") == "1"
	handshake := fake.rtt
	if secure {
		handshake *= 2
	}
	server.Listener = slowListener{server.Listener, handshake}
	if secure {
		server.EnableHTTP2 = true
		server.StartTLS()
		certificate := filepath.Join(t.TempDir(), "ca.pem")
		data := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
		if err := os.WriteFile(certificate, data, 0o600); err != nil {
			t.Fatal(err)
		}
		os.Setenv("SSL_CERT_FILE", certificate) // read once per process
	} else {
		server.Start()
	}
	t.Cleanup(func() { server.CloseClientConnections(); server.Close() })
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: filepath.Join(t.TempDir(), "vfs"), AllowedSourceRoots: []string{t.TempDir()}})
	if err != nil {
		t.Fatal(err)
	}
	return &metadataServer{runtime: &runtimeServer{client: client, reconciler: reconciler}, now: func() time.Time { return metadataNow }}, client
}

// refreshLikeSilo makes the calls Silo makes for one show, in its order
// (silo-server 893e2b9, internal/metadata/service.go processInternal): Search,
// GetMetadata, GetImages and GetSeasons together, then the episodes of every
// season, up to 8 at once. It returns a digest of every response.
func refreshLikeSilo(t *testing.T, server *metadataServer, group int) (digest string, longest time.Duration) {
	t.Helper()
	ctx := context.Background()
	id := fmt.Sprintf("group:%d", group)
	ids := stringStruct(map[string]string{"shoko_group": strconv.Itoa(group), "shoko": id})
	call := func(send func() (proto.Message, error)) []byte {
		message, err := send()
		if err != nil {
			t.Error(err)
			return nil
		}
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(message)
		if err != nil {
			t.Error(err)
		}
		return data
	}
	hash := sha256.New()
	hash.Write(call(func() (proto.Message, error) {
		return server.Search(ctx, &pluginv1.SearchMetadataRequest{Query: "Long Running Show", ItemType: "series", ProviderIds: ids, Language: "en"})
	}))
	hash.Write(call(func() (proto.Message, error) {
		return server.GetMetadata(ctx, &pluginv1.GetMetadataRequest{ItemType: "series", ProviderId: id, ProviderIds: ids, Language: "en"})
	}))
	var images []byte
	var seasons *pluginv1.GetSeasonsResponse
	var wg sync.WaitGroup
	wg.Go(func() {
		images = call(func() (proto.Message, error) {
			return server.GetImages(ctx, &pluginv1.GetImagesRequest{ItemType: "series", ProviderId: id, ProviderIds: ids, Language: "en"})
		})
	})
	hash.Write(call(func() (proto.Message, error) {
		var err error
		seasons, err = server.GetSeasons(ctx, &pluginv1.GetSeasonsRequest{SeriesProviderId: id, ProviderIds: ids, Language: "en"})
		return seasons, err
	}))
	wg.Wait()
	hash.Write(images)
	parts := make([][]byte, len(seasons.GetSeasons()))
	limit := make(chan struct{}, 8)
	for i, season := range seasons.GetSeasons() {
		limit <- struct{}{}
		wg.Go(func() {
			defer func() { <-limit }()
			parts[i] = call(func() (proto.Message, error) {
				return server.GetEpisodes(ctx, &pluginv1.GetEpisodesRequest{SeriesProviderId: id, ProviderIds: ids, SeasonNumber: season.GetSeasonNumber(), Language: "en"})
			})
		})
	}
	wg.Wait()
	for i, part := range parts {
		if len(part) == 0 {
			t.Errorf("season %d has no episodes", seasons.GetSeasons()[i].GetSeasonNumber())
		}
		hash.Write(part)
	}
	return fmt.Sprintf("%x", hash.Sum(nil))[:12], 0
}

func perfSpread(walls []time.Duration) string {
	slices.Sort(walls)
	return fmt.Sprintf("median %v (%v-%v, n=%d)", walls[len(walls)/2].Round(time.Millisecond/10), walls[0].Round(time.Millisecond/10), walls[len(walls)-1].Round(time.Millisecond/10), len(walls))
}

func perfOnly(t *testing.T) {
	if os.Getenv("PERF") != "1" {
		t.Skip("set PERF=1 to measure")
	}
}

func perfGroup(seasons int) map[int][]int {
	series := make([]int, seasons)
	for i := range series {
		series[i] = i + 1
	}
	return map[int][]int{5: series}
}

// TestPerfShow refreshes one show.
func TestPerfShow(t *testing.T) {
	perfOnly(t)
	for _, seasons := range perfInts("SEASONS", "1,5,30,100") {
		for _, rtt := range perfInts("RTT", "0") {
			fake := &perfShoko{groups: perfGroup(seasons), rtt: time.Duration(rtt) * time.Millisecond, svc: time.Duration(perfInts("SVC", "0")[0]) * time.Millisecond}
			server, _ := perfServer(t, fake)
			var walls []time.Duration
			var digest string
			for range perfInts("RUNS", "5")[0] {
				server.runtime.setShowPosters(nil, nil)
				fake.reset()
				started := time.Now()
				digest, _ = refreshLikeSilo(t, server, 5)
				walls = append(walls, time.Since(started))
			}
			sequential := ""
			if rtt > 0 {
				sequential = fmt.Sprintf(" wall/RTT=%.0f", float64(walls[len(walls)/2])/float64(fake.rtt))
			}
			fmt.Printf("show seasons=%d rtt=%dms: requests=%d duplicates=%d conns=%d MB=%.1f %s%s digest=%s\n",
				seasons, rtt, fake.requests.Load(), fake.duplicates(), fake.conns.Load(), float64(fake.bytes.Load())/1e6, perfSpread(walls), sequential, digest)
		}
	}
}

// TestPerfSeasonEpisodes asks for one season's episodes, which Silo also does
// alone for a season or episode refresh. Silo gives the call 30 seconds.
func TestPerfSeasonEpisodes(t *testing.T) {
	perfOnly(t)
	for _, seasons := range perfInts("SEASONS", "1,5,30,100") {
		for _, rtt := range perfInts("RTT", "20,100") {
			fake := &perfShoko{groups: perfGroup(seasons), rtt: time.Duration(rtt) * time.Millisecond, svc: time.Duration(perfInts("SVC", "0")[0]) * time.Millisecond}
			server, _ := perfServer(t, fake)
			for _, season := range []int32{1, 0} {
				var walls []time.Duration
				failed := error(nil)
				for range perfInts("RUNS", "5")[0] {
					fake.reset()
					ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
					started := time.Now()
					_, err := server.GetEpisodes(ctx, &pluginv1.GetEpisodesRequest{SeriesProviderId: "group:5", SeasonNumber: season})
					walls = append(walls, time.Since(started))
					cancel()
					if err != nil {
						failed = err
					}
				}
				fmt.Printf("GetEpisodes seasons=%d season=%d rtt=%dms: requests=%d %s error=%v\n", seasons, season, rtt, fake.requests.Load(), perfSpread(walls), failed)
			}
		}
	}
}

// TestPerfLibrary refreshes 600 shows holding 800 series, 8 at a time.
func TestPerfLibrary(t *testing.T) {
	perfOnly(t)
	groups := map[int][]int{}
	next := 1
	for _, size := range []struct{ groups, series int }{{522, 1}, {49, 2}, {20, 4}, {6, 8}, {2, 16}, {1, 20}} {
		for range size.groups {
			id := len(groups) + 1
			for range size.series {
				groups[id] = append(groups[id], next)
				next++
			}
		}
	}
	for _, rtt := range perfInts("RTT", "0") {
		fake := &perfShoko{groups: groups, rtt: time.Duration(rtt) * time.Millisecond, svc: time.Duration(perfInts("SVC", "0")[0]) * time.Millisecond}
		server, _ := perfServer(t, fake)
		var walls, cpus []time.Duration
		for range perfInts("RUNS", "5")[0] {
			fake.reset()
			cpu := perfCPU()
			started := time.Now()
			ids := make(chan int, len(groups))
			for id := range groups {
				ids <- id
			}
			close(ids)
			var wg sync.WaitGroup
			for range perfInts("WORKERS", "8")[0] {
				wg.Go(func() {
					for id := range ids {
						refreshLikeSilo(t, server, id)
					}
				})
			}
			wg.Wait()
			walls = append(walls, time.Since(started))
			cpus = append(cpus, perfCPU()-cpu)
		}
		runtime.GC()
		var memory runtime.MemStats
		runtime.ReadMemStats(&memory)
		fmt.Printf("library live heap after=%dMB ", memory.HeapAlloc>>20)
		fmt.Printf("library cpu %s ", perfSpread(cpus))
		fmt.Printf("library groups=%d series=%d rtt=%dms: requests=%d duplicates=%d conns=%d MB=%.1f %s\n",
			len(groups), next-1, rtt, fake.requests.Load(), fake.duplicates(), fake.conns.Load(), float64(fake.bytes.Load())/1e6, perfSpread(walls))
	}
}

// TestPerfImages resolves one batch of image paths in the S3 mode: cold, again,
// and after a plugin restart.
func TestPerfImages(t *testing.T) {
	perfOnly(t)
	for _, rtt := range perfInts("RTT", "0,20,100") {
		fake := &perfShoko{groups: perfGroup(1), rtt: time.Duration(rtt) * time.Millisecond}
		server, client := perfServer(t, fake)
		var objects sync.Map
		var s3Requests atomic.Int64
		bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s3Requests.Add(1)
			time.Sleep(fake.rtt)
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("ETag", `"etag"`)
			w.Header().Set("Last-Modified", "Mon, 09 Nov 2026 00:00:00 GMT")
			if r.Method == http.MethodPut {
				objects.Store(r.URL.Path, true)
			} else if _, ok := objects.Load(r.URL.Path); !ok {
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer bucket.Close()
		restart := func() {
			store, err := imagestore.New(imagestore.Config{Endpoint: bucket.URL, Bucket: "images", AccessKeyID: "key", SecretAccessKey: "secret"}, client.Image)
			if err != nil {
				t.Fatal(err)
			}
			server.runtime.images = store
		}
		for _, mode := range []config.ImageMode{config.ImageS3, config.ImageDirect} {
			server.runtime.cfg = config.Connection{BaseURL: "http://shoko.example", ImageMode: mode}
			request := &pluginv1.ResolveImageURLsRequest{}
			for i := range 101 {
				request.Paths = append(request.Paths, "image/"+perfUUID(1, i+1))
			}
			walls := map[string][]time.Duration{}
			counts := map[string]string{}
			for range perfInts("RUNS", "5")[0] {
				objects.Clear()
				restart()
				for _, step := range []string{"cold", "warm", "restarted"} {
					if step == "restarted" {
						restart()
					}
					fake.reset()
					s3Requests.Store(0)
					started := time.Now()
					response, err := server.ResolveImageURLs(context.Background(), request)
					walls[step] = append(walls[step], time.Since(started))
					if err != nil || len(response.GetUrls()) != 101 || response.GetUrls()[request.Paths[7]] == "" {
						t.Fatal(err, response)
					}
					counts[step] = fmt.Sprintf("shoko=%d s3=%d shoko-conns=%d", fake.requests.Load(), s3Requests.Load(), fake.conns.Load())
				}
			}
			for _, step := range []string{"cold", "warm", "restarted"} {
				fmt.Printf("images=101 mode=%s rtt=%dms %s: %s %s\n", mode, rtt, step, counts[step], perfSpread(walls[step]))
			}
		}
	}
}

// TestPerfFlaky counts the seasons Silo gets no episodes for in one refresh
// when Shoko answers 503 to one request in 100.
func TestPerfFlaky(t *testing.T) {
	perfOnly(t)
	for _, seasons := range perfInts("SEASONS", "5,30,100") {
		fake := &perfShoko{groups: perfGroup(seasons), failNth: 100}
		server, _ := perfServer(t, fake)
		failed := 0
		for season := range seasons + 1 {
			if _, err := server.GetEpisodes(context.Background(), &pluginv1.GetEpisodesRequest{SeriesProviderId: "group:5", SeasonNumber: int32(season)}); err != nil {
				failed++
			}
		}
		fmt.Printf("flaky seasons=%d: %d of %d season calls failed, requests=%d\n", seasons, failed, seasons+1, fake.requests.Load())
	}
}

// TestPerfImagesAfterRestart resolves IMAGES images the bucket already holds,
// 50 a batch and one batch after another, as when browsing, in a new process.
func TestPerfImagesAfterRestart(t *testing.T) {
	perfOnly(t)
	total := perfInts("IMAGES", "5000")[0]
	for _, rtt := range perfInts("RTT", "20") {
		var heads, lists, other atomic.Int64
		delay := time.Duration(rtt) * time.Millisecond
		bucket := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(delay)
			if r.Method == http.MethodHead {
				heads.Add(1)
				w.Header().Set("ETag", `"etag"`)
				w.Header().Set("Last-Modified", "Mon, 09 Nov 2026 00:00:00 GMT")
				return
			}
			if r.URL.Query().Get("list-type") != "2" {
				other.Add(1)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			lists.Add(1)
			start, _ := strconv.Atoi(r.URL.Query().Get("continuation-token"))
			end := min(start+1000, total)
			fmt.Fprintf(w, `<ListBucketResult><Name>images</Name><IsTruncated>%t</IsTruncated><NextContinuationToken>%d</NextContinuationToken>`, end < total, end)
			for i := start; i < end; i++ {
				fmt.Fprintf(w, `<Contents><Key>shoko/%s</Key><LastModified>2026-11-09T00:00:00.000Z</LastModified><ETag>"e"</ETag><Size>1</Size></Contents>`, perfUUID(1, i))
			}
			fmt.Fprint(w, `</ListBucketResult>`)
		}))
		var walls, first []time.Duration
		for range perfInts("RUNS", "3")[0] {
			heads.Store(0)
			lists.Store(0)
			store, err := imagestore.New(imagestore.Config{Endpoint: bucket.URL, Bucket: "images", AccessKeyID: "key", SecretAccessKey: "secret"}, func(context.Context, string) ([]byte, string, error) {
				return nil, "", fmt.Errorf("image was copied again")
			})
			if err != nil {
				t.Fatal(err)
			}
			server, _ := perfServer(t, &perfShoko{groups: perfGroup(1)})
			server.runtime.images = store
			server.runtime.cfg = config.Connection{BaseURL: "http://shoko.example", ImageMode: config.ImageS3}
			started := time.Now()
			for at := 0; at < total; at += 50 {
				request := &pluginv1.ResolveImageURLsRequest{}
				for i := at; i < min(at+50, total); i++ {
					request.Paths = append(request.Paths, "image/"+perfUUID(1, i))
				}
				response, err := server.ResolveImageURLs(context.Background(), request)
				if err != nil || response.GetUrls()[request.Paths[0]] == "" {
					t.Fatal(err)
				}
				if at == 0 {
					first = append(first, time.Since(started))
				}
			}
			walls = append(walls, time.Since(started))
		}
		fmt.Printf("restart images=%d rtt=%dms: heads=%d lists=%d other=%d first batch %s all %s\n", total, rtt, heads.Load(), lists.Load(), other.Load(), perfSpread(first), perfSpread(walls))
		bucket.Close()
	}
}
