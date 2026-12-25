package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A fake Shoko and Silo in a process of their own, so the plugin's CPU and
// allocations are measured without the server's. Started by huntServer.
//
// Library: every file is one regular episode; each series also has 3 credits
// or specials without files. Records carry 14 series titles, 5 episode titles,
// a 700-byte series and 250-byte episode description and one image per kind,
// as Shoko sends by default.
type huntLibrary struct {
	files, series, groups int
	extra                 atomic.Int64
	rename                atomic.Int64
	// ties is the percentage of the groups with more than one series whose
	// series share an air date, unlisted the number of anime without a series,
	// and v6 whether the list of series carries AniDB data.
	ties, unlisted int
	v6             bool
}

const huntTitles = `{"name":"Mahou Shoujo no Nagai Bouken %d","language":"x-jat","type":"Main","default":true,"preferred":true},{"name":"The Long Journey of the Magical Girl %d","language":"en","type":"Official","default":false,"preferred":false}`

func (l *huntLibrary) seriesOf(file int) int { return (file-1)%l.series + 1 }
func (l *huntLibrary) numberOf(file int) int { return (file-1)/l.series + 1 }
func (l *huntLibrary) groupOf(series int) int {
	if series <= l.groups {
		return series
	}
	return (series-l.groups-1)%(max(l.groups/4, 1)) + 1
}
func (l *huntLibrary) year(series int) int {
	if series <= l.groups {
		return 1990
	}
	if (l.groupOf(series)-1)%100 < l.ties {
		return 1990
	}
	return 1991 + (series-l.groups-1)/max(l.groups/4, 1)
}
func (l *huntLibrary) total() int { return l.files + int(l.extra.Load()) }

func image(kind string, id int) string {
	return fmt.Sprintf(`{"id":%d,"uid":"5f0c1d2e-0000-4000-8000-%012d","type":%q,"source":"AniDB","resourceID":"%d.jpg","contentType":"image/jpeg","available":true,"disabled":false,"preferred":true,"desired":true,"languageCode":null,"width":1000,"height":1426}`, id, id, kind, id)
}

func (l *huntLibrary) fileJSON(b *bytes.Buffer, id int) {
	s, n := l.seriesOf(id), l.numberOf(id)
	path := fmt.Sprintf("Mahou Shoujo no Nagai Bouken %d (2015)/[SubsPlease] Mahou Shoujo no Nagai Bouken %d - %02d (1080p) [%08X].mkv", s, s, n, id*2654435761&0xffffffff)
	fmt.Fprintf(b, `{"id":%d,"size":%d,"isVariation":false,"isIgnored":false,"hashes":[{"type":"ED2K","value":"%032x"},{"type":"CRC32","value":"%08x"}],"locations":[{"id":%d,"fileId":%d,"managedFolderId":1,"relativePath":%q,"absolutePath":%q,"isAccessible":true,"primaryId":%d,"isPreferredGroup":true}],"seriesIds":[{"seriesId":{"id":%d,"aniDB":%d,"tmdb":{"episode":[],"movie":[],"show":[%d]}},"episodeIds":[{"id":%d,"aniDB":%d,"tmdb":{"episode":[%d],"movie":[],"show":[]},"releaseGroup":15440,"ed2k":"%032x","fileSize":%d,"percentage":{"start":0,"end":100,"size":100,"group":1},"source":"AniDB"}]}],"created":"2024-03-01T12:00:00Z","updated":"2024-03-01T12:05:00Z"}`,
		id, 1400000000+id, id, id, id, id, path, "/mnt/media/anime/"+path, id, s, 10000+s, 70000+s, id, 200000+id, 900000+id, id, 1400000000+id)
}

func (l *huntLibrary) seriesJSON(b *bytes.Buffer, s int, anidb bool) {
	g := l.groupOf(s)
	fmt.Fprintf(b, `{"ids":{"id":%d,"parentSeries":0,"parentGroup":%d,"topLevelGroup":%d,"aniDB":%d,"tvDB":[%d],"imDB":["tt%07d"],"tmdb":{"episode":[],"movie":[],"show":[%d]}},"name":"Mahou Shoujo no Nagai Bouken %d","description":%q,"created":"2024-03-01T12:00:00Z","updated":"2024-03-01T12:05:00Z","images":{"posters":[%s],"backdrops":[%s],"banners":[],"logos":[%s]}`,
		s, g, g, 10000+s, 30000+s, s, 70000+s, s, strings.Repeat("A quiet town, an old promise and a long road north. ", 14), image("Poster", s), image("Backdrop", s), image("Logo", s))
	if anidb {
		b.WriteString(`,"aniDB":`)
		l.animeJSON(b, s)
	}
	b.WriteString("}")
}

func (l *huntLibrary) animeJSON(b *bytes.Buffer, s int) {
	{
		fmt.Fprintf(b, `{"id":%d,"type":"TV","airDate":"%d-04-05","endDate":"2016-06-28","episodeCount":12,"title":"Mahou Shoujo no Nagai Bouken %d","titles":[%s`, 10000+s, l.year(s), s, fmt.Sprintf(huntTitles, s, s))
		for i := 0; i < 12; i++ {
			fmt.Fprintf(b, `,{"name":"Localised title of the long journey %d-%d","language":"l%d","type":"Synonym","default":false,"preferred":false}`, s, i, i)
		}
		b.WriteString(`],"rating":{"value":712,"maxValue":1000,"votes":2214,"source":"AniDB"},"restricted":false}`)
	}
}

func (l *huntLibrary) episodeJSON(b *bytes.Buffer, id, series int, kind string, number int) {
	fmt.Fprintf(b, `{"ids":{"id":%d,"parentSeries":%d,"aniDB":%d,"tvDB":[],"imDB":[],"tmdb":{"episode":[%d],"movie":[],"show":[]}},"name":"The Road to the Northern Lighthouse, Part %d","description":%q,"created":"2024-03-01T12:00:00Z","updated":"2024-03-01T12:05:00Z","hasCustomName":false,"images":{"posters":[],"backdrops":[%s],"banners":[],"logos":[]},"aniDB":{"id":%d,"animeId":%d,"type":%q,"episodeNumber":%d,"airDate":"2015-04-05","title":"The Road to the Northern Lighthouse","titles":[`,
		id, series, 200000+id, 900000+id, number, strings.Repeat("The travellers reach the coast at last. ", 6), image("Backdrop", id), 200000+id, 10000+series, kind, number)
	for i := 0; i < 5; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(b, `{"name":"The Road to the Northern Lighthouse %d","language":"l%d","type":"None","default":%t,"preferred":false}`, number, i, i == 0)
	}
	b.WriteString(`],"rating":{"value":7.1,"maxValue":10,"votes":120,"source":"AniDB"}}}`)
}

func (l *huntLibrary) groupJSON(b *bytes.Buffer, g int) {
	name := fmt.Sprintf("Mahou Shoujo no Nagai Bouken %d", g)
	if n := l.rename.Load(); int64(g) == n || n < 0 {
		name += fmt.Sprintf(" Renamed %d", n)
	}
	fmt.Fprintf(b, `{"ids":{"id":%d,"preferredSeries":null,"mainSeries":%d,"mainAnime":%d,"parentGroup":null,"topLevelGroup":%d},"size":%d,"name":%q,"sortName":%q,"description":%q,"images":{"posters":[%s],"backdrops":[%s]},"created":"2024-03-01T12:00:00Z","updated":"2024-03-01T12:05:00Z"}`,
		g, g, 10000+g, g, len(l.members(g)), name, name, strings.Repeat("A quiet town, an old promise and a long road north. ", 14), image("Poster", g), image("Backdrop", g))
}

func (l *huntLibrary) members(g int) []int {
	ids := []int{g}
	if quarter := max(l.groups/4, 1); g <= quarter {
		for s := l.groups + g; s <= l.series; s += quarter {
			ids = append(ids, s)
		}
	}
	return ids
}

type huntConn struct {
	net.Conn
	once  sync.Once
	delay time.Duration
}

func (c *huntConn) Read(p []byte) (int, error) {
	c.once.Do(func() { time.Sleep(c.delay) })
	return c.Conn.Read(p)
}

type huntListener struct {
	net.Listener
	conns *atomic.Int64
	rtt   *atomic.Int64
	tls   bool
}

func (l *huntListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.conns.Add(1)
	// The TCP handshake costs one round trip, and TLS 1.3 one more.
	delay := time.Duration(l.rtt.Load())
	if l.tls {
		delay *= 2
	}
	return &huntConn{Conn: conn, delay: delay}, nil
}

func TestHuntServer(t *testing.T) {
	ready := os.Getenv("HUNT_SERVER")
	if ready == "" {
		t.Skip("helper process")
	}
	atoi := func(key string) int { n, _ := strconv.Atoi(os.Getenv(key)); return n }
	l := &huntLibrary{files: atoi("HUNT_FILES"), series: atoi("HUNT_SERIES"), groups: atoi("HUNT_GROUPS"), ties: atoi("HUNT_TIES"), unlisted: atoi("HUNT_UNLISTED_ANIME"), v6: os.Getenv("HUNT_V6") != ""}
	var requests, conns, rtt, sent, drop atomic.Int64
	var mu sync.Mutex
	kinds := map[string]int{}
	list := func(r *http.Request, total int, item func(*bytes.Buffer, int)) string {
		size, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		if size <= 0 {
			size = total
		}
		var b bytes.Buffer
		fmt.Fprintf(&b, `{"total":%d,"list":[`, total)
		for i := (page-1)*size + 1; i <= min(page*size, total); i++ {
			if i > (page-1)*size+1 {
				b.WriteByte(',')
			}
			item(&b, i)
		}
		b.WriteString("]}")
		return b.String()
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if r.URL.Path == "/ctl" {
			for key, target := range map[string]*atomic.Int64{"rtt": &rtt, "extra": &l.extra, "rename": &l.rename, "drop": &drop} {
				if value := query.Get(key); value != "" {
					n, _ := strconv.ParseInt(value, 10, 64)
					target.Store(n)
				}
			}
			mu.Lock()
			json.NewEncoder(w).Encode(map[string]any{"requests": requests.Load(), "conns": conns.Load(), "bytes": sent.Load(), "kinds": kinds})
			if query.Has("reset") {
				requests.Store(0)
				conns.Store(0)
				sent.Store(0)
				kinds = map[string]int{}
			}
			mu.Unlock()
			return
		}
		time.Sleep(time.Duration(rtt.Load()))
		requests.Add(1)
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/api/v3/"), "/")
		id := 0
		if len(parts) > 1 && parts[1] != "AniDB" {
			id, _ = strconv.Atoi(parts[1])
			parts[1] = "N"
		}
		mu.Lock()
		kinds[strings.Join(parts, "/")]++
		mu.Unlock()
		var b bytes.Buffer
		switch strings.Join(parts, "/") {
		case "ManagedFolder":
			b.WriteString(`[{"id":1,"name":"Anime","path":"/mnt/media/anime"}]`)
		case "ManagedFolder/N/File":
			b.WriteString(list(r, l.total(), l.fileJSON))
		case "File/N":
			if id > l.total() {
				http.Error(w, "No File entry for the given fileID", 404)
				return
			}
			l.fileJSON(&b, id)
		case "Series":
			b.WriteString(list(r, l.series, func(b *bytes.Buffer, s int) { l.seriesJSON(b, s, l.v6) }))
		case "Series/AniDB":
			b.WriteString(list(r, l.series+l.unlisted, l.animeJSON))
		case "Series/N":
			l.seriesJSON(&b, id, true)
		case "Series/N/Episode":
			total := 0
			b.WriteString(`{"list":[`)
			for f := id; f <= l.total(); f += l.series {
				l.episodeJSON(&b, f, id, "Normal", l.numberOf(f))
				b.WriteByte(',')
				total++
			}
			for i := 0; i < 3; i++ {
				l.episodeJSON(&b, 10000000+id*10+i, id, "Credits", i+1)
				if i < 2 {
					b.WriteByte(',')
				}
				total++
			}
			fmt.Fprintf(&b, `],"total":%d}`, total)
		case "Episode/N":
			l.episodeJSON(&b, id, l.seriesOf(id), "Normal", l.numberOf(id))
		case "Group":
			b.WriteString(list(r, l.groups, l.groupJSON))
		case "Group/N":
			l.groupJSON(&b, id)
		case "Group/N/Series":
			b.WriteByte('[')
			for i, s := range l.members(id) {
				if i > 0 {
					b.WriteByte(',')
				}
				l.seriesJSON(&b, s, true)
			}
			b.WriteByte(']')
		default:
			http.NotFound(w, r)
			return
		}
		sent.Add(int64(b.Len()))
		w.Header().Set("Content-Type", "application/json")
		if (os.Getenv("HUNT_DROP_GROUP") != "" && len(parts) == 3 && parts[0] == "Group" || b.Len() > 20000 && len(parts) <= 1+strings.Count(strings.Join(parts, "/"), "AniDB")) && drop.CompareAndSwap(1, 0) {
			w.Header().Set("Content-Length", strconv.Itoa(b.Len()))
			w.Write(b.Bytes()[:b.Len()/2])
			w.(http.Flusher).Flush()
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				conn.Close()
			}
			return
		}
		w.Write(b.Bytes())
	})
	server := httptest.NewUnstartedServer(handler)
	secure := os.Getenv("HUNT_TLS") != ""
	server.Listener = &huntListener{Listener: server.Listener, conns: &conns, rtt: &rtt, tls: secure}
	if secure {
		server.StartTLS()
	} else {
		server.Start()
	}
	if err := os.WriteFile(ready, []byte(server.URL), 0o600); err != nil {
		t.Fatal(err)
	}
	// The parent closes stdin when it ends.
	buffer := make([]byte, 1)
	os.Stdin.Read(buffer)
}

type huntStats struct {
	Requests, Conns, Bytes int64
	Kinds                  map[string]int
}

type huntServer struct {
	url  string
	http *http.Client
}

func startHuntServer(t *testing.T, files, series, groups int, secure bool) *huntServer {
	t.Helper()
	ready := t.TempDir() + "/url"
	command := exec.Command(os.Args[0], "-test.run=^TestHuntServer$", "-test.timeout=0")
	command.Env = append(os.Environ(), "HUNT_SERVER="+ready, fmt.Sprintf("HUNT_FILES=%d", files), fmt.Sprintf("HUNT_SERIES=%d", series), fmt.Sprintf("HUNT_GROUPS=%d", groups), "GOMAXPROCS=8")
	if secure {
		command.Env = append(command.Env, "HUNT_TLS=1")
	}
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stdin.Close(); command.Wait() })
	for i := 0; i < 500; i++ {
		if data, err := os.ReadFile(ready); err == nil && len(data) > 0 {
			return &huntServer{url: string(data), http: huntControlClient()}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("fake server did not start")
	return nil
}

func (s *huntServer) control(t *testing.T, query string) huntStats {
	t.Helper()
	response, err := s.http.Get(s.url + "/ctl?" + query)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var stats huntStats
	if err := json.NewDecoder(response.Body).Decode(&stats); err != nil {
		t.Fatal(err)
	}
	return stats
}
