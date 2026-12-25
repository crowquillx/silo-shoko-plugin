package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/net/websocket"
)

// library describes a synthetic Shoko library. Every record is derived from
// its ID, so the fake server holds nothing and its answers never vary.
type library struct{ files, series, groups int }

var sizes = map[string]library{
	"small":   {500, 40, 30},
	"typical": {10_000, 800, 600},
	"huge":    {100_000, 8_000, 6_000},
}

const lorem = "A young traveller leaves a quiet coastal town after an unexpected letter arrives, and slowly learns that the people met along the way each remember a different version of the same summer. Source: Fictional Database. "

func text(id, n int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d ", id)
	for b.Len() < n {
		b.WriteString(lorem)
	}
	return b.String()[:n]
}

type obj = map[string]any

func image(id int, kind string, preferred bool) obj {
	return obj{"id": id, "uid": fmt.Sprintf("%08x-0000-4000-8000-%012x", id, id), "type": kind, "source": "TMDB",
		"resourceID": fmt.Sprintf("/%027x.jpg", id*7919), "contentType": "image/jpeg", "available": true,
		"disabled": false, "preferred": preferred, "desired": true, "languageCode": "en", "width": 2000, "height": 3000}
}

func images(base, posters, backdrops, banners, logos int) obj {
	list := func(kind string, offset, n int) []obj {
		out := make([]obj, 0, n)
		for i := 0; i < n; i++ {
			out = append(out, image(base*100+offset+i, kind, i == 0))
		}
		return out
	}
	return obj{"posters": list("Poster", 0, posters), "backdrops": list("Backdrop", 20, backdrops),
		"banners": list("Banner", 40, banners), "logos": list("Logo", 60, logos), "discs": []obj{}}
}

func titles(name string, n int) []obj {
	languages := []string{"x-jat", "en", "ja", "de", "fr", "it", "es", "pt-BR", "ru", "ko", "zh-Hans", "ar"}
	out := make([]obj, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, obj{"name": fmt.Sprintf("%s %s", name, languages[i%len(languages)]), "language": languages[i%len(languages)],
			"type": "Official", "default": i == 0, "preferred": i == 1, "source": "AniDB"})
	}
	return out
}

func (l library) groupOf(series int) int { return (series-1)%l.groups + 1 }
func seriesName(id int) string           { return fmt.Sprintf("The Wandering Chronicle of Harbour %d", id) }

func (l library) seriesJSON(id int) obj {
	date := fmt.Sprintf("%d-04-%02d", 1990+id%35, 1+id%28)
	return obj{
		"ids": obj{"id": id, "parentGroup": l.groupOf(id), "topLevelGroup": l.groupOf(id), "aniDB": 10_000 + id,
			"tvDB": []int{70_000 + id}, "imDB": []string{fmt.Sprintf("tt%07d", id)}, "tmdb": obj{"show": []int{90_000 + id}, "movie": []int{}}},
		"name": seriesName(id), "description": text(id, 700), "created": "2023-01-02T03:04:05Z", "updated": "2026-01-02T03:04:05Z",
		"aniDB": obj{"id": 10_000 + id, "animeId": 10_000 + id, "type": "TV", "airDate": date, "endDate": date, "episodeCount": 12,
			"title": seriesName(id), "titles": titles(seriesName(id), 20), "rating": obj{"value": 712, "maxValue": 1000, "votes": 5000, "source": "AniDB"}},
		"images": images(id, 6, 6, 2, 3),
	}
}

func (l library) groupJSON(id int) obj {
	return obj{"ids": obj{"id": id, "mainSeries": id, "mainAnime": 10_000 + id, "topLevelGroup": id}, "name": seriesName(id), "sortName": seriesName(id),
		"description": text(id, 700), "created": "2023-01-02T03:04:05Z", "updated": "2026-01-02T03:04:05Z", "images": images(id, 1, 1, 0, 1)}
}

// A series has as many episodes as files, plus two credits without a file.
func (l library) perSeries() int              { return (l.files + l.series - 1) / l.series }
func (l library) episodeID(series, i int) int { return (series-1)*(l.perSeries()+2) + i + 1 }
func (l library) file(id int) (series, ep int) {
	return (id-1)/l.perSeries() + 1, (id - 1) % l.perSeries()
}

func (l library) episodeJSON(series, i int) obj {
	id, kind, number := l.episodeID(series, i), "Episode", i+1
	if i >= l.perSeries() {
		kind, number = "Credits", i-l.perSeries()+1
	}
	name := fmt.Sprintf("The Day the Lighthouse Answered %d", number)
	return obj{
		"ids": obj{"id": id, "parentSeries": series, "parentGroup": l.groupOf(series), "topLevelGroup": l.groupOf(series), "aniDB": 300_000 + id,
			"tvDB": []int{800_000 + id}, "imDB": []string{}, "tmdb": obj{"episode": []int{5_000_000 + id}, "movie": []int{}, "show": []int{90_000 + series}}},
		"name": name, "description": text(id, 300), "created": "2023-01-02T03:04:05Z", "updated": "2026-01-02T03:04:05Z",
		"aniDB": obj{"id": 300_000 + id, "animeId": 10_000 + series, "type": kind, "episodeNumber": number, "airDate": "2020-04-05",
			"title": name, "titles": titles(name, 4), "rating": obj{"value": 7.1, "maxValue": 10, "votes": 12, "source": "AniDB"}},
		"images": obj{"posters": []obj{}, "backdrops": []obj{image(50_000_000+id, "Backdrop", true)}, "banners": []obj{}, "logos": []obj{}, "discs": []obj{}},
	}
}

func (l library) relativePath(id int) string {
	series, ep := l.file(id)
	return fmt.Sprintf("%s/[HarbourSubs] %s - %02d (BD 1920x1080 HEVC FLAC) [%08X].mkv", seriesName(series), seriesName(series), ep+1, id*2654435761%(1<<32))
}

func (l library) fileJSON(id int) obj {
	series, ep := l.file(id)
	path := l.relativePath(id)
	episode := l.episodeID(series, ep)
	return obj{"id": id, "size": 1_400_000_000 + id*7919, "isVariation": false, "isIgnored": false,
		"locations": []obj{{"id": id, "fileId": id, "managedFolderId": 1, "relativePath": "/" + path, "absolutePath": "/mnt/anime/" + path, "isAccessible": true, "primaryId": id, "isPreferredGroup": true}},
		"seriesIds": []obj{{"seriesId": obj{"id": series, "aniDB": 10_000 + series, "tmdb": obj{"show": []int{90_000 + series}, "movie": []int{}}},
			"episodeIds": []obj{{"id": episode, "aniDB": 300_000 + episode, "tmdb": obj{"episode": []int{5_000_000 + episode}, "movie": []int{}}, "releaseGroup": 99,
				"ed2k": fmt.Sprintf("%032X", id*104729), "fileSize": 1_400_000_000 + id*7919, "percentage": obj{"start": 0, "end": 100, "size": 100}, "source": "AniDB"}}}},
		"created": "2023-01-02T03:04:05Z", "updated": "2026-01-02T03:04:05Z"}
}

// makeSource creates an empty media file for every file of the library.
func (l library) makeSource(root string) error {
	last := ""
	for id := 1; id <= l.files; id++ {
		path := filepath.Join(root, l.relativePath(id))
		if dir := filepath.Dir(path); dir != last {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return err
			}
			last = dir
		}
		file, err := os.OpenFile(path, os.O_CREATE, 0o644)
		if err != nil {
			return err
		}
		file.Close()
	}
	return nil
}

type fakeShoko struct {
	library
	latency time.Duration
	total   atomic.Int64
	conns   atomic.Int64
	hubs    atomic.Int64
	mu      sync.Mutex
	routes  map[string]int
	streams map[*websocket.Conn]bool
}

var digits = regexp.MustCompile(`/\d+`)

func (f *fakeShoko) counts() obj {
	f.mu.Lock()
	defer f.mu.Unlock()
	routes := obj{}
	for k, v := range f.routes {
		routes[k] = v
	}
	return obj{"requests": f.total.Load(), "connections": f.conns.Load(), "hub_connections": f.hubs.Load(), "routes": routes}
}

func (f *fakeShoko) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.total.Store(0)
	f.conns.Store(0)
	f.hubs.Store(0)
	f.routes = map[string]int{}
}

func (f *fakeShoko) hub(ws *websocket.Conn) {
	var hello string
	if websocket.Message.Receive(ws, &hello) != nil || websocket.Message.Send(ws, "{}\x1e") != nil {
		return
	}
	f.hubs.Add(1)
	f.mu.Lock()
	f.streams[ws] = true
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		delete(f.streams, ws)
		f.mu.Unlock()
	}()
	go func() {
		for range time.Tick(10 * time.Second) {
			if websocket.Message.Send(ws, "{\"type\":6}\x1e") != nil {
				return
			}
		}
	}()
	for {
		var message string
		if websocket.Message.Receive(ws, &message) != nil {
			return
		}
	}
}

func (f *fakeShoko) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/_counts":
		_ = json.NewEncoder(w).Encode(f.counts())
		return
	case "/_reset":
		f.reset()
		return
	case "/_event":
		f.mu.Lock()
		for ws := range f.streams {
			_ = websocket.Message.Send(ws, fmt.Sprintf("{\"type\":1,\"target\":%q,\"arguments\":[%s]}\x1e", r.URL.Query().Get("target"), r.URL.Query().Get("argument")))
		}
		f.mu.Unlock()
		return
	case "/_drop":
		f.mu.Lock()
		for ws := range f.streams {
			_ = ws.Close()
		}
		f.mu.Unlock()
		return
	}
	f.total.Add(1)
	f.mu.Lock()
	f.routes[digits.ReplaceAllString(r.URL.Path, "/{id}")]++
	f.mu.Unlock()
	if f.latency > 0 {
		time.Sleep(f.latency)
	}
	path := strings.TrimPrefix(r.URL.Path, "/api/v3")
	send := func(value any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	}
	if path == "/signalr/aggregate/negotiate" {
		send(obj{"connectionId": "x", "availableTransports": []obj{{"transport": "WebSockets"}}})
		return
	}
	if path == "/signalr/aggregate" {
		websocket.Server{Handler: f.hub}.ServeHTTP(w, r)
		return
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	id := 0
	if len(parts) > 1 {
		id, _ = strconv.Atoi(parts[1])
	}
	sub := ""
	if len(parts) > 2 {
		sub = parts[2]
	}
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	size, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
	paged := func(total int, item func(int) obj) {
		list := []obj{}
		for i := (page-1)*size + 1; i <= min(page*size, total); i++ {
			list = append(list, item(i))
		}
		send(obj{"total": total, "list": list})
	}
	switch {
	case parts[0] == "Group" && len(parts) == 1:
		paged(f.groups, func(id int) obj {
			group := f.groupJSON(id)
			group["size"] = (f.series-id)/f.groups + 1
			return group
		})
	case parts[0] == "Series" && len(parts) == 1:
		paged(f.series, f.seriesJSON)
	case parts[0] == "ManagedFolder" && sub == "File":
		paged(f.files, f.fileJSON)
	case parts[0] == "ManagedFolder" && len(parts) == 1:
		send([]obj{{"id": 1, "name": "Anime", "path": "/mnt/anime"}})
	case parts[0] == "Series" && sub == "":
		send(f.seriesJSON(id))
	case parts[0] == "Series" && sub == "Episode":
		list := []obj{}
		for i := 0; i < f.perSeries()+2; i++ {
			list = append(list, f.episodeJSON(id, i))
		}
		send(obj{"total": len(list), "list": list})
	case parts[0] == "Series":
		send([]obj{})
	case parts[0] == "Group" && sub == "":
		send(f.groupJSON(id))
	case parts[0] == "Group" && sub == "Series":
		list := []obj{}
		for series := id; series <= f.series; series += f.groups {
			list = append(list, f.seriesJSON(series))
		}
		send(list)
	case parts[0] == "Episode":
		per := f.perSeries() + 2
		send(f.episodeJSON((id-1)/per+1, (id-1)%per))
	case parts[0] == "File":
		send(f.fileJSON(id))
	default:
		http.NotFound(w, r)
	}
}
