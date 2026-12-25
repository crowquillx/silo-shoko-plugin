package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// fakeShoko serves a small library that tests change between calls.
type fakeShoko struct {
	mu sync.Mutex
	// files maps a file ID to its relative path and episode.
	files map[int]fakeFile
	// seriesGroup maps a series ID to its group.
	seriesGroup map[int]int
	// episodes maps an episode ID to its series and number.
	episodes map[int][2]int
	requests map[string]int
	// memberOrder lists series in the order groups list them; series not in
	// it follow by ID.
	memberOrder []int
	// groupNames overrides a group's name, which is Group <id> by default.
	groupNames map[int]string
	// beforeFile runs, once, before the first single-file lookup is
	// answered.
	beforeFile func()
	// unlisted files are left out of the folder's file list, as a list read
	// during an import can do.
	unlisted map[int]bool
	// pageCap, if set, is the most files a page of the list holds, whatever
	// size was asked for.
	pageCap int
	// hiddenSeries are series the API key's user may not see, as Shoko hides
	// series with a restricted tag: lookups of them and their files answer
	// 403, and lists leave them out.
	hiddenSeries map[int]bool
	// apiOff answers every request as daily Shoko does while its APIv3 is
	// turned off: 404 with an empty body, as the routes are not served.
	apiOff bool
	// padding, if set, is sent in fields the state does not store.
	padding string
	// unlistedEpisodes are left out of their series' episode list, as hidden
	// episodes are.
	unlistedEpisodes map[int]bool
	// episodeTMDB maps an episode ID to its TMDB episode.
	episodeTMDB map[int]int
	// updated is when Shoko last updated its files, unless empty.
	updated string
	// onRequest, if set, runs for each request with the library locked.
	onRequest func()
	// lists is the Shoko generation, 5 or 6, whose lists of groups and series
	// are served. With 0 the server does not have them.
	lists int
	// listCap is the most items a page of those lists holds.
	listCap int
	// onList runs before a page of those lists is answered, and answers the
	// request itself if it returns true.
	onList func(w http.ResponseWriter, path string, page int) bool
	// skippedSeries is left out of the list of series, though not of its
	// group's size, as when it moves between the pages while they are read.
	skippedSeries int
	// anidbIDs gives each series an AniDB ID, 10000 above its own.
	anidbIDs bool
	// airDates overrides a series' air date, 2020-01-01 by default. An empty
	// one is unknown.
	airDates map[int]string
	// seriesNames overrides a series' name, which is Series <id> by default.
	seriesNames map[int]string
	// refuse, if set, answers a request itself when it returns a status, as a
	// proxy in front of Shoko does.
	refuse func(path string) (status int, body string)
	// noAnime are series that Shoko has no AniDB data for.
	noAnime map[int]bool
	// parentGroups maps a group to the one it is in.
	parentGroups map[int]int
	// skipped are the paths of items that the lists leave out though Shoko has
	// them, as when they move between the pages while they are read.
	skipped map[string]bool
}

type fakeFile struct {
	path    string
	series  int
	episode int
	// more are further links, to a series and episode each. Without a series
	// Shoko knows only the episode, and with a negative episode only the
	// episode's AniDB ID.
	more [][2]int
}

func (f *fakeShoko) handler(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/api/v3/File/") {
		f.mu.Lock()
		hook := f.beforeFile
		f.beforeFile = nil
		f.mu.Unlock()
		if hook != nil {
			hook()
		}
	}
	if path := strings.TrimPrefix(r.URL.Path, "/api/v3"); path == "/Group" || path == "/Series" || path == "/Series/AniDB" || path == "/Episode" {
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		f.mu.Lock()
		hook := f.onList
		f.mu.Unlock()
		if hook != nil && hook(w, path, page) {
			return
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.apiOff {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	path := strings.TrimPrefix(r.URL.Path, "/api/v3")
	f.requests[path]++
	if f.onRequest != nil {
		f.onRequest()
	}
	if f.refuse != nil {
		if status, body := f.refuse(path); status != 0 {
			w.WriteHeader(status)
			fmt.Fprint(w, body)
			return
		}
	}
	parts := strings.Split(strings.Trim(path, "/"), "/")
	gone := func() { http.Error(w, "No "+parts[0]+" entry for the given ID", http.StatusNotFound) }
	id := 0
	if len(parts) > 1 {
		id, _ = strconv.Atoi(parts[1])
	}
	write := func(value any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	}
	writePage := func(list []any, limit int) {
		query := r.URL.Query()
		size, _ := strconv.Atoi(query.Get("pageSize"))
		page, _ := strconv.Atoi(query.Get("page"))
		if size > limit {
			http.Error(w, fmt.Sprintf("The field pageSize must be between 0 and %d.", limit), http.StatusBadRequest)
			return
		}
		if f.listCap > 0 {
			size = min(size, f.listCap)
		}
		start := min((page-1)*size, len(list))
		write(map[string]any{"total": len(list), "list": list[start:min(start+size, len(list))]})
	}
	forbidden := func() { http.Error(w, "Accessing it is not allowed for the current user", http.StatusForbidden) }
	switch {
	case path == "/ManagedFolder":
		write([]map[string]any{{"id": 1, "name": "a", "path": "/x"}})
	case path == "/ManagedFolder/1/File":
		list := make([]any, 0)
		for _, fileID := range sortedKeys(f.files) {
			if !f.unlisted[fileID] && !f.hiddenSeries[f.files[fileID].series] {
				list = append(list, f.fileJSON(fileID))
			}
		}
		total := len(list)
		if f.pageCap > 0 {
			page, _ := strconv.Atoi(r.URL.Query().Get("page"))
			start := min(max(page-1, 0)*f.pageCap, total)
			list = list[start:min(start+f.pageCap, total)]
		}
		write(map[string]any{"total": total, "list": list})
	case parts[0] == "File" && len(parts) == 2:
		if _, ok := f.files[id]; !ok {
			gone()
			return
		}
		if f.hiddenSeries[f.files[id].series] {
			forbidden()
			return
		}
		write(f.fileJSON(id))
	case path == "/Group" && f.lists > 0:
		query := r.URL.Query()
		list := make([]any, 0)
		seen := make(map[int]bool)
		for _, seriesID := range sortedKeys(f.seriesGroup) {
			group := f.seriesGroup[seriesID]
			if !seen[group] && !f.hiddenSeries[seriesID] && query.Get("includeEmpty") == "true" && query.Get("topLevelOnly") == "false" {
				seen[group] = true
				if !f.skipped[fmt.Sprint("/Group/", group)] {
					list = append(list, f.groupJSON(group))
				}
			}
		}
		writePage(list, 100)
	case path == "/Series" && f.lists > 0:
		list := make([]any, 0)
		for _, seriesID := range sortedKeys(f.seriesGroup) {
			if f.hiddenSeries[seriesID] || seriesID == f.skippedSeries || f.skipped[fmt.Sprint("/Series/", seriesID)] {
				continue
			}
			series := f.seriesJSON(seriesID, f.seriesGroup[seriesID])
			if f.lists < 6 || r.URL.Query().Get("includeDataFrom") != "AniDB" {
				delete(series, "aniDB")
			}
			list = append(list, series)
		}
		writePage(list, 100)
	case path == "/Series/AniDB" && f.lists > 0:
		// Anime without a series are listed too. Shoko 6 leaves restricted
		// ones out, so it is not the place to find a series' data there.
		if f.lists >= 6 {
			writePage(nil, 250)
			return
		}
		list := []any{map[string]any{"id": 99999, "type": "TV"}}
		for _, seriesID := range sortedKeys(f.seriesGroup) {
			if !f.hiddenSeries[seriesID] && !f.noAnime[seriesID] && !f.skipped[fmt.Sprint("/Series/AniDB/", seriesID)] {
				list = append(list, f.seriesJSON(seriesID, 0)["aniDB"])
			}
		}
		writePage(list, 100)
	case path == "/Episode" && f.lists > 0:
		list := make([]any, 0)
		for _, id := range sortedKeys(f.episodes) {
			if !f.unlistedEpisodes[id] && !f.hiddenSeries[f.episodes[id][0]] && !f.skipped[fmt.Sprint("/Episode/", id)] {
				list = append(list, f.episodeJSON(id))
			}
		}
		writePage(list, 1000)
	case parts[0] == "Series" && len(parts) == 2:
		group, ok := f.seriesGroup[id]
		if !ok {
			gone()
			return
		}
		if f.hiddenSeries[id] {
			forbidden()
			return
		}
		write(f.seriesJSON(id, group))
	case parts[0] == "Series" && len(parts) == 3 && parts[2] == "Episode":
		list := make([]any, 0)
		for _, episodeID := range sortedKeys(f.episodes) {
			if f.episodes[episodeID][0] == id && !f.unlistedEpisodes[episodeID] {
				list = append(list, f.episodeJSON(episodeID))
			}
		}
		write(map[string]any{"total": len(list), "list": list})
	case parts[0] == "Episode" && len(parts) == 2:
		if _, ok := f.episodes[id]; !ok {
			gone()
			return
		}
		if f.hiddenSeries[f.episodes[id][0]] {
			forbidden()
			return
		}
		write(f.episodeJSON(id))
	case parts[0] == "Group" && len(parts) >= 2:
		members := make([]any, 0)
		order := append([]int(nil), f.memberOrder...)
		for _, seriesID := range sortedKeys(f.seriesGroup) {
			if !containsID(order, seriesID) {
				order = append(order, seriesID)
			}
		}
		sort.SliceStable(order, func(i, j int) bool { return f.airDate(order[i]) < f.airDate(order[j]) })
		for _, seriesID := range order {
			if group, ok := f.seriesGroup[seriesID]; ok && group == id && !f.hiddenSeries[seriesID] {
				members = append(members, f.seriesJSON(seriesID, id))
			}
		}
		if len(members) == 0 {
			gone()
			return
		}
		if len(parts) == 3 && parts[2] == "Series" {
			write(members)
			return
		}
		write(f.groupJSON(id))
	default:
		http.NotFound(w, r)
	}
}

// padded sets the named fields of value to the padding, if there is any.
func (f *fakeShoko) padded(value map[string]any, fields ...string) map[string]any {
	if f.padding != "" {
		for _, field := range fields {
			value[field] = f.padding
		}
	}
	return value
}

// tmdb is an episode's TMDB links.
func (f *fakeShoko) tmdb(episode int) map[string]any {
	if id := f.episodeTMDB[episode]; id != 0 {
		return map[string]any{"episode": []int{id}}
	}
	return map[string]any{"episode": []int{}}
}

func (f *fakeShoko) fileJSON(id int) any {
	file := f.files[id]
	links := []any{map[string]any{
		"seriesId":   map[string]any{"id": file.series},
		"episodeIds": []any{f.padded(map[string]any{"id": file.episode, "aniDB": anidbEpisode(file.episode), "tmdb": f.tmdb(file.episode)}, "ed2k", "source")},
	}}
	for _, more := range file.more {
		series, episode := map[string]any{"id": more[0]}, map[string]any{"id": more[1], "aniDB": anidbEpisode(more[1])}
		if more[0] == 0 {
			series["id"] = nil
		}
		if more[1] < 0 {
			episode["id"], episode["aniDB"] = nil, anidbEpisode(-more[1])
		}
		links = append(links, map[string]any{"seriesId": series, "episodeIds": []any{episode}})
	}
	updated := f.updated
	if updated == "" {
		updated = "2026-01-01T00:00:00Z"
	}
	return map[string]any{
		"updated":   updated,
		"id":        id,
		"locations": []any{f.padded(map[string]any{"managedFolderId": 1, "relativePath": file.path, "isAccessible": true}, "absolutePath")},
		"seriesIds": links,
	}
}

func anidbEpisode(id int) int { return 500000 + id }

func (f *fakeShoko) groupJSON(id int) any {
	name := f.groupNames[id]
	if name == "" {
		name = fmt.Sprintf("Group %d", id)
	}
	size := 0
	for seriesID, group := range f.seriesGroup {
		if group == id && !f.hiddenSeries[seriesID] {
			size++
		}
	}
	ids := map[string]any{"ID": id}
	if parent := f.parentGroups[id]; parent != 0 {
		ids["ParentGroup"], ids["TopLevelGroup"] = parent, parent
	}
	return f.padded(map[string]any{"IDs": ids, "Name": name, "Size": size}, "description", "sortName")
}

func (f *fakeShoko) seriesJSON(id, group int) map[string]any {
	name := f.seriesNames[id]
	if name == "" {
		name = fmt.Sprintf("Series %d", id)
	}
	anidbID := 0
	if f.anidbIDs {
		anidbID = 10000 + id
	}
	anime := f.padded(map[string]any{
		"id": anidbID, "type": "TV", "airDate": f.airDate(id),
		"titles": []any{map[string]any{"type": "Synonym", "name": f.padding}},
	}, "endDate")
	if f.airDate(id) == unknownDate {
		anime["airDate"] = nil
	}
	series := map[string]any{
		"ids":   map[string]any{"id": id, "parentGroup": group, "aniDB": anidbID},
		"name":  name,
		"aniDB": anime,
	}
	if f.noAnime[id] {
		series["aniDB"] = nil
	}
	return series
}

// unknownDate sorts a series without an air date last, as Shoko does.
const unknownDate = "9999"

func (f *fakeShoko) airDate(id int) string {
	date, ok := f.airDates[id]
	switch {
	case !ok:
		return "2020-01-01"
	case date == "":
		return unknownDate
	}
	return date
}

func (f *fakeShoko) episodeJSON(id int) any {
	episode := f.episodes[id]
	return f.padded(map[string]any{
		"ids":   map[string]any{"id": id, "parentSeries": episode[0], "aniDB": anidbEpisode(id), "tmdb": f.tmdb(id)},
		"name":  fmt.Sprintf("Episode %d", id),
		"aniDB": f.padded(map[string]any{"type": "Normal", "episodeNumber": episode[1]}, "title"),
	}, "description")
}

func (f *fakeShoko) update(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn()
}

func (f *fakeShoko) count(path string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests[path]
}

func vfsLinks(t *testing.T, root string) []string {
	t.Helper()
	links := make([]string, 0)
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			relative, _ := filepath.Rel(root, path)
			links = append(links, relative)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(links)
	return links
}

func TestApplyUpdatesOnlyWhatShokoReportedChanged(t *testing.T) {
	sourceRoot := filepath.Join(t.TempDir(), "source")
	outputRoot := filepath.Join(t.TempDir(), "vfs")
	for _, name := range []string{"a.mkv", "b.mkv"} {
		if err := os.MkdirAll(sourceRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sourceRoot, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fake := &fakeShoko{
		files:       map[int]fakeFile{9: {path: "a.mkv", series: 7, episode: 42}},
		seriesGroup: map[int]int{7: 3},
		episodes:    map[int][2]int{42: {7, 1}},
		requests:    make(map[string]int),
	}
	server := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer server.Close()
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: outputRoot, AllowedSourceRoots: []string{sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if _, err := engine.Apply(ctx, Changes{Files: []int{9}}); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("Apply before any crawl = %v, want ErrNoSnapshot", err)
	}
	if outcome, err := engine.Step(ctx, 0); err != nil || !outcome.Complete {
		t.Fatalf("full crawl = %#v, %v", outcome, err)
	}
	if info, err := engine.Snapshot(ctx); err != nil || !info.Exists {
		t.Fatalf("snapshot after crawl = %#v, %v", info, err)
	}
	if _, err := os.Stat(vfs.CrawlStatePath(outputRoot)); !os.IsNotExist(err) {
		t.Fatalf("crawl state left after commit: %v", err)
	}
	want := []string{"Group 3 (2020)/Season 01/Series 7 - S01E01 [Shoko Group=3] [Shoko Series=7] [Shoko Episode=42] [Shoko File=9].mkv"}
	if got := vfsLinks(t, outputRoot); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("links after crawl =\n%s", strings.Join(got, "\n"))
	}

	// A new file is matched to a new episode.
	fake.update(func() {
		fake.files[10] = fakeFile{path: "b.mkv", series: 7, episode: 43}
		fake.episodes[43] = [2]int{7, 2}
	})
	outcome, err := engine.Apply(ctx, Changes{Files: []int{10}})
	if err != nil {
		t.Fatal(err)
	}
	if changed := changedLinks(outcome); changed != 1 {
		t.Fatalf("changed links for a new file = %d: %#v", changed, outcome.Result.Actions)
	}
	if fake.count("/ManagedFolder/1/File") != 1 {
		t.Fatalf("Apply listed the managed folder again")
	}
	if got := vfsLinks(t, outputRoot); len(got) != 2 {
		t.Fatalf("links after new file = %v", got)
	}
	paths, _, err := reconciler.PollChanges(ctx, "1")
	if err != nil || len(paths) != 1 || !strings.Contains(paths[0], "[Shoko File=10]") {
		t.Fatalf("journal after new file = %v, %v", paths, err)
	}

	// The series moves to another group, which renames its show folder.
	fake.update(func() { fake.seriesGroup[7] = 4 })
	if _, err := engine.Apply(ctx, Changes{Series: []int{7}}); err != nil {
		t.Fatal(err)
	}
	for _, link := range vfsLinks(t, outputRoot) {
		if !strings.HasPrefix(link, "Group 4 (2020)/") || !strings.Contains(link, "[Shoko Group=4]") {
			t.Fatalf("link not moved to the new group: %s", link)
		}
	}

	// A renamed group renames its show folder.
	fake.update(func() { fake.groupNames = map[int]string{4: "Renamed"} })
	if _, err := engine.Apply(ctx, Changes{Groups: []int{4}}); err != nil {
		t.Fatal(err)
	}
	for _, link := range vfsLinks(t, outputRoot) {
		if !strings.HasPrefix(link, "Renamed (2020)/") {
			t.Fatalf("link not moved to the renamed group's folder: %s", link)
		}
	}

	// A file Shoko no longer has is removed.
	fake.update(func() { delete(fake.files, 9) })
	if _, err := engine.Apply(ctx, Changes{Files: []int{9}}); err != nil {
		t.Fatal(err)
	}
	got := vfsLinks(t, outputRoot)
	if len(got) != 1 || !strings.Contains(got[0], "[Shoko File=10]") {
		t.Fatalf("links after delete = %v", got)
	}

	// The snapshot survives a restart.
	restarted, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := restarted.SnapshotData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Files) != 1 || snapshot.Files[0].ID != 10 {
		t.Fatalf("snapshot files after restart = %#v", snapshot.Files)
	}

	// A crawl that has started but not committed is applied to first.
	if err := os.WriteFile(vfs.CrawlStatePath(outputRoot), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.Apply(ctx, Changes{Files: []int{10}}); !errors.Is(err, ErrCrawlPending) {
		t.Fatalf("Apply during a crawl = %v, want ErrCrawlPending", err)
	}
}

func changedLinks(outcome Outcome) int {
	changed := 0
	for _, action := range outcome.Result.Actions {
		if action.Kind != "unchanged" {
			changed++
		}
	}
	return changed
}

// Daily Shoko answers 403 for an entry the API key's user may not see, such
// as a series that has just been given a restricted tag. It leaves that entry
// out of its lists, so the VFS leaves it out too instead of failing the
// update, which would otherwise be retried forever.
func TestApplyDropsWhatShokoNowHides(t *testing.T) {
	sourceRoot := filepath.Join(t.TempDir(), "source")
	outputRoot := filepath.Join(t.TempDir(), "vfs")
	if err := os.MkdirAll(sourceRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a.mkv", "b.mkv"} {
		if err := os.WriteFile(filepath.Join(sourceRoot, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fake := &fakeShoko{
		files:       map[int]fakeFile{9: {path: "a.mkv", series: 7, episode: 42}, 10: {path: "b.mkv", series: 8, episode: 43}},
		seriesGroup: map[int]int{7: 3, 8: 4},
		episodes:    map[int][2]int{42: {7, 1}, 43: {8, 1}},
		requests:    make(map[string]int),
	}
	server := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer server.Close()
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: outputRoot, AllowedSourceRoots: []string{sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if outcome, err := engine.Step(ctx, 0); err != nil || !outcome.Complete {
		t.Fatalf("full crawl = %#v, %v", outcome, err)
	}
	if got := vfsLinks(t, outputRoot); len(got) != 2 {
		t.Fatalf("links after crawl = %v", got)
	}

	fake.update(func() { fake.hiddenSeries = map[int]bool{8: true} })
	if _, err := engine.Apply(ctx, Changes{Files: []int{10}, Series: []int{8}, Groups: []int{4}}); err != nil {
		t.Fatalf("Apply after Shoko hid a series = %v", err)
	}
	got := vfsLinks(t, outputRoot)
	if len(got) != 1 || !strings.Contains(got[0], "[Shoko File=9]") {
		t.Fatalf("links after Shoko hid series 8 = %v", got)
	}
}

func TestApplyKeepsTheVFSWhileShokosAPIIsOff(t *testing.T) {
	sourceRoot := filepath.Join(t.TempDir(), "source")
	outputRoot := filepath.Join(t.TempDir(), "vfs")
	if err := os.MkdirAll(sourceRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sourceRoot, "a.mkv"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	fake := &fakeShoko{
		files:       map[int]fakeFile{9: {path: "a.mkv", series: 7, episode: 42}},
		seriesGroup: map[int]int{7: 3},
		episodes:    map[int][2]int{42: {7, 1}},
		requests:    make(map[string]int),
	}
	server := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer server.Close()
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: outputRoot, AllowedSourceRoots: []string{sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if outcome, err := engine.Step(ctx, 0); err != nil || !outcome.Complete {
		t.Fatalf("full crawl = %#v, %v", outcome, err)
	}
	before := vfsLinks(t, outputRoot)
	if len(before) != 1 {
		t.Fatalf("links after crawl = %v", before)
	}

	// Every lookup now answers 404, but for a route Shoko does not serve, not
	// for an item it does not have: the update fails and is retried instead
	// of removing everything it read.
	fake.update(func() { fake.apiOff = true })
	_, err = engine.Apply(ctx, Changes{Files: []int{9}, Series: []int{7}, Groups: []int{3}})
	if !shoko.IsRouteMissing(err) || !strings.Contains(err.Error(), "APIv3") {
		t.Fatalf("Apply while APIv3 is off = %v, want a missing-route error naming APIv3", err)
	}
	if got := vfsLinks(t, outputRoot); strings.Join(got, "\n") != strings.Join(before, "\n") {
		t.Fatalf("links changed while APIv3 was off = %v", got)
	}
	if _, err := engine.Step(ctx, 0); err == nil || !strings.Contains(err.Error(), "APIv3") {
		t.Fatalf("crawl while APIv3 is off = %v, want an error naming APIv3", err)
	}
	if got := vfsLinks(t, outputRoot); strings.Join(got, "\n") != strings.Join(before, "\n") {
		t.Fatalf("links changed by a crawl while APIv3 was off = %v", got)
	}
}

func TestApplyWithOtherSettingsNeedsACrawl(t *testing.T) {
	sourceRoot := filepath.Join(t.TempDir(), "source")
	otherRoot := filepath.Join(t.TempDir(), "other")
	outputRoot := filepath.Join(t.TempDir(), "vfs")
	if err := os.MkdirAll(sourceRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sourceRoot, "a.mkv"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	fake := &fakeShoko{
		files:       map[int]fakeFile{9: {path: "a.mkv", series: 7, episode: 42}},
		seriesGroup: map[int]int{7: 3},
		episodes:    map[int][2]int{42: {7, 1}},
		requests:    make(map[string]int),
	}
	server := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer server.Close()
	client, _ := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	newEngine := func(root string) *Engine {
		reconciler, err := vfs.NewReconciler(vfs.Config{Root: outputRoot, AllowedSourceRoots: []string{root}})
		if err != nil {
			t.Fatal(err)
		}
		engine, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: root}})
		if err != nil {
			t.Fatal(err)
		}
		return engine
	}
	if _, err := newEngine(sourceRoot).Step(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := newEngine(otherRoot).Apply(context.Background(), Changes{Files: []int{9}}); !errors.Is(err, ErrNoSnapshot) {
		t.Fatalf("Apply after a mapping change = %v, want ErrNoSnapshot", err)
	}
}

func TestApplyReadsAgainWhenAnotherCommitLandsMeanwhile(t *testing.T) {
	sourceRoot := filepath.Join(t.TempDir(), "source")
	outputRoot := filepath.Join(t.TempDir(), "vfs")
	if err := os.MkdirAll(sourceRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a.mkv", "b.mkv", "c.mkv"} {
		if err := os.WriteFile(filepath.Join(sourceRoot, name), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fake := &fakeShoko{
		files:       map[int]fakeFile{9: {path: "a.mkv", series: 7, episode: 42}},
		seriesGroup: map[int]int{7: 3},
		episodes:    map[int][2]int{42: {7, 1}, 43: {7, 2}, 44: {7, 3}},
		requests:    make(map[string]int),
	}
	server := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer server.Close()
	client, _ := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: outputRoot, AllowedSourceRoots: []string{sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := engine.Step(ctx, 0); err != nil {
		t.Fatal(err)
	}
	fake.update(func() {
		fake.files[10] = fakeFile{path: "b.mkv", series: 7, episode: 43}
		fake.files[11] = fakeFile{path: "c.mkv", series: 7, episode: 44}
		// While file 10 is read, a full crawl commits file 11.
		fake.beforeFile = func() {
			if _, err := engine.Step(ctx, 0); err != nil {
				t.Error(err)
			}
		}
	})
	if _, err := engine.Apply(ctx, Changes{Files: []int{10}}); err != nil {
		t.Fatal(err)
	}
	if got := vfsLinks(t, outputRoot); len(got) != 3 {
		t.Fatalf("Apply dropped the crawl's commit: links = %v", got)
	}
	snapshot, err := engine.SnapshotData(ctx)
	if err != nil || len(snapshot.Files) != 3 {
		t.Fatalf("snapshot files = %d, %v", len(snapshot.Files), err)
	}
}

// Shoko's order of a group's series decides their season numbers, so a
// group read again must keep it, not sort it.
func TestApplyKeepsShokosSeasonOrder(t *testing.T) {
	sourceRoot := filepath.Join(t.TempDir(), "source")
	outputRoot := filepath.Join(t.TempDir(), "vfs")
	if err := os.MkdirAll(sourceRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	fake := &fakeShoko{
		files: map[int]fakeFile{
			9:  {path: "a.mkv", series: 7, episode: 42},
			10: {path: "b.mkv", series: 8, episode: 43},
		},
		seriesGroup: map[int]int{7: 3, 8: 3},
		episodes:    map[int][2]int{42: {7, 1}, 43: {8, 1}},
		// Series 8 is the group's first season.
		memberOrder: []int{8, 7},
		requests:    make(map[string]int),
	}
	server := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer server.Close()
	client, _ := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: outputRoot, AllowedSourceRoots: []string{sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: sourceRoot}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := engine.Step(ctx, 0); err != nil {
		t.Fatal(err)
	}
	before := vfsLinks(t, outputRoot)
	if len(before) != 2 || !strings.Contains(before[0], "Season 01/Series 8") {
		t.Fatalf("links after crawl = %v", before)
	}
	for _, changes := range []Changes{{Series: []int{7}}, {Groups: []int{3}}, {Files: []int{9, 10}}} {
		outcome, err := engine.Apply(ctx, changes)
		if err != nil {
			t.Fatal(err)
		}
		if changed := changedLinks(outcome); changed != 0 {
			t.Fatalf("Apply(%+v) changed %d links: %#v", changes, changed, outcome.Result.Actions)
		}
	}
	if after := vfsLinks(t, outputRoot); strings.Join(after, "\n") != strings.Join(before, "\n") {
		t.Fatalf("links after Apply = %v, want %v", after, before)
	}
}

// A crawl's step budget paces fetching, but a commit that outlasts it must
// still sync theme songs; the theme sync used to stop at the step's deadline,
// so on a slow share it never ran and theme pairs were never saved.
func TestCommitSyncsThemesAfterTheStepBudget(t *testing.T) {
	media := t.TempDir()
	outputRoot := filepath.Join(t.TempDir(), "vfs")
	show := filepath.Join(media, "Show")
	for _, name := range []string{"01.mkv", "theme.mp3"} {
		if err := os.MkdirAll(show, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(show, name), []byte(name), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	fake := &fakeShoko{
		files:       map[int]fakeFile{9: {path: "Show/01.mkv", series: 7, episode: 42}},
		seriesGroup: map[int]int{7: 3},
		episodes:    map[int][2]int{42: {7, 1}},
		requests:    make(map[string]int),
	}
	server := httptest.NewServer(http.HandlerFunc(fake.handler))
	defer server.Close()
	client, _ := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	reconciler, err := vfs.NewReconciler(vfs.Config{Root: outputRoot, AllowedSourceRoots: []string{media}})
	if err != nil {
		t.Fatal(err)
	}
	engine, err := New(Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: media}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	// A step with under 1.5 seconds left fetches everything but leaves the
	// commit to the next one.
	outcome, err := engine.Step(ctx, time.Second)
	if err != nil || outcome.Complete || outcome.Phase != string(phaseReady) {
		t.Fatalf("first step = %#v, %v; want the crawl ready to commit", outcome, err)
	}
	afterReconcileHook = func() { time.Sleep(2500 * time.Millisecond) }
	defer func() { afterReconcileHook = nil }()
	outcome, err = engine.Step(ctx, 2*time.Second)
	for err == nil && !outcome.Complete {
		outcome, err = engine.Step(ctx, 2*time.Second)
	}
	if err != nil {
		t.Fatal(err)
	}
	if outcome.Result.Themes == nil || len(outcome.Result.Themes.Failures) != 0 || outcome.Result.Themes.Linked != 1 {
		t.Fatalf("themes after a commit that outlasted its step = %#v", outcome.Result.Themes)
	}
}
