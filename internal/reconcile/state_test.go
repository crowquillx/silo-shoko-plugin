package reconcile

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/topology"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// fill sets every field below value, so a field added to a Shoko type later is
// covered too.
func fill(value reflect.Value, rng *rand.Rand) {
	switch value.Interface().(type) {
	case time.Time:
		value.Set(reflect.ValueOf(time.Unix(1_600_000_000+rng.Int63n(1e8), 123456700).UTC()))
		return
	case json.RawMessage:
		value.Set(reflect.ValueOf(json.RawMessage(`{"episodes":[{"title":"x"}]}`)))
		return
	}
	switch value.Kind() {
	case reflect.Int, reflect.Int64:
		value.SetInt(1 + rng.Int63n(1_000_000))
	case reflect.Float64:
		value.SetFloat(float64(1 + rng.Intn(9)))
	case reflect.Bool:
		value.SetBool(rng.Intn(2) == 0)
	case reflect.String:
		value.SetString(fmt.Sprintf("Text %d: with <markup> & “quotes”", rng.Intn(1000)))
	case reflect.Pointer:
		value.Set(reflect.New(value.Type().Elem()))
		fill(value.Elem(), rng)
	case reflect.Slice:
		value.Set(reflect.MakeSlice(value.Type(), 1+rng.Intn(3), 3))
		for i := range value.Len() {
			fill(value.Index(i), rng)
		}
	case reflect.Struct:
		for i := range value.NumField() {
			fill(value.Field(i), rng)
		}
	default:
		panic("fill: " + value.Type().String())
	}
}

func pick[T any](rng *rand.Rand, values ...T) T { return values[rng.Intn(len(values))] }

// wholeState is a crawl state as versions up to 0.9.2 stored it, with
// everything Shoko sent.
type wholeState struct {
	*crawlState
	Files    []shoko.File          `json:"files"`
	Series   map[int]shoko.Series  `json:"series"`
	Groups   map[int]shoko.Group   `json:"groups"`
	Episodes map[int]shoko.Episode `json:"episodes"`
}

func (s wholeState) write(t *testing.T, path string) {
	t.Helper()
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// variedState is a finished crawl of whole Shoko records, with the odd shapes
// the planner handles: missing links, groups, metadata and episodes, several
// locations, variations and files no AniDB entry is linked to.
func variedState(rng *rand.Rand, fingerprint string) wholeState {
	const series, perSeries, files = 12, 8, 60
	state := wholeState{crawlState: &crawlState{
		Version: stateVersion, Fingerprint: fingerprint, Phase: phaseReady, FolderIDs: []int{1, 2},
		ManagedFolders: map[int]shoko.ManagedFolder{1: {ID: 1, Name: "a", Path: "/a"}, 2: {ID: 2, Name: "b", Path: "/b"}},
		NextFilePage:   map[int]int{1: 0, 2: 0}, FolderFiles: map[int]int{1: files},
		SeriesDone: map[int]bool{}, GroupDone: map[int]bool{}, GroupSeries: map[int][]int{}, EpisodeDone: map[int]bool{},
	}, Series: map[int]shoko.Series{}, Groups: map[int]shoko.Group{}, Episodes: map[int]shoko.Episode{}}
	for id := 1; id <= series; id++ {
		var entry shoko.Series
		fill(reflect.ValueOf(&entry).Elem(), rng)
		group := 1 + rng.Intn(6)
		entry.IDs.ID, entry.IDs.ParentGroup = id, group
		entry.AniDB.AirDate = pick(rng, "2004-10-05", "2019-01-01", "1999", "", "2021-07-20")
		entry.AniDB.Type = pick(rng, "TV", "Movie", "OVA")
		entry.AniDB.Titles[0].Type = pick(rng, "Main", "MAIN", "Official")
		if rng.Intn(6) == 0 {
			entry.AniDB = nil
		}
		state.SeriesIDs = append(state.SeriesIDs, id)
		state.SeriesDone[id] = true
		if rng.Intn(10) > 0 {
			state.Series[id] = entry
		}
		state.GroupSeries[group] = append(state.GroupSeries[group], id)
		if _, ok := state.Groups[group]; !ok && rng.Intn(6) > 0 {
			var entry shoko.Group
			fill(reflect.ValueOf(&entry).Elem(), rng)
			entry.IDs.ID, entry.IDs.MainSeries = group, pick(rng, 0, id, 999)
			state.Groups[group], state.GroupDone[group] = entry, true
			state.GroupIDs = append(state.GroupIDs, group)
		}
	}
	for id := 1; id <= series*perSeries; id++ {
		var entry shoko.Episode
		fill(reflect.ValueOf(&entry).Elem(), rng)
		entry.IDs.ID, entry.IDs.ParentSeries, entry.IDs.AniDB = id, (id-1)/perSeries+1, pick(rng, 0, 5000+id)
		entry.AniDB.ID, entry.AniDB.EpisodeNumber = 5000+id, rng.Intn(5)
		entry.AniDB.Type = pick(rng, "Normal", "Episode", "Special", "Credits", "Trailer", "Parody", "Other")
		if rng.Intn(10) == 0 {
			entry.AniDB = nil
		}
		if rng.Intn(10) > 0 {
			state.Episodes[id], state.EpisodeDone[id] = entry, true
		}
	}
	for id := 1; id <= files; id++ {
		var file shoko.File
		fill(reflect.ValueOf(&file).Elem(), rng)
		file.ID, file.IsIgnored = id, rng.Intn(12) == 0
		for i := range file.Locations {
			location := &file.Locations[i]
			location.ManagedFolderID = 1 + rng.Intn(3)
			location.PrimaryID = pick(rng, 0, location.ID)
			location.RelativePath = pick(rng, "", "/", "../") + fmt.Sprintf("Show %d/ep %d.mkv", id%7, id)
		}
		if rng.Intn(6) == 0 {
			file.SeriesIDs = nil
			file.MetadataCrossReferences[0].IDs[0] = "tmdb://episode/1"
		} else {
			file.MetadataCrossReferences = nil
		}
		for i := range file.SeriesIDs {
			reference := &file.SeriesIDs[i]
			parent := 1 + rng.Intn(series)
			*reference.SeriesID.ID = parent
			if rng.Intn(6) == 0 {
				reference.SeriesID.ID = nil
			}
			for j := range reference.EpisodeIDs {
				episode := (parent-1)*perSeries + 1 + rng.Intn(perSeries)
				*reference.EpisodeIDs[j].ID, reference.EpisodeIDs[j].AniDB = episode, 5000+episode
				if rng.Intn(4) == 0 {
					reference.EpisodeIDs[j].ID = nil
				}
			}
		}
		state.Files = append(state.Files, file)
	}
	return state
}

func planOf(t *testing.T, state *crawlState) topology.Plan {
	t.Helper()
	plan, err := topology.Build(stateSnapshot(state), topology.Policy{Mode: topology.ModeAniDB, VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/a", 2: "/media/b"}})
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

// A state 0.9.2 wrote is read as the stored part of every entry in it, over many
// random libraries, and saving and loading that again changes nothing.
func TestWholeStateIsReadAsStored(t *testing.T) {
	path := t.TempDir() + "/state.json"
	entries, diagnostics := 0, make(map[string]int)
	for seed := range int64(20) {
		whole := variedState(rand.New(rand.NewSource(seed)), "f")
		whole.write(t, path)
		want := *whole.crawlState
		for _, file := range whole.Files {
			want.Files = append(want.Files, file.Stored())
		}
		want.Series, want.Groups, want.Episodes = storedOf(whole.Series), storedOf(whole.Groups), storedOf(whole.Episodes)
		for range 2 {
			loaded, err := loadState(path)
			if err != nil {
				t.Fatal(err)
			}
			want.UpdatedAt = loaded.UpdatedAt
			if !reflect.DeepEqual(loaded, &want) {
				t.Fatalf("seed %d: read\n%#v\nwant\n%#v", seed, loaded, want)
			}
			if err := saveState(path, loaded); err != nil {
				t.Fatal(err)
			}
		}
		plan := planOf(t, &want)
		entries += len(plan.Entries)
		for _, diagnostic := range plan.Diagnostics {
			diagnostics[strings.Fields(diagnostic.Message)[0]]++
		}
	}
	if entries < 500 || len(diagnostics) < 5 {
		t.Fatalf("the libraries are not varied enough: %d entries, diagnostics %v", entries, diagnostics)
	}
}

func storedOf[W interface{ Stored() S }, S any](entries map[int]W) map[int]S {
	result := make(map[int]S, len(entries))
	for id, entry := range entries {
		result[id] = entry.Stored()
	}
	return result
}

// decodeState reads the top-level fields it does not store entry by entry as
// before, and refuses a file that was cut short or has something after it.
func TestDecodeStateReadsEveryFieldAndNoBrokenFile(t *testing.T) {
	data, err := os.ReadFile("testdata/state-0.9.2.json")
	if err != nil {
		t.Fatal(err)
	}
	text := strings.TrimSpace(string(data))
	got, err := decodeState(strings.NewReader(text))
	if err != nil {
		t.Fatal(err)
	}
	var want crawlState
	if err := json.Unmarshal(data, &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(planOf(t, got), planOf(t, &want)) {
		t.Fatal("the plan of a state 0.9.2 wrote changed")
	}
	if len(got.Files) != 2 || len(got.Series) != 1 || len(got.Groups) != 1 || len(got.Episodes) != 4 {
		t.Fatalf("read %d files, %d series, %d groups, %d episodes", len(got.Files), len(got.Series), len(got.Groups), len(got.Episodes))
	}
	got.Files, got.Series, got.Groups, got.Episodes = want.Files, want.Series, want.Groups, want.Episodes
	if !reflect.DeepEqual(got, &want) {
		t.Fatalf("read %#v, want %#v", got, want)
	}
	for size := 0; size < len(text); size += 1 + len(text)/997 {
		if _, err := decodeState(strings.NewReader(text[:size])); err == nil {
			t.Fatalf("read the first %d of %d bytes without an error", size, len(text))
		}
	}
	for _, broken := range []string{text + "{}", "[]", `{"files":{}}`, `{"episodes":[]}`, `{"episodes":{"x":{}}}`} {
		if _, err := decodeState(strings.NewReader(broken)); err == nil {
			t.Fatalf("read %.40q without an error", broken)
		}
	}
	if _, err := decodeState(strings.NewReader(`{"version":3,"files":null,"series":null}`)); err != nil {
		t.Fatal(err)
	}
}

// The snapshot does not grow with metadata that is not read, whichever way its
// entries were read from Shoko.
func TestSnapshotSizeDoesNotFollowUnreadMetadata(t *testing.T) {
	fake := &fakeShoko{
		files: map[int]fakeFile{9: {path: "a.mkv", series: 7, episode: 42}, 10: {path: "b.mkv", series: 8, episode: 43}},
		// Series 8 is in no group, and the lists leave episode 43 out, so each
		// is read by itself.
		seriesGroup:      map[int]int{7: 3, 8: 0},
		episodes:         map[int][2]int{42: {7, 1}, 43: {8, 1}},
		unlistedEpisodes: map[int]bool{43: true},
		padding:          strings.Repeat("unread ", 2000),
	}
	engine, root := newSweepEngine(t, fake)
	ctx := context.Background()
	check := func(step string) {
		t.Helper()
		info, err := os.Stat(vfs.SnapshotPath(root))
		if err != nil {
			t.Fatal(err)
		}
		if limit := int64(2000 + 500*len(fake.files)); info.Size() > limit {
			t.Errorf("after %s the snapshot of %d files has %d bytes, want at most %d", step, len(fake.files), info.Size(), limit)
		}
	}
	if _, err := engine.Step(ctx, 0); err != nil {
		t.Fatal(err)
	}
	check("a crawl")
	fake.update(func() {
		fake.files[11] = fakeFile{path: "c.mkv", series: 6, episode: 44}
		fake.episodes[44] = [2]int{6, 2}
		fake.seriesGroup[6] = 4
	})
	if _, err := engine.Apply(ctx, Changes{Files: []int{11}, Series: []int{7, 8}, Groups: []int{3}}); err != nil {
		t.Fatal(err)
	}
	check("an apply")
	fake.update(func() {
		// Again an episode read by itself, and a file the list skips.
		fake.files[12] = fakeFile{path: "d.mkv", series: 6, episode: 45}
		fake.episodes[45] = [2]int{6, 3}
		fake.unlistedEpisodes[45] = true
		fake.unlisted = map[int]bool{10: true}
	})
	if _, err := engine.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/Episode/43", "/Episode/45", "/File/10"} {
		if fake.count(path) == 0 {
			t.Fatalf("%s was not read", path)
		}
	}
	check("a sweep")
}

// A sweep compares files with what the snapshot stores. It reads no series
// again when nothing changed, even when 0.9.2 wrote the snapshot, but does when
// the file was updated or only the TMDB link of its episode changed.
func TestSweepComparesFilesAsStored(t *testing.T) {
	fake := &fakeShoko{
		files:       map[int]fakeFile{9: {path: "a.mkv", series: 7, episode: 42}},
		seriesGroup: map[int]int{7: 3},
		episodes:    map[int][2]int{42: {7, 1}},
		padding:     "unread",
	}
	engine, root := newSweepEngine(t, fake)
	ctx := context.Background()
	if _, err := engine.Step(ctx, 0); err != nil {
		t.Fatal(err)
	}
	reads := func() int { return fake.count("/Series/7") }

	// Put the whole file back in the snapshot, as 0.9.2 stored it.
	path := vfs.SnapshotPath(root)
	state, err := loadState(path)
	if err != nil {
		t.Fatal(err)
	}
	whole := wholeState{crawlState: state, Series: map[int]shoko.Series{}, Groups: map[int]shoko.Group{}, Episodes: map[int]shoko.Episode{}}
	for id := range state.Series {
		if whole.Series[id], err = engine.client.Series(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	for id := range state.Groups {
		if whole.Groups[id], err = engine.client.Group(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	for id := range state.Episodes {
		if whole.Episodes[id], err = engine.client.Episode(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	file, err := engine.client.File(ctx, 9)
	if err != nil {
		t.Fatal(err)
	}
	if file.SeriesIDs[0].EpisodeIDs[0].ED2K == "" || file.Locations[0].AbsolutePath == "" {
		t.Fatal("the fake sent no unread fields")
	}
	whole.Files = []shoko.File{file}
	whole.write(t, path)
	before := reads()
	if _, err := engine.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reads(); got != before {
		t.Fatalf("a sweep with nothing to find read the series %d times", got-before)
	}
	fake.update(func() { fake.episodeTMDB = map[int]int{42: 77} })
	if _, err := engine.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reads(); got != before+1 {
		t.Fatalf("a sweep after a new TMDB link read the series %d times, want 1", got-before)
	}
	snapshot, err := engine.SnapshotData(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got := snapshot.Episodes[42].IDs.TMDB.Episode; len(got) != 1 || got[0] != 77 {
		t.Fatalf("the snapshot has TMDB episodes %v, want 77", got)
	}
	fake.update(func() { fake.updated = "2026-12-24T01:02:03.4567Z" })
	if _, err := engine.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	if got := reads(); got != before+2 {
		t.Fatalf("a sweep after the file was updated read the series %d times, want 1", got-before-1)
	}
}

// Versions up to 0.9.2 wrote states of over 256 MiB and refused to read them.
// Both a crawl and a snapshot left that way work again, without reading from
// Shoko what they hold.
func TestOversizedStateOfAnOlderVersionIsUsed(t *testing.T) {
	data, err := os.ReadFile("testdata/state-0.9.2.json")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	fake := &fakeShoko{seriesGroup: map[int]int{1: 1}}
	engine, root := newSweepEngine(t, fake)
	if err := engine.reconciler.EnsureRoot(); err != nil {
		t.Fatal(err)
	}
	head, tail, found := strings.Cut(strings.Replace(string(data), "FINGERPRINT", engine.fingerprint, 1), `"episodes": {`)
	if !found {
		t.Fatal("the fixture has no episodes")
	}
	file, err := os.OpenFile(vfs.CrawlStatePath(root), os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	// Spaces between the entries are read as fast as a file can be.
	out := bufio.NewWriter(file)
	out.WriteString(head + `"episodes": {`)
	spaces := strings.Repeat(" ", 64<<10)
	for id := range 4200 {
		fmt.Fprintf(out, `%s"%d":{"ids":{"id":%d,"parentSeries":1}},`, spaces, 1000+id, 1000+id)
	}
	out.WriteString(tail)
	if err := out.Flush(); err != nil {
		t.Fatal(err)
	}
	size := func() int64 {
		t.Helper()
		info, err := os.Stat(vfs.SnapshotPath(root))
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}

	outcome, err := engine.Step(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !outcome.Complete || len(outcome.Plan.Entries) != 2 {
		t.Fatalf("complete = %v with %d entries, want the 2 files linked", outcome.Complete, len(outcome.Plan.Entries))
	}
	if len(fake.requests) != 0 {
		t.Fatalf("the resumed crawl read %v again", fake.requests)
	}
	// The crawl was ready to commit, so its file became the snapshot as it was.
	if size() < 256<<20 {
		t.Fatalf("the snapshot has %d bytes, want over 256 MiB", size())
	}
	restarted, err := New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap})
	if err != nil {
		t.Fatal(err)
	}
	if view, err := restarted.View(); err != nil || len(view.Plan.Entries) != 2 {
		t.Fatalf("the view of the snapshot is %v (%v), want 2 entries", view, err)
	}
	if _, err := restarted.Apply(ctx, Changes{Groups: []int{1}}); err != nil {
		t.Fatal(err)
	}
	if fake.count("/ManagedFolder") != 0 {
		t.Fatal("applying a change crawled the library")
	}
	if size() > 1<<20 {
		t.Fatalf("the snapshot still has %d bytes", size())
	}
}

// A step that only has time to read a large state an older version left still
// leaves a small one, so the next step gets further.
func TestStepThatOnlyReadsAnOldStateShrinksIt(t *testing.T) {
	engine, root := newSweepEngine(t, &fakeShoko{})
	if err := engine.reconciler.EnsureRoot(); err != nil {
		t.Fatal(err)
	}
	path := vfs.CrawlStatePath(root)
	state := variedState(rand.New(rand.NewSource(1)), engine.fingerprint)
	state.Phase = phaseReady // too short a budget to commit in, whatever is read
	state.Files[0].SeriesIDs[0].EpisodeIDs[0].ED2K = strings.Repeat("x", 8<<20)
	state.write(t, path)
	for range 50 {
		outcome, err := engine.Step(context.Background(), 5*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		if outcome.Complete {
			t.Fatal("the step committed; its budget should be too short")
		}
		if info, err := os.Stat(path); err != nil {
			t.Fatal(err)
		} else if info.Size() < 1<<20 {
			return
		}
	}
	t.Fatal("the state never shrank")
}

func stateTemps(t *testing.T, root string) []string {
	t.Helper()
	temps, err := filepath.Glob(filepath.Join(root, stateTempPrefix+"*"))
	if err != nil {
		t.Fatal(err)
	}
	return temps
}

// Only files a save left behind are removed: not the state, nor anything else
// with a name like theirs.
func TestRemoveStateTempsKeepsEverythingElse(t *testing.T) {
	root := t.TempDir()
	keep := []string{".shokoanime-crawl-state.json", ".shokoanime-snapshot.json", ".shokoanime-manifest.json", "x" + stateTempPrefix + "1"}
	for _, name := range append([]string{stateTempPrefix + "123", stateTempPrefix + "9"}, keep...) {
		if err := os.WriteFile(filepath.Join(root, name), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"folder", "link"} {
		keep = append(keep, stateTempPrefix+name)
	}
	if err := os.Mkdir(filepath.Join(root, stateTempPrefix+"folder"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("elsewhere", filepath.Join(root, stateTempPrefix+"link")); err != nil {
		t.Fatal(err)
	}
	removeStateTemps(root)
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, entry := range entries {
		got = append(got, entry.Name())
	}
	slices.Sort(keep)
	if !slices.Equal(got, keep) {
		t.Fatalf("left %v, want %v", got, keep)
	}
}

// A crawl that is stopped anywhere, by a new process each time, reads nothing
// twice that was saved, and a save that was cut short does not touch the last
// one.
func TestCrawlResumesInANewProcess(t *testing.T) {
	old := stateSaveInterval
	stateSaveInterval = 0
	t.Cleanup(func() { stateSaveInterval = old })
	fake := &fakeShoko{files: map[int]fakeFile{}, seriesGroup: map[int]int{}, episodes: map[int][2]int{}, unlistedEpisodes: map[int]bool{}, padding: "unread"}
	for id := 1; id <= 40; id++ {
		fake.files[id] = fakeFile{path: fmt.Sprintf("%d.mkv", id), series: 1 + id%20, episode: 100 + id}
		fake.episodes[100+id] = [2]int{1 + id%20, 1 + id/20}
		fake.seriesGroup[1+id%20] = 1 + id%10
		fake.unlistedEpisodes[100+id] = id%2 == 0
	}
	engine, root := newSweepEngine(t, fake)
	var stop context.CancelFunc
	left := 0 // requests until the process is stopped
	fake.onRequest = func() {
		if left--; left == 0 {
			stop()
		}
	}
	phases := make(map[string]bool)
	for attempt := 0; ; attempt++ {
		if attempt == 200 {
			t.Fatal("the crawl never finished")
		}
		next, err := New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap})
		if err != nil {
			t.Fatal(err)
		}
		var ctx context.Context
		ctx, stop = context.WithCancel(context.Background())
		fake.update(func() { left = 5 + attempt })
		outcome, _ := next.Step(ctx, 0)
		stop()
		if outcome.Complete {
			if len(outcome.Plan.Entries) != 40 {
				t.Fatalf("the crawl linked %d files, want 40", len(outcome.Plan.Entries))
			}
			break
		}
		state, err := loadState(vfs.CrawlStatePath(root))
		if err != nil {
			t.Fatal(err)
		}
		phases[string(state.Phase)] = true
		// What a process killed while saving leaves behind.
		if temps := stateTemps(t, root); len(temps) != 0 {
			t.Fatalf("the crawl left %v", temps)
		}
		if err := os.WriteFile(fmt.Sprintf("%s/%s%d", root, stateTempPrefix, attempt), []byte(`{"version":3,"files":[{"id":`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if temps := stateTemps(t, root); len(temps) != 0 {
		t.Fatalf("the crawl left %v", temps)
	}
	if len(phases) < 3 {
		t.Fatalf("the crawl was only stopped in %v", phases)
	}
	if got := len(vfsLinks(t, root)); got != 40 {
		t.Fatalf("the VFS has %d links, want 40", got)
	}
	if got := fake.count("/ManagedFolder/1/File"); got != 1 {
		t.Fatalf("the file list was read %d times", got)
	}
}
