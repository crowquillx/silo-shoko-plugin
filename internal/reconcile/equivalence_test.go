package reconcile

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// TestRandomBatches applies random changes to a random library, in batches as
// live updates do, and checks after each that the VFS, its records and the
// snapshot are what a full plan of the snapshot gives. With EQUIV_OUT it also
// writes them to that file, so two versions of the plugin can be compared.
func TestRandomBatches(t *testing.T) {
	seeds, steps := 6, 40
	fmt.Sscan(os.Getenv("EQUIV_SEEDS"), &seeds)
	var out strings.Builder
	counts := map[string]int{}
	for seed := range seeds {
		randomBatches(t, int64(seed), steps, &out, counts)
	}
	t.Log(counts)
	if path := os.Getenv("EQUIV_OUT"); path != "" {
		if err := os.WriteFile(path, []byte(out.String()), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func randomBatches(t *testing.T, seed int64, steps int, out *strings.Builder, counts map[string]int) {
	ctx := context.Background()
	random := rand.New(rand.NewSource(seed))
	pick := func(ids []int) int { return ids[random.Intn(len(ids))] }
	fake := &fakeShoko{
		files: map[int]fakeFile{}, seriesGroup: map[int]int{}, episodes: map[int][2]int{},
		groupNames: map[int]string{}, seriesNames: map[int]string{}, airDates: map[int]string{},
		variations: map[int]bool{}, episodeTMDB: map[int]int{}, anidbIDs: true, padding: "unread",
	}
	next := 1000
	id := func() int { next++; return next }
	names := []string{"A Show", "A Show Part 2", ".hack//SIGN", "Fate: Zero?", "  spaced. ", "名前の長い番組", "Long " + strings.Repeat("name ", 60), "A Show"}
	addSeries := func(group int) int {
		series := id()
		fake.seriesGroup[series] = group
		fake.seriesNames[series] = names[random.Intn(len(names))]
		fake.airDates[series] = fmt.Sprintf("20%02d-01-02", random.Intn(20)+1)
		return series
	}
	addFile := func(series int) int {
		file, episode := id(), id()
		// Some files are another file of an episode that has one.
		if others := sortedKeys(fake.episodes); len(others) > 0 && random.Intn(4) == 0 {
			if other := pick(others); fake.episodes[other][0] == series {
				episode = other
			}
		}
		if _, known := fake.episodes[episode]; !known {
			fake.episodes[episode] = [2]int{series, random.Intn(30) + 1}
		}
		folder := fmt.Sprintf("s%d/", series)
		if random.Intn(5) == 0 {
			folder = "shared/"
		}
		fake.files[file] = fakeFile{path: fmt.Sprintf("%s%d.mkv", folder, file), series: series, episode: episode}
		fake.variations[file] = random.Intn(6) == 0
		return file
	}
	for group := 1; group <= 8; group++ {
		for range random.Intn(3) + 1 {
			series := addSeries(group)
			for range random.Intn(4) + 1 {
				addFile(series)
			}
		}
	}
	engine, root := newSweepEngine(t, fake)
	source := engine.managedFolderMap[1]
	for _, series := range sortedKeys(fake.seriesGroup) {
		dir := filepath.Join(source, fmt.Sprintf("s%d", series))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if series%2 == 0 {
			if err := os.WriteFile(filepath.Join(dir, "theme.mp3"), []byte(fmt.Sprint(series)), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := engine.Step(ctx, 0); err != nil {
		t.Fatal(err)
	}
	marker, blocked := "", ""
	for step := range steps {
		var changes Changes
		kinds := ""
		quiet := random.Intn(3) == 0
		for range random.Intn(3) + 1 {
			fake.mu.Lock()
			series := pick(sortedKeys(fake.seriesGroup))
			kind := []string{"file", "file", "votes", "votes", "votes", "episodes", "reread", "delete", "move", "rename", "group", "date", "variation", "path", "block", "touch"}[random.Intn(16)]
			if quiet {
				kind = []string{"votes", "votes", "reread"}[random.Intn(3)]
			}
			switch files := sortedKeys(fake.files); kind {
			case "file":
				changes.Files = append(changes.Files, addFile(series))
			case "votes":
				fake.padding += "."
				changes.Series = append(changes.Series, series)
			case "episodes":
				fake.episodes[id()] = [2]int{series, 40}
				changes.Series = append(changes.Series, series)
			case "reread":
				changes.Files = append(changes.Files, pick(files))
			case "delete":
				if len(files) > 20 {
					file := pick(files)
					delete(fake.files, file)
					changes.Files = append(changes.Files, file)
				}
			case "move":
				old, now := fake.seriesGroup[series], random.Intn(10)+1
				fake.seriesGroup[series] = now
				changes.Series, changes.Groups = append(changes.Series, series), append(changes.Groups, old, now)
			case "rename":
				fake.seriesNames[series] = names[random.Intn(len(names))]
				changes.Series = append(changes.Series, series)
			case "group":
				group := fake.seriesGroup[series]
				// The ID keeps two groups from sharing a folder, where which of
				// their themes wins depends on the order of a map.
				fake.groupNames[group] = fmt.Sprint(group, names[random.Intn(len(names))])
				changes.Groups = append(changes.Groups, group)
			case "date":
				fake.airDates[series] = fmt.Sprintf("20%02d-01-02", random.Intn(20)+1)
				changes.Series = append(changes.Series, series)
			case "variation":
				file := pick(files)
				fake.variations[file] = !fake.variations[file]
				changes.Files = append(changes.Files, file)
			case "path":
				file := pick(files)
				moved := fake.files[file]
				moved.path = fmt.Sprintf("s%d/renamed %d.mkv", moved.series, step)
				fake.files[file] = moved
				changes.Files = append(changes.Files, file)
			case "block":
				// A file in the way of a new link, which fails until it goes.
				if blocked != "" {
					os.Remove(blocked)
					blocked = ""
					break
				}
				file := addFile(series)
				changes.Files = append(changes.Files, file)
				blocked = blockLink(t, engine, fake, file, series, root)
			case "touch":
				fake.updated = fmt.Sprintf("2026-01-02T00:%02d:00Z", step)
				changes.Files = append(changes.Files, pick(files))
			}
			kinds += kind + " "
			fake.mu.Unlock()
		}
		if random.Intn(8) == 0 {
			// As after a restart.
			restarted, err := New(Config{Client: engine.client, Reconciler: engine.reconciler, ManagedFolderMap: engine.managedFolderMap})
			if err != nil {
				t.Fatal(err)
			}
			engine = restarted
			kinds += "restart "
		}
		stamp, _ := stampFile(vfs.ManifestPath(root))
		update := func() (Outcome, error) { return engine.Apply(ctx, changes) }
		if random.Intn(12) == 0 {
			update = func() (Outcome, error) { return engine.Sweep(ctx) }
			kinds += "sweep "
		}
		outcome, err := update()
		if err != nil {
			t.Fatalf("seed %d step %d %s: %v", seed, step, kinds, err)
		}
		counts["batches"]++
		if now, _ := stampFile(vfs.ManifestPath(root)); now == stamp {
			counts["manifest kept"]++
		}
		if len(outcome.Result.Actions) == 0 {
			counts["skipped"]++
		}
		if len(outcome.Result.Failures) > 0 {
			counts["with failed links"]++
		}

		fmt.Fprintf(out, "seed %d step %d %s\n", seed, step, kinds)
		dump := func(value any) string {
			data, err := json.Marshal(value)
			if err != nil {
				t.Fatal(err)
			}
			return strings.NewReplacer(root, "ROOT", source, "SOURCE").Replace(string(data))
		}
		for _, action := range outcome.Result.Actions {
			if action.Kind != "unchanged" {
				fmt.Fprintln(out, " action", dump(action))
			}
		}
		fmt.Fprintln(out, " failures", dump(outcome.Result.Failures))
		state, err := loadState(vfs.SnapshotPath(root))
		if err != nil {
			t.Fatal(err)
		}
		slices.SortFunc(state.Files, func(a, b shoko.File) int { return a.ID - b.ID })
		snapshot := stateSnapshot(state)
		fmt.Fprintln(out, " snapshot", dump(snapshot))
		full, err := engine.Plan(snapshot)
		if err != nil {
			t.Fatal(err)
		}
		if dump(full.Entries) != dump(outcome.Plan.Entries) || dump(full.ThemePairs) != dump(outcome.Plan.ThemePairs) {
			t.Fatalf("seed %d step %d %s: the outcome's plan is not that of the snapshot", seed, step, kinds)
		}
		view, err := engine.View()
		if err != nil {
			t.Fatal(err)
		}
		if dump(view.Plan) != dump(outcome.Plan) || !sameRecords(view.Snapshot.Series, snapshot.Series) {
			t.Fatalf("seed %d step %d %s: the view is not the outcome's", seed, step, kinds)
		}
		fmt.Fprintln(out, " plan", dump(full.Entries), dump(full.ThemePairs))
		var manifest vfs.Manifest
		data, err := os.ReadFile(vfs.ManifestPath(root))
		if err != nil || json.Unmarshal(data, &manifest) != nil {
			t.Fatal("manifest: ", err)
		}
		fmt.Fprintln(out, " manifest", dump(manifest.Entries))
		// Every link in the plan is there, except those that failed.
		onDisk := vfsLinks(t, root)
		for _, link := range onDisk {
			target, _ := os.Readlink(filepath.Join(root, link))
			fmt.Fprintln(out, " link", dump(link), dump(target))
		}
		wanted := map[string]bool{}
		for _, entry := range full.Entries {
			wanted[entry.LogicalPath] = true
		}
		for _, failure := range outcome.Result.Failures {
			delete(wanted, failure.LogicalPath)
		}
		if got := slices.Sorted(maps.Keys(wanted)); !slices.Equal(got, onDisk) {
			t.Fatalf("seed %d step %d %s: links\n%s\nwant\n%s", seed, step, kinds, strings.Join(onDisk, "\n"), strings.Join(got, "\n"))
		}
		filepath.WalkDir(root, func(path string, entry os.DirEntry, _ error) error {
			if entry.Type().IsRegular() && !strings.HasPrefix(entry.Name(), ".") {
				fmt.Fprintln(out, " file", dump(path))
			}
			return nil
		})
		paths, now, err := engine.reconciler.PollChanges(ctx, marker)
		if err != nil {
			t.Fatal(err)
		}
		marker = now
		fmt.Fprintln(out, " journal", marker, dump(paths))
	}
}

// blockLink puts a file where the link of a new file will go, and returns its
// path.
func blockLink(t *testing.T, engine *Engine, fake *fakeShoko, file, series int, root string) string {
	view, err := engine.View()
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range view.Plan.Entries {
		if entry.ShokoSeriesID != series || entry.SeasonNumber == 0 {
			continue
		}
		old := fmt.Sprintf("E%02d [", entry.EpisodeNumber)
		path := strings.Replace(entry.LogicalPath, old, fmt.Sprintf("E%02d [", fake.episodes[fake.files[file].episode][1]), 1)
		path = strings.Replace(path, fmt.Sprintf("[Shoko Episode=%d] [Shoko File=%d]", entry.ShokoEpisodeID, entry.ShokoFileID), fmt.Sprintf("[Shoko Episode=%d] [Shoko File=%d]", fake.files[file].episode, file), 1)
		path = filepath.Join(root, path)
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			return ""
		}
		return path
	}
	return ""
}
