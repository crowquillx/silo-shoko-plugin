// Package awkward measures how the plugin's work grows on libraries of
// awkward shape. AWKWARD=1 runs it.
package awkward

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/live"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/topology"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

var words = strings.Fields("Crimson Azure Silent Broken Eternal Hidden Rising Fallen Garden Chronicle Alchemist Railgun Symphony Paradise Horizon Labyrinth Ballad Requiem Voyage Kingdom Academy Detective Pilot Witch Samurai Library")

func title(n int) string {
	return fmt.Sprintf("%s %s no %s %d", words[n%len(words)], words[(n/len(words))%len(words)], words[(n*7+3)%len(words)], n)
}

type shape struct {
	files, series, groups int
	unresolved            int  // files Shoko matched before it read their anime
	undated               bool // no series has a complete air date
	variation, ignored    bool // every file but one an episode
	unlinked              bool // no file has a link
	covers                int  // episodes per file
	locations             int  // locations per file
	sameName              bool
	titleLen              int
}

func ptr(n int) *int { return &n }

// library builds a snapshot as the plugin keeps it: series spread evenly over
// groups and files evenly over series.
func library(o shape) shoko.Snapshot {
	s := shoko.Snapshot{
		ManagedFolders: map[int]shoko.ManagedFolder{1: {ID: 1, Name: "Anime", Path: "/anime"}},
		Groups:         map[int]shoko.Group{}, GroupSeries: map[int][]int{},
		Series: map[int]shoko.Series{}, Episodes: map[int]shoko.Episode{},
	}
	covers, locations := max(o.covers, 1), max(o.locations, 1)
	name := func(n int) string {
		text := title(n)
		if o.sameName {
			text = title(1)
		}
		if o.titleLen > 0 {
			text += strings.Repeat(" Part 2 of the Tale", o.titleLen/19)
		}
		return text
	}
	resolvedSeries := map[int]bool{}
	per := max(1, o.files/o.series)
	for f := 1; f <= o.files; f++ {
		series := min((f-1)/per+1, o.series)
		file := shoko.File{ID: f, Size: int64(700<<20 + f), Updated: time.Unix(1700000000, 0).UTC(), IsVariation: o.variation && f%2 == 0, IsIgnored: o.ignored && f%2 == 0}
		for l := 0; l < locations; l++ {
			file.Locations = append(file.Locations, shoko.Location{ID: f*100 + l, ManagedFolderID: 1, IsAccessible: true, RelativePath: fmt.Sprintf("/%s/copy%d/[Group] %s - %02d [BD 1080p HEVC FLAC][%08X].mkv", title(series), l, title(series), f, f*2654435)})
		}
		if !o.unlinked {
			reference := shoko.FileCrossReference{SeriesID: shoko.SeriesCrossReferenceIDs{ID: ptr(series), AniDB: 10000 + series}}
			// Unresolved files are whole series, as anime Shoko has not read are.
			unread := f > o.files-o.unresolved
			if unread {
				reference.SeriesID.ID = nil
			} else {
				resolvedSeries[series] = true
			}
			for c := 0; c < covers; c++ {
				id := 200000 + f*covers + c
				if o.variation && f%2 == 0 {
					id = 200000 + (f-1)*covers + c
				}
				link := shoko.EpisodeCrossReferenceIDs{ID: ptr(id), AniDB: id + 5000000}
				if unread {
					link.ID = nil
				} else {
					s.Episodes[id] = shoko.Episode{IDs: shoko.IDs{ID: id, ParentSeries: series, AniDB: id + 5000000}, AniDB: &shoko.AnimeMetadata{ID: id + 5000000, Type: "Normal", EpisodeNumber: (f-1)%per*covers + c + 1}}
				}
				reference.EpisodeIDs = append(reference.EpisodeIDs, link)
			}
			file.SeriesIDs = []shoko.FileCrossReference{reference}
		}
		s.Files = append(s.Files, file)
	}
	perGroup := max(1, o.series/o.groups)
	for id := 1; id <= o.series; id++ {
		if o.unresolved > 0 && !resolvedSeries[id] {
			continue
		}
		group := min((id-1)/perGroup+1, o.groups)
		if _, ok := s.Groups[group]; !ok {
			s.Groups[group] = shoko.Group{IDs: shoko.GroupIDs{ID: group, MainSeries: id, TopLevelGroup: group}, Name: name(id)}
		}
		s.GroupSeries[group] = append(s.GroupSeries[group], id)
		air := fmt.Sprintf("%d-04-07", 1995+id%30)
		if o.undated {
			air = "2027"
		}
		s.Series[id] = shoko.Series{IDs: shoko.IDs{ID: id, ParentGroup: group, TopLevelGroup: group, AniDB: 10000 + id}, Name: name(id),
			AniDB: &shoko.AnimeMetadata{ID: 10000 + id, Type: "TV", AirDate: air, Title: name(id), Titles: []shoko.Title{{Name: name(id) + ": Hen", Type: "Main"}}}}
	}
	return s
}

func buildPlan(t *testing.T, s shoko.Snapshot) topology.Plan {
	t.Helper()
	plan, err := topology.Build(s, topology.Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/anime"}})
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func median(n int, fn func()) time.Duration {
	var walls []time.Duration
	for range n {
		runtime.GC()
		start := time.Now()
		fn()
		walls = append(walls, time.Since(start))
		if walls[0] > 5*time.Second {
			break
		}
	}
	sort.Slice(walls, func(i, j int) bool { return walls[i] < walls[j] })
	return walls[len(walls)/2]
}

// report prints the times at 1x, 4x and 16x and how each compares with a
// linear growth from the first.
func report(name string, times [3]time.Duration) {
	fmt.Printf("%-34s %9.2f %9.2f %9.2f ms   16x/1x=%6.1f\n", name, ms(times[0]), ms(times[1]), ms(times[2]), float64(times[2])/float64(times[0]))
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func enabled(t *testing.T) {
	if os.Getenv("AWKWARD") == "" {
		t.Skip("AWKWARD is not set")
	}
}

func TestBuildShapes(t *testing.T) {
	enabled(t)
	for _, c := range []struct {
		name string
		at   func(k int) shape
	}{
		{"typical", func(k int) shape { return shape{files: 2500 * k, series: 200 * k, groups: 150 * k} }},
		{"unread anime: tenth of files", func(k int) shape {
			return shape{files: 2500 * k, series: 200 * k, groups: 150 * k, unresolved: 250 * k}
		}},
		{"unread anime: half of files", func(k int) shape {
			return shape{files: 625 * k, series: 50 * k, groups: 40 * k, unresolved: 312 * k}
		}},
		{"half variations", func(k int) shape { return shape{files: 2500 * k, series: 200 * k, groups: 150 * k, variation: true} }},
		{"half ignored", func(k int) shape { return shape{files: 2500 * k, series: 200 * k, groups: 150 * k, ignored: true} }},
		{"no file linked", func(k int) shape { return shape{files: 2500 * k, series: 200 * k, groups: 150 * k, unlinked: true} }},
		{"one group 31/125/500 series", func(k int) shape { return shape{files: 31 * k * 12, series: 31 * k, groups: 1} }},
		{"same, no complete air date", func(k int) shape { return shape{files: 31 * k * 12, series: 31 * k, groups: 1, undated: true} }},
		{"one series 125/500/2000 eps", func(k int) shape { return shape{files: 125 * k, series: 1, groups: 1} }},
		{"file covers 4/16/64 episodes", func(k int) shape { return shape{files: 1000, series: 100, groups: 100, covers: 4 * k} }},
		{"2/8/32 locations per file", func(k int) shape { return shape{files: 5000, series: 400, groups: 300, locations: 2 * k} }},
		{"every name the same", func(k int) shape { return shape{files: 2500 * k, series: 200 * k, groups: 150 * k, sameName: true} }},
		{"titles of 250/1000/4000 bytes", func(k int) shape { return shape{files: 2500, series: 200, groups: 150, titleLen: 250 * k} }},
	} {
		var times [3]time.Duration
		for i, k := range []int{1, 4, 16} {
			s := library(c.at(k))
			times[i] = median(5, func() { buildPlan(t, s) })
		}
		report("Build: "+c.name, times)
	}
}

func TestSeasonTitleShapes(t *testing.T) {
	enabled(t)
	for _, same := range []bool{false, true} {
		var times [3]time.Duration
		for i, k := range []int{1, 4, 16} {
			s := library(shape{files: 31 * k, series: 31 * k, groups: 1, sameName: same})
			var members []shoko.Series
			for _, id := range s.GroupSeries[1] {
				members = append(members, s.Series[id])
			}
			times[i] = median(9, func() { topology.SeasonTitles(s.Groups[1].Name, 1, members) })
		}
		report(fmt.Sprintf("SeasonTitles 31/125/500 same=%v", same), times)
	}
}

func TestMergeShapes(t *testing.T) {
	enabled(t)
	for _, c := range []struct {
		name string
		one  func(i int) live.Batch
	}{
		{"file events", func(i int) live.Batch { b := live.Batch{}; b.VFS.Files = []int{i + 1}; return b }},
		{"file events, falling IDs", func(i int) live.Batch { b := live.Batch{}; b.VFS.Files = []int{1000000 - i}; return b }},
		{"episode metadata events", func(i int) live.Batch {
			b := live.Batch{}
			b.VFS.Series, b.Refresh.Series, b.Refresh.Episodes = []int{i/12 + 1}, []int{i/12 + 1}, []int{i + 1}
			return b
		}},
	} {
		var times [3]time.Duration
		for i, k := range []int{1, 4, 16} {
			times[i] = median(3, func() {
				var pending live.Batch
				for n := range 6250 * k {
					pending.Merge(c.one(n))
				}
			})
		}
		report("Merge 6k/25k/100k "+c.name, times)
	}
}

func reconciler(t *testing.T, media, root string) *vfs.Reconciler {
	t.Helper()
	r, err := vfs.NewReconciler(vfs.Config{Root: root, AllowedSourceRoots: []string{media}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.EnsureRoot(); err != nil {
		t.Fatal(err)
	}
	return r
}

// TestVFSShapes times a live update of one link, by TrustUnchanged, in
// libraries of awkward shape, with the journal it leaves.
func TestVFSShapes(t *testing.T) {
	enabled(t)
	ctx := context.Background()
	for _, c := range []struct {
		name string
		at   func(k int) shape
	}{
		{"typical", func(k int) shape { return shape{files: 1000 * k, series: 80 * k, groups: 60 * k} }},
		{"one series", func(k int) shape { return shape{files: 125 * k, series: 1, groups: 1} }},
		{"one group", func(k int) shape { return shape{files: 31 * k * 12, series: 31 * k, groups: 1} }},
	} {
		var first, one, poll, again [3]time.Duration
		for i, k := range []int{1, 4, 16} {
			dir := t.TempDir()
			media := filepath.Join(dir, "media")
			_ = os.Mkdir(media, 0o755)
			s := library(c.at(k))
			plan, err := topology.Build(s, topology.Policy{VFSRoot: filepath.Join(dir, "vfs"), ManagedFolderMap: map[int]string{1: media}})
			if err != nil {
				t.Fatal(err)
			}
			r := reconciler(t, media, filepath.Join(dir, "vfs"))
			apply := func(plan topology.Plan, trust bool) {
				if err := r.WithExclusive(ctx, func(locked *vfs.Reconciler) error {
					_, err := locked.ReconcileLockedWith(ctx, plan, false, vfs.ReconcileOptions{TrustUnchanged: trust})
					return err
				}); err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			apply(plan, false)
			first[i] = time.Since(start)
			again[i] = median(3, func() { apply(plan, false) })
			n := 0
			one[i] = median(5, func() {
				n++
				changed := plan
				changed.Entries = append([]topology.Entry(nil), plan.Entries...)
				changed.Entries[0].TargetPath += fmt.Sprint(n)
				apply(changed, true)
			})
			poll[i] = median(5, func() {
				if _, _, err := r.PollChanges(ctx, "0"); err != nil {
					t.Fatal(err)
				}
			})
		}
		report("VFS first build: "+c.name, first)
		report("VFS full, no change: "+c.name, again)
		report("VFS one link: "+c.name, one)
		report("VFS poll all: "+c.name, poll)
	}
}

// TestThemeShapes times theme syncs: many shows with a theme each, and one
// show with many themes.
func TestThemeShapes(t *testing.T) {
	enabled(t)
	ctx := context.Background()
	for _, many := range []bool{true, false} {
		var first, again, one [3]time.Duration
		for i, k := range []int{1, 4, 16} {
			dir := t.TempDir()
			media, root := filepath.Join(dir, "media"), filepath.Join(dir, "vfs")
			shows, themes := 1, 125*k
			if many {
				shows, themes = 125*k, 3
			}
			var pairs []topology.ThemePair
			for show := range shows {
				name := title(show)
				folder := filepath.Join(media, name, "theme-music")
				if err := os.MkdirAll(folder, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Join(root, name), 0o755); err != nil {
					t.Fatal(err)
				}
				for theme := range themes {
					if err := os.WriteFile(filepath.Join(folder, fmt.Sprintf("OP%d.mp3", theme)), []byte(name), 0o644); err != nil {
						t.Fatal(err)
					}
				}
				pairs = append(pairs, topology.ThemePair{VFSDir: name, SourceDir: filepath.Join(media, name)})
			}
			r := reconciler(t, media, root)
			sync := func(only map[string]bool) {
				if err := r.WithExclusive(ctx, func(locked *vfs.Reconciler) error {
					_, err := locked.SyncThemesLockedIn(ctx, &pairs, only)
					return err
				}); err != nil {
					t.Fatal(err)
				}
			}
			first[i] = median(1, func() { sync(nil) })
			again[i] = median(3, func() { sync(nil) })
			one[i] = median(3, func() { sync(map[string]bool{title(0): true}) })
		}
		report(fmt.Sprintf("Themes first, many shows=%v", many), first)
		report(fmt.Sprintf("Themes again, many shows=%v", many), again)
		report(fmt.Sprintf("Themes one show, many shows=%v", many), one)
	}
}

// TestJournalShapes times one appended path and a poll with a journal of
// 10k, 40k and 160k recent entries, and with entries due to be trimmed.
func TestJournalShapes(t *testing.T) {
	enabled(t)
	ctx := context.Background()
	for _, old := range []bool{false, true} {
		var load, appended, poll [3]time.Duration
		for i, k := range []int{1, 4, 16} {
			dir := t.TempDir()
			media, root := filepath.Join(dir, "media"), filepath.Join(dir, "vfs")
			_ = os.MkdirAll(media, 0o755)
			_ = os.MkdirAll(root, 0o755)
			var data strings.Builder
			now := time.Now().UTC()
			total := 10000 * k
			for n := 1; n <= total; n++ {
				at := now.Add(-time.Minute)
				if old && n < total/10 {
					at = now.Add(-73 * time.Hour)
				}
				fmt.Fprintf(&data, "{\"version\":1,\"sequence\":%d,\"path\":%q,\"reconciled_at\":%q}\n", n, filepath.Join(root, title(n/12), "Season 01", fmt.Sprintf("%s - S01E%02d [Shoko Group=1] [Shoko Series=%d] [AniDB Anime=1] [Shoko Episode=%d] [Shoko File=%d].mkv", title(n/12), n%12, n/12, n, n)), at.Format(time.RFC3339Nano))
			}
			if err := os.WriteFile(vfs.ChangeJournalPath(root), []byte(data.String()), 0o600); err != nil {
				t.Fatal(err)
			}
			r := reconciler(t, media, root)
			marker := fmt.Sprint(total)
			load[i] = median(1, func() {
				if _, _, err := r.PollChanges(ctx, marker); err != nil {
					t.Fatal(err)
				}
			})
			poll[i] = median(9, func() { _, _, _ = r.PollChanges(ctx, marker) })
			n := 0
			appended[i] = median(5, func() {
				n++
				plan := topology.Plan{Entries: []topology.Entry{{StableKey: "a", LogicalPath: fmt.Sprintf("Show/Season 01/%d.mkv", n), TargetPath: filepath.Join(media, "a.mkv")}}}
				if err := r.WithExclusive(ctx, func(locked *vfs.Reconciler) error {
					_, err := locked.ReconcileLockedWith(ctx, plan, false, vfs.ReconcileOptions{TrustUnchanged: true})
					return err
				}); err != nil {
					t.Fatal(err)
				}
			})
		}
		report(fmt.Sprintf("Journal load 10k/40k/160k old=%v", old), load)
		report(fmt.Sprintf("Journal poll, old=%v", old), poll)
		report(fmt.Sprintf("Journal append, old=%v", old), appended)
	}
}
