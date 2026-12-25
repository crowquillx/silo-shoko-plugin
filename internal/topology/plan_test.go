package topology

import (
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

func TestBuildCreatesStableLogicalEpisodeEntry(t *testing.T) {
	episodeID := 42
	snapshot := shoko.Snapshot{
		Files: []shoko.File{{
			ID:        9,
			Locations: []shoko.Location{{ManagedFolderID: 1, RelativePath: "Show/Episode.mkv", IsAccessible: true}},
			SeriesIDs: []shoko.FileCrossReference{{SeriesID: shoko.SeriesCrossReferenceIDs{ID: intPtr(7)}, EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{{ID: &episodeID}}}},
		}},
		Series:   map[int]shoko.Series{7: {IDs: shoko.IDs{ID: 7}, Name: "My Show", AniDB: &shoko.AnimeMetadata{AirDate: "2014-07-06"}}},
		Episodes: map[int]shoko.Episode{42: {IDs: shoko.IDs{ID: 42, ParentSeries: 7}, Name: "Episode one", AniDB: &shoko.AnimeMetadata{Type: "Episode", EpisodeNumber: 1}}},
	}
	plan, err := Build(snapshot, Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/anime"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Entries) != 1 {
		t.Fatalf("entries = %#v", plan.Entries)
	}
	entry := plan.Entries[0]
	if !strings.HasPrefix(entry.LogicalPath, filepath.Join("My Show (2014)", "Season 01")+string(filepath.Separator)) ||
		!strings.Contains(entry.LogicalPath, "S01E01") || !strings.Contains(entry.LogicalPath, "Shoko Episode=42") {
		t.Fatalf("logical path = %q", entry.LogicalPath)
	}
	if entry.TargetPath != filepath.Join("/media/anime", "Show", "Episode.mkv") {
		t.Fatalf("target path = %q", entry.TargetPath)
	}
}

func TestBuildKeepsMultipleEpisodeBindings(t *testing.T) {
	first, second := 42, 43
	snapshot := shoko.Snapshot{
		Files: []shoko.File{{
			ID:        9,
			Locations: []shoko.Location{{ManagedFolderID: 1, RelativePath: "Show/Episode.mkv", IsAccessible: true}},
			SeriesIDs: []shoko.FileCrossReference{{SeriesID: shoko.SeriesCrossReferenceIDs{ID: intPtr(7)}, EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{{ID: &first}, {ID: &second}}}},
		}},
		Series: map[int]shoko.Series{7: {IDs: shoko.IDs{ID: 7}, Name: "My Show"}},
		Episodes: map[int]shoko.Episode{
			42: {IDs: shoko.IDs{ID: 42, ParentSeries: 7}, AniDB: &shoko.AnimeMetadata{Type: "Episode", EpisodeNumber: 1}},
			43: {IDs: shoko.IDs{ID: 43, ParentSeries: 7}, AniDB: &shoko.AnimeMetadata{Type: "Episode", EpisodeNumber: 2}},
		},
	}
	plan, err := Build(snapshot, Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/anime"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Entries) != 2 || plan.Entries[0].TargetPath != plan.Entries[1].TargetPath {
		t.Fatalf("multiple binding plan = %#v", plan.Entries)
	}
}

func TestBuildKeepsVariationsOnlyForEpisodesWithoutAnotherFile(t *testing.T) {
	file := func(id int, variation bool, episodes ...int) shoko.File {
		references := make([]shoko.EpisodeCrossReferenceIDs, 0, len(episodes))
		for _, episode := range episodes {
			references = append(references, shoko.EpisodeCrossReferenceIDs{ID: intPtr(episode)})
		}
		return shoko.File{
			ID:          id,
			IsVariation: variation,
			Locations:   []shoko.Location{{ManagedFolderID: 1, RelativePath: fmt.Sprintf("Show/%d.mkv", id), IsAccessible: true}},
			SeriesIDs:   []shoko.FileCrossReference{{SeriesID: shoko.SeriesCrossReferenceIDs{ID: intPtr(7)}, EpisodeIDs: references}},
		}
	}
	episodes := map[int]shoko.Episode{}
	for number := 1; number <= 3; number++ {
		episodes[40+number] = shoko.Episode{IDs: shoko.IDs{ID: 40 + number, ParentSeries: 7}, AniDB: &shoko.AnimeMetadata{Type: "Episode", EpisodeNumber: number}}
	}
	snapshot := shoko.Snapshot{
		Files: []shoko.File{
			// Listed first, so the order of files does not decide.
			file(2, true, 41),     // another version of episode 41
			file(1, false, 41),    // episode 41's own file
			file(3, true, 42),     // two parts of episode 42, both
			file(4, true, 42),     // marked as variations
			file(5, true, 41, 43), // covers 41 again, and 43, which has no other file
		},
		Series:   map[int]shoko.Series{7: {IDs: shoko.IDs{ID: 7}, Name: "My Show"}},
		Episodes: episodes,
	}
	links := func(policy Policy) []string {
		plan, err := Build(snapshot, policy)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]string, 0, len(plan.Entries))
		for _, entry := range plan.Entries {
			got = append(got, fmt.Sprintf("%d:%d", entry.ShokoFileID, entry.ShokoEpisodeID))
		}
		sort.Strings(got)
		return got
	}
	policy := Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/anime"}}
	if got, want := links(policy), []string{"1:41", "3:42", "4:42", "5:43"}; !slices.Equal(got, want) {
		t.Fatalf("links = %v, want %v", got, want)
	}
	policy.IncludeVariations = true
	if got, want := links(policy), []string{"1:41", "2:41", "3:42", "4:42", "5:41", "5:43"}; !slices.Equal(got, want) {
		t.Fatalf("links with variations = %v, want %v", got, want)
	}
}

func TestBuildRejectsTraversalLocation(t *testing.T) {
	episodeID := 42
	snapshot := shoko.Snapshot{
		Files: []shoko.File{{
			ID:        9,
			Locations: []shoko.Location{{ManagedFolderID: 1, RelativePath: "../outside.mkv", IsAccessible: true}},
			SeriesIDs: []shoko.FileCrossReference{{SeriesID: shoko.SeriesCrossReferenceIDs{ID: intPtr(7)}, EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{{ID: &episodeID}}}},
		}},
		Series:   map[int]shoko.Series{7: {IDs: shoko.IDs{ID: 7}, Name: "My Show"}},
		Episodes: map[int]shoko.Episode{42: {IDs: shoko.IDs{ID: 42, ParentSeries: 7}, AniDB: &shoko.AnimeMetadata{Type: "Episode", EpisodeNumber: 1}}},
	}
	plan, err := Build(snapshot, Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/anime"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Entries) != 0 || len(plan.Diagnostics) != 1 || plan.Diagnostics[0].Severity != "error" {
		t.Fatalf("plan = %#v", plan)
	}
}

func intPtr(value int) *int { return &value }

func singleFileSnapshot(relative, seriesName string) shoko.Snapshot {
	episodeID := 42
	return shoko.Snapshot{
		Files: []shoko.File{{
			ID:        9,
			Locations: []shoko.Location{{ManagedFolderID: 1, RelativePath: relative, IsAccessible: true}},
			SeriesIDs: []shoko.FileCrossReference{{SeriesID: shoko.SeriesCrossReferenceIDs{ID: intPtr(7)}, EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{{ID: &episodeID}}}},
		}},
		Series:   map[int]shoko.Series{7: {IDs: shoko.IDs{ID: 7}, Name: seriesName, AniDB: &shoko.AnimeMetadata{Type: "TV"}}},
		Episodes: map[int]shoko.Episode{42: {IDs: shoko.IDs{ID: 42, ParentSeries: 7}, AniDB: &shoko.AnimeMetadata{Type: "Episode", EpisodeNumber: 1}}},
	}
}

func buildSingle(t *testing.T, relative, seriesName string) Entry {
	t.Helper()
	plan, err := Build(singleFileSnapshot(relative, seriesName), Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/anime"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Entries) != 1 {
		t.Fatalf("plan = %#v", plan)
	}
	return plan.Entries[0]
}

func TestBuildAcceptsLeadingSlashFromDailyServers(t *testing.T) {
	for _, relative := range []string{"/Show/ep.mkv", "Show/ep.mkv", `\Show\ep.mkv`, `Show\ep.mkv`} {
		if got := buildSingle(t, relative, "Show").TargetPath; got != "/media/anime/Show/ep.mkv" {
			t.Errorf("target for %q = %q", relative, got)
		}
	}
	for _, relative := range []string{"/../outside.mkv", "//../../outside.mkv", "", "/"} {
		plan, err := Build(singleFileSnapshot(relative, "Show"), Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/anime"}})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Entries) != 0 {
			t.Errorf("path %q escaped: %#v", relative, plan.Entries)
		}
	}
}

func TestBuildKeepsNamesWithinFilesystemLimits(t *testing.T) {
	for _, title := range []string{strings.Repeat("a", 400), strings.Repeat("の", 200)} {
		entry := buildSingle(t, "Show/ep.mkv", title)
		for _, segment := range strings.Split(entry.LogicalPath, string(filepath.Separator)) {
			if len(segment) > 255 {
				t.Errorf("segment is %d bytes: %q", len(segment), segment)
			}
			if !utf8.ValidString(segment) {
				t.Errorf("segment was cut inside a character: %q", segment)
			}
		}
		if !strings.Contains(entry.LogicalPath, "[Shoko Episode=42]") || !strings.HasSuffix(entry.LogicalPath, ".mkv") {
			t.Errorf("identity lost: %q", entry.LogicalPath)
		}
	}
}

func TestBuildDoesNotHideDotPrefixedTitles(t *testing.T) {
	entry := buildSingle(t, "Show/ep.mkv", ".hack//Sign")
	for _, segment := range strings.Split(entry.LogicalPath, string(filepath.Separator)) {
		if strings.HasPrefix(segment, ".") {
			t.Errorf("segment %q would be skipped by Silo's scanner", segment)
		}
	}
	if !strings.HasPrefix(entry.LogicalPath, "hack__Sign") {
		t.Errorf("path = %q", entry.LogicalPath)
	}
}

func TestBuildStripsPartTokensFromLinkNames(t *testing.T) {
	entry := buildSingle(t, "Show/ep.mkv", "Mushoku Tensei Part 2")
	name := filepath.Base(entry.LogicalPath)
	if !strings.HasPrefix(name, "Mushoku Tensei - S01E01 ") {
		t.Errorf("name = %q", name)
	}
	// The folder keeps the real title, since that is what Silo displays.
	if !strings.HasPrefix(entry.LogicalPath, "Mushoku Tensei Part 2"+string(filepath.Separator)) {
		t.Errorf("path = %q", entry.LogicalPath)
	}
}

func TestEpisodeNumbersKeepUngroupedTypesApart(t *testing.T) {
	seen := map[int]string{}
	for _, kind := range []string{"Special", "Credits", "Trailer", "Parody", "Other"} {
		season, number := EpisodeNumbers(shoko.Episode{AniDB: &shoko.AnimeMetadata{Type: kind, EpisodeNumber: 1}})
		if season != 0 {
			t.Fatalf("%s season = %d", kind, season)
		}
		if previous, duplicate := seen[number]; duplicate {
			t.Fatalf("%s and %s both use S00E%d", kind, previous, number)
		}
		seen[number] = kind
	}
}

func TestBuildNumbersGroupSeasonsInShokoOrder(t *testing.T) {
	firstEpisodeID, secondEpisodeID := 1001, 1002
	snapshot := shoko.Snapshot{
		Files: []shoko.File{
			{
				ID:        11,
				Locations: []shoko.Location{{ManagedFolderID: 1, RelativePath: "first.mkv", IsAccessible: true}},
				SeriesIDs: []shoko.FileCrossReference{{SeriesID: shoko.SeriesCrossReferenceIDs{ID: intPtr(101)}, EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{{ID: &firstEpisodeID}}}},
			},
			{
				ID:        12,
				Locations: []shoko.Location{{ManagedFolderID: 1, RelativePath: "second.mkv", IsAccessible: true}},
				SeriesIDs: []shoko.FileCrossReference{{SeriesID: shoko.SeriesCrossReferenceIDs{ID: intPtr(102)}, EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{{ID: &secondEpisodeID}}}},
			},
		},
		Groups: map[int]shoko.Group{
			50: {IDs: shoko.GroupIDs{ID: 50, MainSeries: 101}, Name: "Monogatari"},
		},
		GroupSeries: map[int][]int{50: {101, 102}},
		Series: map[int]shoko.Series{
			101: {IDs: shoko.IDs{ID: 101}, Name: "Bakemonogatari", AniDB: &shoko.AnimeMetadata{Type: "TV", AirDate: "2009-07-03"}},
			102: {IDs: shoko.IDs{ID: 102}, Name: "Nisemonogatari", AniDB: &shoko.AnimeMetadata{Type: "TV", AirDate: "2012-01-08"}},
		},
		Episodes: map[int]shoko.Episode{
			1001: {IDs: shoko.IDs{ID: 1001, ParentSeries: 101}, AniDB: &shoko.AnimeMetadata{Type: "Episode", EpisodeNumber: 1}},
			1002: {IDs: shoko.IDs{ID: 1002, ParentSeries: 102}, AniDB: &shoko.AnimeMetadata{Type: "Episode", EpisodeNumber: 1}},
		},
	}
	plan, err := Build(snapshot, Policy{ManagedFolderMap: map[int]string{1: "/media/anime"}, VFSRoot: "/vfs"})
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		seriesID int
		season   int
	}{
		{seriesID: 101, season: 1},
		{seriesID: 102, season: 2},
	}
	for _, test := range tests {
		var entry Entry
		found := false
		for _, candidate := range plan.Entries {
			if candidate.ShokoSeriesID == test.seriesID {
				entry, found = candidate, true
				break
			}
		}
		if !found || entry.ShokoGroupID != 50 || entry.SeasonNumber != test.season {
			t.Fatalf("series %d entry = %#v", test.seriesID, entry)
		}
		if !strings.Contains(entry.LogicalPath, filepath.Join("Monogatari (2009)", fmt.Sprintf("Season %02d", test.season))) ||
			!strings.Contains(entry.LogicalPath, "[Shoko Group=50]") {
			t.Fatalf("series %d grouped path = %q", test.seriesID, entry.LogicalPath)
		}
	}
}

func TestChooseLocationPrefersTheFileItselfOverItsLinks(t *testing.T) {
	roots := map[int]string{1: "/media/a", 2: "/media/b"}
	choose := func(locations ...shoko.Location) int {
		t.Helper()
		location, ok, _ := chooseLocation(shoko.File{ID: 9, Locations: locations}, roots)
		if !ok {
			t.Fatal("no location chosen")
		}
		return location.ID
	}

	// A stable server sends no file groups: the first accessible location.
	if got := choose(
		shoko.Location{ID: 1, ManagedFolderID: 3, IsAccessible: true},
		shoko.Location{ID: 2, ManagedFolderID: 1},
		shoko.Location{ID: 3, ManagedFolderID: 2, IsAccessible: true},
		shoko.Location{ID: 4, ManagedFolderID: 1, IsAccessible: true},
	); got != 3 {
		t.Fatalf("stable server's locations: chose %d, want 3", got)
	}
	// A symbolic link listed first loses to the file it leads to.
	if got := choose(
		shoko.Location{ID: 5, ManagedFolderID: 1, IsAccessible: true, IsSymbolicLink: true, PrimaryID: 6, IsPreferredGroup: true},
		shoko.Location{ID: 6, ManagedFolderID: 2, IsAccessible: true, PrimaryID: 6, IsPreferredGroup: true},
	); got != 6 {
		t.Fatalf("symbolic link and its file: chose %d, want 6", got)
	}
	// A kept group wins over a duplicate, and a group's primary over its hard
	// links.
	if got := choose(
		shoko.Location{ID: 7, ManagedFolderID: 1, IsAccessible: true, PrimaryID: 7},
		shoko.Location{ID: 8, ManagedFolderID: 1, IsAccessible: true, PrimaryID: 9, IsPreferredGroup: true},
		shoko.Location{ID: 9, ManagedFolderID: 2, IsAccessible: true, PrimaryID: 9, IsPreferredGroup: true},
	); got != 9 {
		t.Fatalf("duplicate and hard-linked group: chose %d, want 9", got)
	}
	// An accessible link still wins over the inaccessible file.
	if got := choose(
		shoko.Location{ID: 10, ManagedFolderID: 1, PrimaryID: 10, IsPreferredGroup: true},
		shoko.Location{ID: 11, ManagedFolderID: 2, IsAccessible: true, IsSymbolicLink: true, PrimaryID: 10, IsPreferredGroup: true},
	); got != 11 {
		t.Fatalf("inaccessible file and accessible link: chose %d, want 11", got)
	}
}

// A file Shoko links only to sources other than AniDB has no series to go
// under, so the plan says why it is left out instead of dropping it silently.
func TestBuildReportsAFileLinkedOnlyToOtherSources(t *testing.T) {
	snapshot := shoko.Snapshot{
		Files: []shoko.File{
			{
				ID:                      9,
				Locations:               []shoko.Location{{ManagedFolderID: 1, RelativePath: "Show/Episode.mkv", IsAccessible: true}},
				MetadataCrossReferences: []shoko.MetadataCrossReference{{IDs: []string{"tmdb://episode/12"}}},
			},
			{
				// Unrecognized files are common and stay quiet.
				ID:        10,
				Locations: []shoko.Location{{ManagedFolderID: 1, RelativePath: "Show/Unknown.mkv", IsAccessible: true}},
			},
		},
	}
	plan, err := Build(snapshot, Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/anime"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Entries) != 0 {
		t.Fatalf("entries = %#v", plan.Entries)
	}
	want := []Diagnostic{{FileID: 9, Message: linkedOnlyElsewhereMessage, Severity: "warning"}}
	if !slices.Equal(plan.Diagnostics, want) {
		t.Fatalf("diagnostics = %#v", plan.Diagnostics)
	}
}

func TestBuildReportsAnInaccessibleTarget(t *testing.T) {
	episodeID, seriesID := 42, 7
	locations := []shoko.Location{{ManagedFolderID: 1, RelativePath: "Show/Episode.mkv"}}
	snapshot := shoko.Snapshot{
		Files: []shoko.File{
			{ID: 9, Locations: locations, SeriesIDs: []shoko.FileCrossReference{{
				SeriesID:   shoko.SeriesCrossReferenceIDs{ID: &seriesID},
				EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{{ID: &episodeID}},
			}}},
			// A file without a link has no target to report.
			{ID: 10, Locations: locations},
		},
		Series:   map[int]shoko.Series{7: {Name: "Show"}},
		Episodes: map[int]shoko.Episode{42: {IDs: shoko.IDs{ID: 42, ParentSeries: 7}, AniDB: &shoko.AnimeMetadata{Type: "Episode", EpisodeNumber: 1}}},
	}
	plan, err := Build(snapshot, Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media/anime"}})
	if err != nil {
		t.Fatal(err)
	}
	want := []Diagnostic{{FileID: 9, Message: "using an inaccessible Shoko location as a planned target", Severity: "warning"}}
	if len(plan.Entries) != 1 || !slices.Equal(plan.Diagnostics, want) {
		t.Fatalf("entries = %d, diagnostics = %#v", len(plan.Entries), plan.Diagnostics)
	}
}
