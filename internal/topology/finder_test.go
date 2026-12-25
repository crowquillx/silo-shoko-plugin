package topology

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// matches is the rule a file's link is resolved by when Shoko sends no usable
// episode ID, read off every episode in turn.
func matches(snapshot shoko.Snapshot, seriesID int, reference shoko.EpisodeCrossReferenceIDs) []int {
	if reference.ID != nil {
		if _, ok := snapshot.Episodes[*reference.ID]; ok {
			return []int{*reference.ID}
		}
	}
	var found []int
	for _, id := range sortedIDs(snapshot.Episodes) {
		episode := snapshot.Episodes[id]
		if seriesID != 0 && episode.IDs.ParentSeries != seriesID || reference.AniDB == 0 {
			continue
		}
		if episode.IDs.AniDB == reference.AniDB || episode.AniDB != nil && episode.AniDB.ID == reference.AniDB {
			found = append(found, id)
		}
	}
	return found
}

func sortedIDs(episodes map[int]shoko.Episode) []int {
	ids := make([]int, 0, len(episodes))
	for id := range 100 {
		if _, ok := episodes[id]; ok {
			ids = append(ids, id)
		}
	}
	return ids
}

// TestEpisodeIsFoundByTheRule compares the index with a walk over every
// episode, on small libraries where IDs are missing, shared and disagree.
func TestEpisodeIsFoundByTheRule(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	found, ambiguous := 0, 0
	for range 500 {
		snapshot := shoko.Snapshot{Episodes: map[int]shoko.Episode{}}
		for range 12 {
			id := 1 + random.IntN(30)
			episode := shoko.Episode{IDs: shoko.IDs{ID: id, ParentSeries: random.IntN(3), AniDB: random.IntN(8)}}
			if random.IntN(3) > 0 {
				episode.AniDB = &shoko.AnimeMetadata{ID: random.IntN(8)}
			}
			snapshot.Episodes[id] = episode
		}
		find := &finder{snapshot: snapshot}
		for range 40 {
			reference := shoko.EpisodeCrossReferenceIDs{AniDB: random.IntN(8)}
			if random.IntN(2) == 0 {
				id := random.IntN(31)
				reference.ID = &id
			}
			seriesID := random.IntN(3)
			want := matches(snapshot, seriesID, reference)
			_, got, ok := find.episode(seriesID, reference)
			if ok != (len(want) > 0) || ok && got != want[0] {
				t.Fatalf("episode(%d, %+v) = %d, %v, want the first of %v", seriesID, reference, got, ok, want)
			}
			if ok {
				found++
			}
			if len(want) > 1 {
				ambiguous++
			}
		}
	}
	if found == 0 || ambiguous == 0 {
		t.Fatalf("%d links found and %d ambiguous: the test covers nothing", found, ambiguous)
	}
}

// TestGroupYearIsPerGroup checks that a remembered year does not leak between
// groups, or between the series of a group with no complete date.
func TestGroupYearIsPerGroup(t *testing.T) {
	series := func(id int, airDate string) shoko.Series {
		return shoko.Series{IDs: shoko.IDs{ID: id}, AniDB: &shoko.AnimeMetadata{AirDate: airDate}}
	}
	find := &finder{snapshot: shoko.Snapshot{
		Series:      map[int]shoko.Series{1: series(1, "2027"), 2: series(2, "2011-04-01"), 3: series(3, "2009-04-01"), 4: series(4, "2015-01-01"), 5: series(5, "")},
		GroupSeries: map[int][]int{10: {1, 2, 3}, 20: {4}, 30: {5}},
	}}
	for range 2 {
		for _, c := range []struct{ group, main, current, want int }{{10, 1, 2, 2009}, {20, 4, 4, 2015}, {30, 5, 5, 0}, {30, 5, 4, 2015}} {
			group := shoko.Group{IDs: shoko.GroupIDs{MainSeries: c.main}}
			if got := find.groupYear(group, c.group, find.snapshot.Series[c.current]); got != c.want {
				t.Errorf("groupYear(%d, current %d) = %d, want %d", c.group, c.current, got, c.want)
			}
		}
	}
}

// BenchmarkBuildUnread plans a library in which Shoko has matched files to
// anime it has not read from AniDB yet, as during a large import.
func BenchmarkBuildUnread(b *testing.B) {
	for _, unread := range []int{0, 1000} {
		snapshot := shoko.Snapshot{Files: []shoko.File{}, Episodes: map[int]shoko.Episode{}, Series: map[int]shoko.Series{1: {IDs: shoko.IDs{ID: 1}, Name: "Show"}}}
		for id := 1; id <= 10000; id++ {
			episode, seriesID := id, 1
			link := shoko.EpisodeCrossReferenceIDs{ID: &episode, AniDB: id}
			file := shoko.File{ID: id, Locations: []shoko.Location{{ManagedFolderID: 1, IsAccessible: true, RelativePath: fmt.Sprintf("Show/%d.mkv", id)}}}
			if id <= unread {
				link.ID = nil
				file.SeriesIDs = []shoko.FileCrossReference{{EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{link}}}
			} else {
				file.SeriesIDs = []shoko.FileCrossReference{{SeriesID: shoko.SeriesCrossReferenceIDs{ID: &seriesID}, EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{link}}}
				snapshot.Episodes[id] = shoko.Episode{IDs: shoko.IDs{ID: id, ParentSeries: 1, AniDB: id}}
			}
			snapshot.Files = append(snapshot.Files, file)
		}
		b.Run(fmt.Sprint(unread), func(b *testing.B) {
			for b.Loop() {
				if _, err := Build(snapshot, Policy{VFSRoot: "/vfs", ManagedFolderMap: map[int]string{1: "/media"}}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
