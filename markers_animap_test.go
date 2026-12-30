package main

import (
	"context"
	"os"
	"slices"
	"testing"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/animap"
	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/topology"
)

// animapView is a committed VFS of two groups. Group 1 holds AniDB anime 100,
// the fixture's TV series, and the movie AniDB 102; group 2 holds AniDB 99,
// which animap does not know. Each file's size is 1000 plus its ID.
func animapView() *reconcile.View {
	type binding struct {
		file, series, season, number int
		kind                         string
		anidbNumber                  int
		tmdbEpisode                  int
	}
	bindings := []binding{
		{1, 10, 1, 1, "Normal", 1, 4242},       // lands on S1E1
		{2, 10, 0, 2, "Special", 2, 0},         // lands on another series
		{3, 10, 1, 3, "Normal", 3, 1183965},    // a double episode
		{4, 11, 1, 1, "Normal", 1, 1183965},    // an anime animap does not know
		{5, 10, 0, 401, "Credits", 1, 1183965}, // lands nowhere
		{6, 10, 1, 4, "Normal", 4, 0},          // rests on a default
		{7, 12, 2, 1, "Normal", 1, 0},          // a movie
		{8, 10, 0, 1, "Special", 1, 0},         // a special in season 0
		{9, 10, 1, 5, "Normal", 4, 1183965},    // rests on a default, with a TMDB link
	}
	view := &reconcile.View{Snapshot: shoko.Snapshot{
		Series: map[int]shoko.Series{
			10: {IDs: shoko.IDs{ID: 10, AniDB: 100}, AniDB: &shoko.AnimeMetadata{Type: "TV"}},
			11: {IDs: shoko.IDs{ID: 11, AniDB: 99}, AniDB: &shoko.AnimeMetadata{Type: "TV"}},
			12: {IDs: shoko.IDs{ID: 12, AniDB: 102}, AniDB: &shoko.AnimeMetadata{Type: "Movie"}},
		},
		Episodes: map[int]shoko.Episode{},
	}}
	for _, b := range bindings {
		episodeID := 100 + b.file
		episode := shoko.Episode{
			IDs:   shoko.IDs{ID: episodeID, ParentSeries: b.series},
			AniDB: &shoko.AnimeMetadata{Type: b.kind, EpisodeNumber: b.anidbNumber},
		}
		if b.tmdbEpisode != 0 {
			episode.IDs.TMDB.Episode = []int{b.tmdbEpisode}
		}
		view.Snapshot.Episodes[episodeID] = episode
		view.Snapshot.Files = append(view.Snapshot.Files, shoko.File{ID: b.file, Size: int64(1000 + b.file)})
		group := 1
		if b.series == 11 {
			group = 2
		}
		view.Plan.Entries = append(view.Plan.Entries, topology.Entry{
			ShokoFileID: b.file, ShokoGroupID: group, ShokoSeriesID: b.series,
			ShokoEpisodeID: episodeID, SeasonNumber: b.season, EpisodeNumber: b.number,
		})
	}
	return view
}

func animapFixtureIndex(t *testing.T) *animap.Index {
	t.Helper()
	f, err := os.Open("internal/animap/testdata/animap.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	index, err := animap.Parse(f)
	if err != nil {
		t.Fatal(err)
	}
	return index
}

func newAnimapMarkerFixture(t *testing.T) *markerFixture {
	t.Helper()
	f := newMarkerFixture(t)
	syncer := &animap.Syncer{}
	syncer.Install(animapFixtureIndex(t), "test")
	f.server.runtime.animap = syncer
	view := animapView()
	f.server.view = func() (*reconcile.View, error) { return view, nil }
	return f
}

// vfsEpisode is a Shoko VFS episode as Silo describes it, with the size of
// its file.
func vfsEpisode(season, number int, size int64, tmdbEpisode string) *pluginv1.FetchMarkersRequest {
	request := shokoEpisode(tmdbEpisode)
	request.SeasonNumber, request.EpisodeNumber, request.FileSize = int32(season), int32(number), size
	return request
}

func TestFetchMarkersPrefersAnimap(t *testing.T) {
	for _, test := range []struct {
		name      string
		request   *pluginv1.FetchMarkersRequest
		want      string // "" for no lookup
		algorithm string
		shoko     int
	}{
		{"regular episode", vfsEpisode(1, 1, 1001, ""), "details=true&duration_ms=1420000&episode=1&season=1&tvdb_id=5000", animapMarkerAlgorithm, 0},
		{"special in season 0", vfsEpisode(0, 1, 1008, ""), "details=true&duration_ms=1420000&episode=3&season=0&tvdb_id=5000", animapMarkerAlgorithm, 0},
		{"special on another series", vfsEpisode(0, 2, 1002, ""), "details=true&duration_ms=1420000&episode=7&season=0&tvdb_id=6000", animapMarkerAlgorithm, 0},
		{"animap wins over Shoko's TMDB link", vfsEpisode(1, 1, 1001, "1183965"), "details=true&duration_ms=1420000&episode=1&season=1&tvdb_id=5000", animapMarkerAlgorithm, 0},
		{"no size, found by Shoko's TMDB link", vfsEpisode(1, 1, 0, "4242"), "details=true&duration_ms=1420000&episode=1&season=1&tvdb_id=5000", animapMarkerAlgorithm, 0},
		{"double episode falls back to Shoko", vfsEpisode(1, 3, 1003, "1183965"), "details=true&duration_ms=1420000&episode=27&season=2&tmdb_id=45790", markerAlgorithm, 1},
		{"unknown anime is asked for by AniDB ID", vfsEpisode(1, 1, 1004, "1183965"), "anidb_id=99&details=true&duration_ms=1420000&episode=1", anidbMarkerAlgorithm, 0},
		{"size of another file falls back to Shoko", vfsEpisode(1, 1, 999, "1183965"), "details=true&duration_ms=1420000&episode=27&season=2&tmdb_id=45790", markerAlgorithm, 1},
		{"default placement after Shoko", vfsEpisode(1, 5, 1009, "1183965"), "details=true&duration_ms=1420000&episode=27&season=2&tmdb_id=45790", markerAlgorithm, 1},
		{"default placement when Shoko cannot place it", vfsEpisode(1, 4, 1006, ""), "details=true&duration_ms=1420000&episode=5&season=1&tvdb_id=5000", animapMarkerAlgorithm, 0},
		{"lands nowhere", vfsEpisode(0, 401, 1005, "1183965"), "", "", 0},
		{"a movie in a group", vfsEpisode(2, 1, 1007, ""), "details=true&duration_ms=1420000&tmdb_id=777", animapMarkerAlgorithm, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newAnimapMarkerFixture(t)
			response, err := f.server.FetchMarkers(context.Background(), test.request)
			if err != nil {
				t.Fatal(err)
			}
			lookups := f.lookups()
			if test.want == "" {
				if len(lookups) != 0 || len(response.GetMarkers()) != 0 {
					t.Fatalf("lookups = %v, markers = %v", lookups, response.GetMarkers())
				}
			} else if len(lookups) != 1 || lookups[0] != test.want {
				t.Fatalf("lookups = %v, want %s", lookups, test.want)
			}
			for _, marker := range response.GetMarkers() {
				if marker.GetAlgorithm() != test.algorithm {
					t.Fatalf("algorithm = %q, want %q", marker.GetAlgorithm(), test.algorithm)
				}
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if f.shoko != test.shoko {
				t.Fatalf("Shoko lookups = %d, want %d", f.shoko, test.shoko)
			}
		})
	}
}

func TestFetchMarkersAnimapNotUsed(t *testing.T) {
	// Silo's own TVDB numbers are not Shoko's, so the VFS is not searched.
	f := newAnimapMarkerFixture(t)
	request := vfsEpisode(1, 1, 1001, "")
	request.EpisodeNumbering = "tvdb"
	if _, err := f.server.FetchMarkers(context.Background(), request); err != nil {
		t.Fatal(err)
	}
	if lookups := f.lookups(); len(lookups) != 1 || lookups[0] != "details=true&duration_ms=1420000&episode=1&season=1&tvdb_id=262954" {
		t.Fatalf("lookups = %v", lookups)
	}
}

// Without animap's mapping, TheIntroDB is asked to place the AniDB episode.
func TestFetchMarkersByAniDBID(t *testing.T) {
	const byTMDB = "details=true&duration_ms=1420000&episode=27&season=2&tmdb_id=45790"
	unplaced := func(code int, body string) func(*markerFixture) {
		return func(f *markerFixture) { f.anidbStatus, f.anidbAnswer = code, body }
	}
	for _, test := range []struct {
		name      string
		request   *pluginv1.FetchMarkersRequest
		setup     func(*markerFixture)
		want      []string
		algorithm string
	}{
		{"regular episode", vfsEpisode(1, 1, 1001, "1183965"), nil,
			[]string{"anidb_id=100&details=true&duration_ms=1420000&episode=1"}, anidbMarkerAlgorithm},
		{"a film is asked for without a number", vfsEpisode(2, 1, 1007, ""), nil,
			[]string{"anidb_id=102&details=true&duration_ms=1420000"}, anidbMarkerAlgorithm},
		{"a special cannot be asked for", vfsEpisode(0, 1, 1008, ""), nil, nil, ""},
		{"a movie without IDs", &pluginv1.FetchMarkersRequest{ItemType: "movie", FileSize: 1007}, nil,
			[]string{"anidb_id=102&details=true"}, anidbMarkerAlgorithm},
		{"a movie with an ID keeps it", &pluginv1.FetchMarkersRequest{ItemType: "movie", FileSize: 1007,
			ExternalIds: &pluginv1.MarkerExternalIDs{TvdbId: "1234"}}, nil,
			[]string{"details=true&tvdb_id=1234"}, markerAlgorithm},
		{"unmapped goes on to Shoko", vfsEpisode(1, 3, 1003, "1183965"), unplaced(404, `{"code":"anime_not_mapped"}`),
			[]string{"anidb_id=100&details=true&duration_ms=1420000&episode=3", byTMDB}, markerAlgorithm},
		{"a double episode goes on to Shoko", vfsEpisode(1, 3, 1003, "1183965"), unplaced(409, `{"code":"anime_episode_combined"}`),
			[]string{"anidb_id=100&details=true&duration_ms=1420000&episode=3", byTMDB}, markerAlgorithm},
		{"unknown number goes on to Shoko", vfsEpisode(1, 3, 1003, "1183965"), unplaced(400, `{"error":"anidb id 100 has no episode 3"}`),
			[]string{"anidb_id=100&details=true&duration_ms=1420000&episode=3", byTMDB}, markerAlgorithm},
		{"unmapped without a TMDB link", vfsEpisode(1, 1, 1001, ""), unplaced(404, `{"code":"anime_not_mapped"}`),
			[]string{"anidb_id=100&details=true&duration_ms=1420000&episode=1"}, ""},
		{"placed without markers stops", vfsEpisode(1, 3, 1003, "1183965"), unplaced(404, `{"code":"no_submissions"}`),
			[]string{"anidb_id=100&details=true&duration_ms=1420000&episode=3"}, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newAnimapMarkerFixture(t)
			f.server.runtime.animap.Configure(false, "", "")
			if test.setup != nil {
				test.setup(f)
			}
			response, err := f.server.FetchMarkers(context.Background(), test.request)
			if err != nil {
				t.Fatal(err)
			}
			if lookups := f.lookups(); !slices.Equal(lookups, test.want) {
				t.Fatalf("lookups = %v, want %v", lookups, test.want)
			}
			if got := len(response.GetMarkers()) > 0; got != (test.algorithm != "") {
				t.Fatalf("markers = %v", response.GetMarkers())
			}
			for _, marker := range response.GetMarkers() {
				if marker.GetAlgorithm() != test.algorithm {
					t.Fatalf("algorithm = %q, want %q", marker.GetAlgorithm(), test.algorithm)
				}
			}
		})
	}
}

func TestAniDBTargetNeedsOneWholeTitle(t *testing.T) {
	for name, episodes := range map[string][]anidbEpisode{
		"none":           nil,
		"two episodes":   {{anime: 1, number: 1}, {anime: 1, number: 2}},
		"part of a film": {{anime: 1, number: 2, film: true}},
		"a credit":       {{anime: 1, kind: animap.Credit, number: 1}},
	} {
		if target, ok := aniDBTarget(nil, episodes); ok {
			t.Errorf("%s: target = %+v", name, target)
		}
	}
}

func TestFetchMarkersMovieFromAnimap(t *testing.T) {
	f := newAnimapMarkerFixture(t)
	movie := &pluginv1.FetchMarkersRequest{ItemType: "movie", ExternalIds: &pluginv1.MarkerExternalIDs{TvdbId: "1234"}, FileSize: 1007}
	if _, err := f.server.FetchMarkers(context.Background(), movie); err != nil {
		t.Fatal(err)
	}
	// A movie Silo has a TMDB ID for keeps its own IDs.
	movie.ExternalIds.TmdbId = "372058"
	if _, err := f.server.FetchMarkers(context.Background(), movie); err != nil {
		t.Fatal(err)
	}
	// A file that is not an AniDB movie's is left to its IDs.
	other := &pluginv1.FetchMarkersRequest{ItemType: "movie", ExternalIds: &pluginv1.MarkerExternalIDs{TvdbId: "5678"}, FileSize: 1001}
	if _, err := f.server.FetchMarkers(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	lookups := f.lookups()
	want := []string{"details=true&tmdb_id=777", "details=true&tvdb_id=1234", "details=true&tvdb_id=5678"}
	if !slices.Equal(lookups, want) {
		t.Fatalf("lookups = %v, want %v", lookups, want)
	}
}

func TestAnimapPlaceNeedsOneAnswer(t *testing.T) {
	index := animapFixtureIndex(t)
	one := anidbEpisode{anime: 100, kind: animap.Regular, number: 1}
	two := anidbEpisode{anime: 100, kind: animap.Regular, number: 2}
	if got := animapPlace(index, []anidbEpisode{one}); got.answer != animapLands {
		t.Fatalf("one episode = %+v", got)
	}
	// A file of two AniDB episodes that land apart is not placed.
	if got := animapPlace(index, []anidbEpisode{one, two}); got.answer != animapUnknown || got.hasFallback {
		t.Fatalf("two episodes = %+v", got)
	}
	// Two AniDB episodes on one TheTVDB episode are not placed either.
	if got := animapPlace(index, []anidbEpisode{{anime: 101, kind: animap.Regular, number: 1}}); got.answer != animapUnknown {
		t.Fatalf("shared TheTVDB episode = %+v", got)
	}
	// Nor is part of a film.
	if got := animapPlace(index, []anidbEpisode{{anime: 103, kind: animap.Regular, number: 1}}); got.answer != animapNowhere {
		t.Fatalf("part of a film = %+v", got)
	}
}
