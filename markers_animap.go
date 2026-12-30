package main

import (
	"slices"
	"strconv"
	"strings"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/animap"
	"github.com/crowquillx/silo-shoko-plugin/internal/introdb"
	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// animapMarkerAlgorithm names the markers looked up where animap places the
// episode, so they can be told from those found through Shoko's TMDB link or
// Silo's numbering.
const animapMarkerAlgorithm = "introdb:v4:animap"

// anidbMarkerAlgorithm names the markers TheIntroDB found by AniDB ID.
const anidbMarkerAlgorithm = "introdb:v4:anidb"

// anidbEpisode is one AniDB episode, numbered as AniDB numbers its kind. film
// is set when AniDB lists its anime as a movie.
type anidbEpisode struct {
	anime  int
	kind   animap.Kind
	number int
	film   bool
}

// animapIndex returns animap's mapping when it is turned on and held.
func (s *runtimeServer) animapIndex() *animap.Index {
	if s == nil || s.animap == nil {
		return nil
	}
	return s.animap.Index()
}

// animapReport describes how animap's mapping is kept, for the task output.
func (s *runtimeServer) animapReport() map[string]any {
	if s == nil || s.animap == nil {
		return map[string]any{"enabled": false}
	}
	return s.animap.Status().Report(time.Now())
}

// findAniDBEpisodes finds the AniDB episodes of the file a request is for, in
// the last committed VFS plan and the Shoko data behind it. The file is the
// one whose size Silo sends; an episode is also matched on the season and
// number the VFS gives it, which is how Silo numbers a Shoko VFS episode, and
// a movie on its series being an AniDB movie. Without a size, an episode is
// matched on its number and the TMDB or TVDB episode Shoko links it to, which
// is where Silo got that ID. It returns nothing when any matching episode
// cannot be named, so the caller never decides on part of the answer.
func (s *markerServer) findAniDBEpisodes(req *pluginv1.FetchMarkersRequest, movie bool) []anidbEpisode {
	view, err := s.currentView()
	if err != nil || view == nil {
		return nil
	}
	return aniDBEpisodesIn(view, req, movie)
}

func (s *markerServer) currentView() (*reconcile.View, error) {
	if s.view != nil {
		return s.view()
	}
	engine, err := s.runtime.engineState()
	if err != nil {
		return nil, err
	}
	return engine.View()
}

func aniDBEpisodesIn(view *reconcile.View, req *pluginv1.FetchMarkersRequest, movie bool) []anidbEpisode {
	size := req.GetFileSize()
	season, number := int(req.GetSeasonNumber()), int(req.GetEpisodeNumber())
	tmdbEpisode := positiveID(numericID(req.GetEpisodeExternalIds().GetTmdbId()))
	tvdbEpisode := positiveID(numericID(req.GetEpisodeExternalIds().GetTvdbId()))
	if size <= 0 && (movie || (tmdbEpisode == 0 && tvdbEpisode == 0)) {
		return nil
	}
	var sized map[int]bool
	if size > 0 {
		sized = make(map[int]bool)
		for _, file := range view.Snapshot.Files {
			if file.Size == size {
				sized[file.ID] = true
			}
		}
		if len(sized) == 0 {
			return nil
		}
	}
	var found []anidbEpisode
	for _, entry := range view.Plan.Entries {
		if !movie && (entry.SeasonNumber != season || entry.EpisodeNumber != number) {
			continue
		}
		if sized != nil && !sized[entry.ShokoFileID] {
			continue
		}
		series, seriesKnown := view.Snapshot.Series[entry.ShokoSeriesID]
		episode, episodeKnown := view.Snapshot.Episodes[entry.ShokoEpisodeID]
		if sized == nil && (!episodeKnown || !linksEpisode(episode, tmdbEpisode, tvdbEpisode)) {
			continue
		}
		if movie && (!seriesKnown || !isAniDBMovie(series)) {
			continue
		}
		if !seriesKnown || !episodeKnown {
			return nil
		}
		ref, ok := anidbEpisodeOf(series, episode)
		if !ok {
			return nil
		}
		if !slices.Contains(found, ref) {
			found = append(found, ref)
		}
	}
	return found
}

// linksEpisode reports whether Shoko links the episode to the TMDB or TVDB
// episode.
func linksEpisode(episode shoko.Episode, tmdbEpisode, tvdbEpisode int) bool {
	return tmdbEpisode > 0 && slices.Contains(episode.IDs.TMDB.Episode, tmdbEpisode) ||
		tvdbEpisode > 0 && slices.Contains(episode.IDs.TvDB, tvdbEpisode)
}

// anidbEpisodeOf names a Shoko episode as AniDB does: the series' AniDB
// anime, which the VFS link names also carry, and the episode's kind and
// number in it.
func anidbEpisodeOf(series shoko.Series, episode shoko.Episode) (anidbEpisode, bool) {
	if episode.AniDB == nil || episode.AniDB.EpisodeNumber < 1 {
		return anidbEpisode{}, false
	}
	anime := series.IDs.AniDB
	if anime < 1 {
		anime = episode.AniDB.AnimeID
	}
	kind, ok := animapKind(episode.AniDB.Type)
	if anime < 1 || !ok {
		return anidbEpisode{}, false
	}
	return anidbEpisode{anime: anime, kind: kind, number: episode.AniDB.EpisodeNumber, film: isAniDBMovie(series)}, true
}

func isAniDBMovie(series shoko.Series) bool {
	return series.AniDB != nil && strings.EqualFold(series.AniDB.Type, "movie")
}

// animapKind reads Shoko's name for an AniDB episode type.
func animapKind(value string) (animap.Kind, bool) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "episode", "normal":
		return animap.Regular, true
	case "special":
		return animap.Special, true
	case "credits", "themesong", "opening", "ending":
		return animap.Credit, true
	case "trailer":
		return animap.Promotion, true
	case "parody":
		return animap.Parody, true
	case "other":
		return animap.Other, true
	}
	return 0, false
}

type animapAnswer int

const (
	// animapUnknown leaves the episode to the other ways of placing it.
	animapUnknown animapAnswer = iota
	// animapNowhere means animap states the episode is on no TheTVDB episode
	// and no single TMDB movie, so it gets no markers.
	animapNowhere
	// animapLands means the episode is looked up at target.
	animapLands
)

// animapPlacement is what animap says about where to look an episode up.
type animapPlacement struct {
	answer animapAnswer
	target introdb.Target
	// fallback is a TheTVDB placement resting only on Anime-Lists' default,
	// for when nothing else places the episode.
	fallback    introdb.Target
	hasFallback bool
}

// animapPlace reads where the AniDB episodes of a file land. Every one must
// give the same answer, or the file is left to the other ways of placing it.
func animapPlace(index *animap.Index, episodes []anidbEpisode) animapPlacement {
	if index == nil || len(episodes) == 0 {
		return animapPlacement{}
	}
	first := placeEpisode(index, episodes[0])
	for _, episode := range episodes[1:] {
		if placeEpisode(index, episode) != first {
			return animapPlacement{}
		}
	}
	return first
}

// placeEpisode reads one AniDB episode. A TheTVDB placement is used only when
// the episode lands on exactly one TheTVDB episode that no other AniDB episode
// shares, since TheIntroDB's markers for a double episode, or for a TheTVDB
// episode made of several AniDB episodes, would not fit the file. A TMDB
// movie is used likewise only when no other AniDB episode is part of it.
func placeEpisode(index *animap.Index, ref anidbEpisode) animapPlacement {
	episode, ok := index.Episode(ref.anime, ref.kind, ref.number)
	if !ok {
		return animapPlacement{}
	}
	var out animapPlacement
	if episode.TVDB == animap.Lands && len(episode.Placements) == 1 && !episode.Placements[0].Shared {
		placement := episode.Placements[0]
		target, valid := tvdbOrTMDBEpisode("tvdb_id", strconv.Itoa(placement.Series), placement.Season, placement.Episode)
		if valid && !placement.Default {
			return animapPlacement{answer: animapLands, target: target}
		}
		out.fallback, out.hasFallback = target, valid
	}
	if len(episode.Movies) > 0 && !episode.MovieShared {
		out.answer = animapLands
		out.target = introdb.Target{Param: "tmdb_id", ID: strconv.Itoa(episode.Movies[0])}
		out.fallback, out.hasFallback = introdb.Target{}, false
		return out
	}
	if episode.TVDB == animap.Nowhere {
		return animapPlacement{answer: animapNowhere}
	}
	return out
}

// animapMovie returns the TMDB movie animap names for the AniDB episodes of a
// movie's file, when they all name the same one and are all of it.
func animapMovie(index *animap.Index, episodes []anidbEpisode) (int, bool) {
	if index == nil || len(episodes) == 0 {
		return 0, false
	}
	movie := 0
	for _, ref := range episodes {
		episode, ok := index.Episode(ref.anime, ref.kind, ref.number)
		if !ok || len(episode.Movies) == 0 || episode.MovieShared {
			return 0, false
		}
		if movie != 0 && episode.Movies[0] != movie {
			return 0, false
		}
		movie = episode.Movies[0]
	}
	return movie, true
}

// aniDBTarget asks TheIntroDB by AniDB ID for a file of one AniDB episode.
// TheIntroDB places AniDB IDs with animap's mapping too, so it can only add
// something when index is nil or does not know the episode, as when it predates
// it. An episode index knows but leaves unplaced, or places on several or
// shared TheTVDB episodes, is not asked for: TheIntroDB would have no more to
// say, or would answer with markers that may not fit the file.
//
// TheIntroDB reads the number as a regular episode's, so other kinds cannot be
// asked for. A film is asked for without a number, since with one TheIntroDB
// says it is nowhere on TheTVDB; only AniDB's first episode of a film is the
// whole of it.
func aniDBTarget(index *animap.Index, episodes []anidbEpisode) (introdb.Target, bool) {
	if len(episodes) != 1 || episodes[0].kind != animap.Regular {
		return introdb.Target{}, false
	}
	ref := episodes[0]
	if _, known := index.Episode(ref.anime, ref.kind, ref.number); known {
		return introdb.Target{}, false
	}
	target := introdb.Target{Param: introdb.AniDBParam, ID: strconv.Itoa(ref.anime)}
	if ref.film {
		return target, ref.number == 1
	}
	target.Episode, target.Number = true, ref.number
	return target, true
}
