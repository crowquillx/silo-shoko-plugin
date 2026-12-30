package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/animap"
	"github.com/crowquillx/silo-shoko-plugin/internal/introdb"
	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// SubmitMarker shares a marker Silo detected, or a person set, with
// TheIntroDB. A lookup in the wrong place shows one viewer a wrong button, but
// a submission there gives it to everyone, so only a marker of a Shoko file
// that is one whole AniDB episode is shared, only where animap states that
// episode lands, and only once TheIntroDB has confirmed it reads it the same
// way. Shoko's TMDB link, Silo's numbers and Anime-Lists' defaults, which
// lookups fall back to, are never used.
//
// Silo decides from the error's code: InvalidArgument and AlreadyExists settle
// the marker, ResourceExhausted ends the run, and anything else is tried again
// another day.
func (s *markerServer) SubmitMarker(ctx context.Context, req *pluginv1.SubmitMarkerRequest) (*pluginv1.SubmitMarkerResponse, error) {
	cfg, shokoClient, _, err := s.runtime.state()
	if err != nil {
		return nil, err
	}
	if cfg.IntroDBAPIKey == "" {
		return nil, status.Error(codes.FailedPrecondition, "shokoanime: sharing markers needs a TheIntroDB API key in the plugin settings")
	}
	if req.GetAbsent() {
		return nil, notShared("only markers are shared, not that there is none")
	}
	duration := secondsToDuration(req.GetDurationSeconds())
	segment := strings.ToLower(strings.TrimSpace(req.GetSegment()))
	start, startOK := secondsPointer(req.StartSeconds)
	end, endOK := secondsPointer(req.EndSeconds)
	if !startOK || !endOK {
		return nil, notShared("the marker's times are not valid")
	}
	startMs, endMs, err := introdb.Bounds(segment, start, end, duration)
	if err != nil {
		return nil, submitError(err)
	}
	place, err := s.sharePlace(ctx, shokoClient, req)
	if err != nil {
		return nil, err
	}
	client := s.runtime.introDB(cfg.IntroDBAPIKey)
	mapped, err := client.Map(ctx, place.target)
	if err != nil {
		return nil, submitError(err)
	}
	if !place.confirmedBy(mapped) {
		return nil, notShared(fmt.Sprintf("TheIntroDB places it at %s %d S%02dE%02d (episode %d), not where animap does",
			mapped.Type, mapped.Series, mapped.Season, mapped.Episode, mapped.EpisodeID))
	}
	submitted, err := client.Submit(ctx, introdb.Submission{
		Target: place.target, Segment: segment, StartMs: startMs, EndMs: endMs,
		DurationMs: duration.Milliseconds(), Algorithm: strings.TrimSpace(req.GetAlgorithm()),
	})
	if err != nil {
		return nil, submitError(err)
	}
	return &pluginv1.SubmitMarkerResponse{SubmissionId: submitted.ID, Status: submitted.Status, Weight: submitted.Weight}, nil
}

func (s *markerServer) GetMarkerProviderStats(ctx context.Context, _ *pluginv1.GetMarkerProviderStatsRequest) (*pluginv1.MarkerProviderStatsResponse, error) {
	cfg, _, _, err := s.runtime.state()
	if err != nil {
		return nil, err
	}
	if cfg.IntroDBAPIKey == "" {
		return &pluginv1.MarkerProviderStatsResponse{}, nil
	}
	stats, err := s.runtime.introDB(cfg.IntroDBAPIKey).Stats(ctx)
	if err != nil {
		return nil, submitError(err)
	}
	return &pluginv1.MarkerProviderStatsResponse{
		Total: int32(stats.Total), Accepted: int32(stats.Accepted), Pending: int32(stats.Pending), Rejected: int32(stats.Rejected),
		AcceptanceRate: stats.AcceptanceRate, CurrentStreak: int32(stats.CurrentStreak), BestStreak: int32(stats.BestStreak),
	}, nil
}

// notShared settles a marker that cannot be shared.
func notShared(reason string) error {
	return status.Error(codes.InvalidArgument, "shokoanime: marker not shared: "+reason)
}

func submitError(err error) error {
	var refused *introdb.RefusedError
	switch {
	case errors.As(err, &refused) && refused.Duplicate:
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.As(err, &refused):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, introdb.ErrKeyRejected), errors.Is(err, introdb.ErrNoKey):
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return markerError(err)
}

// sharePlace is where a marker is shared, and what TheIntroDB has to answer
// for it to be the same place: a film, TheTVDB series, or, when episodeID is
// set, that very episode.
type sharePlace struct {
	target    introdb.Target
	series    int
	episodeID int64
}

func (p sharePlace) confirmedBy(mapped introdb.Mapped) bool {
	if !p.target.Episode {
		return mapped.Type == "movie" && mapped.Series > 0
	}
	return mapped.Type == "tv" && mapped.Series == p.series && (p.episodeID == 0 || mapped.EpisodeID == p.episodeID)
}

// sharePlace finds the AniDB episode a marker is for and where to share it.
func (s *markerServer) sharePlace(ctx context.Context, client *shoko.Client, req *pluginv1.SubmitMarkerRequest) (sharePlace, error) {
	itemType := strings.ToLower(strings.TrimSpace(req.GetItemType()))
	if itemType != "movie" && itemType != "episode" {
		return sharePlace{}, notShared("it is neither an episode nor a movie")
	}
	if req.GetFileSize() <= 0 {
		return sharePlace{}, notShared("Silo did not send the file's size, which finds the file in Shoko")
	}
	index := s.runtime.animapIndex()
	if index == nil {
		return sharePlace{}, status.Error(codes.FailedPrecondition, "shokoanime: sharing markers needs animap's mapping, which is off or not downloaded yet")
	}
	view, err := s.currentView()
	if err != nil {
		return sharePlace{}, err
	}
	if view == nil {
		return sharePlace{}, status.Error(codes.FailedPrecondition, "shokoanime: the VFS is not built yet")
	}
	ref, files, reason := sharedFiles(view, req, itemType == "movie")
	if reason != "" {
		return sharePlace{}, notShared(reason)
	}
	place, ok := placeToShare(index, ref)
	if !ok {
		return sharePlace{}, notShared("animap does not state one place for its AniDB episode alone")
	}
	// The stored snapshot does not keep how much of an episode a file is.
	for _, id := range files {
		file, err := client.File(ctx, id)
		if err != nil {
			return sharePlace{}, err
		}
		if file.Size != req.GetFileSize() || !oneWholeEpisode(file) {
			return sharePlace{}, notShared("its file is not exactly one whole AniDB episode")
		}
	}
	return place, nil
}

// sharedFiles finds the AniDB episode of a marker's file, as lookups do, and
// the Shoko files that match. reason is empty when there is one episode.
func sharedFiles(view *reconcile.View, req *pluginv1.SubmitMarkerRequest, movie bool) (ref anidbEpisode, files []int, reason string) {
	season, number := int(req.GetSeasonNumber()), int(req.GetEpisodeNumber())
	refs := aniDBEpisodesIn(view, &pluginv1.FetchMarkersRequest{
		SeasonNumber: req.GetSeasonNumber(), EpisodeNumber: req.GetEpisodeNumber(), FileSize: req.GetFileSize(),
	}, movie)
	if len(refs) == 0 {
		return anidbEpisode{}, nil, "its file is not in the Shoko VFS"
	}
	if len(refs) > 1 {
		return anidbEpisode{}, nil, "its file is several AniDB episodes, or another file is as large"
	}
	sized := make(map[int]bool)
	for _, file := range view.Snapshot.Files {
		if file.Size == req.GetFileSize() {
			sized[file.ID] = true
		}
	}
	for _, entry := range view.Plan.Entries {
		if sized[entry.ShokoFileID] && (movie || (entry.SeasonNumber == season && entry.EpisodeNumber == number)) && !slices.Contains(files, entry.ShokoFileID) {
			files = append(files, entry.ShokoFileID)
		}
	}
	return refs[0], files, ""
}

// oneWholeEpisode reports whether Shoko links the file to a single AniDB
// episode, and to all of it. The VFS links a file of two episodes once for
// each and the parts of a split one under plain names, so Silo cannot tell.
func oneWholeEpisode(file shoko.File) bool {
	links := 0
	for _, series := range file.SeriesIDs {
		for _, episode := range series.EpisodeIDs {
			links++
			if episode.Percentage.Start != 0 || episode.Percentage.End != 100 {
				return false
			}
		}
	}
	return links == 1
}

// placeToShare reads where animap states the AniDB episode lands: on one
// TheTVDB episode, or as one TMDB movie, that no other AniDB episode shares.
//
// A regular episode is addressed by its AniDB ID, which TheIntroDB resolves
// with animap's mapping too. A special cannot be, and animap's numbers are in
// TheTVDB's official order while TheIntroDB reads its default one, so it is
// shared only when TheIntroDB finds the TheTVDB episode ID animap has there.
func placeToShare(index *animap.Index, ref anidbEpisode) (sharePlace, bool) {
	if ref.kind != animap.Regular && ref.kind != animap.Special && ref.kind != animap.Other {
		return sharePlace{}, false
	}
	episode, ok := index.Episode(ref.anime, ref.kind, ref.number)
	if !ok {
		return sharePlace{}, false
	}
	if episode.TVDB == animap.Lands {
		if len(episode.Placements) != 1 || episode.Placements[0].Shared || episode.Placements[0].Default {
			return sharePlace{}, false
		}
		at := episode.Placements[0]
		if ref.kind == animap.Regular {
			return sharePlace{series: at.Series, target: introdb.Target{
				Param: introdb.AniDBParam, ID: strconv.Itoa(ref.anime), Episode: true, Number: ref.number,
			}}, true
		}
		target, valid := tvdbOrTMDBEpisode("tvdb_id", strconv.Itoa(at.Series), at.Season, at.Episode)
		return sharePlace{series: at.Series, episodeID: at.EpisodeID, target: target}, valid && at.EpisodeID > 0
	}
	if len(episode.Movies) != 1 || episode.MovieShared {
		return sharePlace{}, false
	}
	return sharePlace{target: introdb.Target{Param: "tmdb_id", ID: strconv.Itoa(episode.Movies[0])}}, true
}

// secondsPointer reads a marker bound, which may be absent.
func secondsPointer(value *float64) (*time.Duration, bool) {
	if value == nil {
		return nil, true
	}
	if math.IsNaN(*value) || *value < 0 || *value > 24*60*60 {
		return nil, false
	}
	duration := time.Duration(*value * float64(time.Second))
	return &duration, true
}
