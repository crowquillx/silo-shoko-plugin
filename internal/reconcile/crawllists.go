package reconcile

import (
	"cmp"
	"context"
	"slices"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// maxListTries is how many steps may end while the lists are read before the
// crawl does without them. The first one may have had little time left.
const maxListTries = 2

// maxEpisodePages is the longest list of episodes worth reading. Shoko goes
// through every episode for each page, so the work it does for the list grows
// with the square of its length, and from about here on it is more than for
// reading the episodes of each series.
const maxEpisodePages = 20

// fetchListed fills in the pending series, their groups and their episodes from
// Shoko's lists of all of them. It leaves out nothing: what the lists do not
// fully account for stays pending and is read by ID, as is everything if a list
// fails or has more than maxPages.
//
// The lists are not kept. A step that ends while one is read starts over.
func (e *Engine) fetchListed(ctx context.Context, state *crawlState, maxPages int) error {
	state.ListTries++
	groupList, err := e.client.Groups(ctx, maxPages)
	var seriesList []shoko.Series
	if err == nil {
		seriesList, err = e.client.AllSeries(ctx, maxPages)
	}
	var episodeList []shoko.Episode
	if err == nil {
		settleGroups(state, groupList, seriesList)
		episodeList, err = e.client.AllEpisodes(ctx, min(maxPages, maxEpisodePages), storedEpisode)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	state.ListTries = maxListTries
	if err == nil {
		settleEpisodes(state, episodeList)
	}
	return nil
}

// settleGroups stores the wanted series that are listed with their AniDB data,
// and those of their groups whose series the lists show in full and in order.
func settleGroups(state *crawlState, groupList []shoko.ListedGroup, seriesList []shoko.Series) {
	series := make(map[int]shoko.Series, len(seriesList))
	for _, item := range seriesList {
		series[item.IDs.ID] = storedSeries(item)
	}
	members := make(map[int][]int, len(groupList))
	for id, item := range series {
		members[item.IDs.ParentGroup] = append(members[item.IDs.ParentGroup], id)
	}
	groups := make(map[int]bool)
	for _, id := range state.SeriesIDs {
		if item, listed := series[id]; listed && item.AniDB != nil && !state.SeriesDone[id] {
			state.Series[id] = item
			groups[item.IDs.ParentGroup] = true
		}
	}
	for _, group := range groupList {
		id := group.IDs.ID
		if id <= 0 || !groups[id] || state.GroupDone[id] {
			continue
		}
		// Shoko lists a group's series by air date.
		order := members[id]
		slices.SortFunc(order, func(a, b int) int { return cmp.Compare(airDate(series[a]), airDate(series[b])) })
		if group.Size != len(order) || !orderHolds(id, order, series) {
			continue
		}
		for _, member := range order {
			state.Series[member] = series[member]
		}
		state.Groups[id], state.GroupSeries[id], state.GroupDone[id] = storedGroup(group.Group), order, true
	}
}

// settleEpisodes stores the episodes of the series that settleGroups stored,
// unless a file links to one of them with an episode that is not listed.
func settleEpisodes(state *crawlState, episodeList []shoko.Episode) {
	episodes := make(map[int]shoko.Episode, len(episodeList))
	for _, episode := range episodeList {
		if episode.IDs.ID > 0 {
			episodes[episode.IDs.ID] = episode
		}
	}
	seriesEpisodes := make(map[int][]shoko.Episode, len(state.SeriesIDs))
	for _, episode := range episodes {
		seriesEpisodes[episode.IDs.ParentSeries] = append(seriesEpisodes[episode.IDs.ParentSeries], episode)
	}
	incomplete := seriesWithUnlistedEpisodes(state.Files, episodes, seriesEpisodes)
	for _, id := range state.SeriesIDs {
		if _, known := state.Series[id]; !known || incomplete[id] || state.SeriesDone[id] {
			continue
		}
		state.SeriesDone[id] = true
		for _, episode := range seriesEpisodes[id] {
			state.Episodes[episode.IDs.ID], state.EpisodeDone[episode.IDs.ID] = episode, true
		}
	}
}

// seriesWithUnlistedEpisodes returns the series that a file links to with an
// episode the list does not have, as Shoko leaves hidden ones out.
func seriesWithUnlistedEpisodes(files []shoko.File, episodes map[int]shoko.Episode, seriesEpisodes map[int][]shoko.Episode) map[int]bool {
	incomplete := make(map[int]bool)
	for _, file := range files {
		for _, reference := range file.SeriesIDs {
			if reference.SeriesID.ID == nil {
				continue
			}
			id := *reference.SeriesID.ID
			for _, episode := range reference.EpisodeIDs {
				listed := false
				if episode.ID != nil {
					_, listed = episodes[*episode.ID]
				} else {
					listed = slices.ContainsFunc(seriesEpisodes[id], func(item shoko.Episode) bool {
						return item.IDs.AniDB == episode.AniDB
					})
				}
				if !listed {
					incomplete[id] = true
				}
			}
		}
	}
	return incomplete
}

func airDate(series shoko.Series) string {
	if series.AniDB == nil {
		return ""
	}
	return series.AniDB.AirDate
}
