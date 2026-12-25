package reconcile

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// minListedSeries is the smallest number of series worth reading by lists.
const minListedSeries = 20

// fetchListed fills in what Shoko's lists of all episodes, series and groups
// say about the files' series, so the phases after it read one by one only what
// the lists leave open. A list never shows that something is gone, and a list
// that fails or is too long only means that more is read one by one.
//
// Pages of the episode list are kept in the state as they arrive. The other
// lists are short and start over if the step ends while they are read. After two
// steps that ended without progress the lists are left out.
func (e *Engine) fetchListed(ctx context.Context, state *crawlState) error {
	maxPages := len(state.SeriesIDs) / 10
	if len(state.SeriesIDs) < minListedSeries || !e.useLists {
		state.ListsRead = true
		return nil
	}
	if !state.EpisodeListRead {
		return e.fetchEpisodeList(ctx, state, maxPages)
	}
	seriesList, err := e.client.AllSeries(ctx, max(maxPages, 1))
	var groupList []shoko.ListedGroup
	if err == nil {
		groupList, err = e.client.Groups(ctx, max(maxPages, 1))
	}
	if ctx.Err() != nil {
		state.missedList()
		return ctx.Err()
	}
	state.ListsRead = true
	if err != nil {
		return nil
	}
	series := make(map[int]shoko.Series, len(seriesList))
	for _, item := range seriesList {
		if item.IDs.ID > 0 && item.AniDB != nil {
			series[item.IDs.ID] = storedSeries(item)
		}
	}
	incomplete := state.seriesMissingEpisodes()
	for _, id := range state.SeriesIDs {
		if item, ok := series[id]; ok && !incomplete[id] {
			state.Series[id], state.SeriesDone[id] = item, true
		}
	}
	e.prepareGroups(state)
	members := make(map[int][]shoko.Series)
	for _, item := range series {
		members[item.IDs.ParentGroup] = append(members[item.IDs.ParentGroup], item)
	}
	for _, group := range groupList {
		id := group.IDs.ID
		if done, wanted := state.GroupDone[id]; done || !wanted {
			continue
		}
		// Kept for fetchGroups too, which then reads only the group's series.
		state.Groups[id] = storedGroup(group.Group)
		order, known := listedOrder(members[id])
		if !known || len(order) != group.Size {
			continue
		}
		for _, member := range order {
			state.Series[member] = series[member]
		}
		state.GroupSeries[id], state.GroupDone[id] = order, true
	}
	return nil
}

func (e *Engine) fetchEpisodeList(ctx context.Context, state *crawlState, maxPages int) error {
	wantedSeries, linked := make(map[int]bool, len(state.SeriesIDs)), make(map[int]bool, len(state.EpisodeIDs))
	for _, id := range state.SeriesIDs {
		wantedSeries[id] = true
	}
	for _, id := range state.EpisodeIDs {
		linked[id] = true
	}
	type page struct {
		items []shoko.ListedEpisode
		total int
		err   error
	}
	read := func(number int) (page, error) {
		items, total, err := e.client.EpisodeListPage(ctx, number)
		return page{items, total, err}, err
	}
	// The first page says how many there are, the others are read side by side.
	numbers := []int{1}
	if state.EpisodePages > 0 {
		numbers = numbers[:0]
		for number := 2; number <= state.EpisodePages; number++ {
			if !slices.Contains(state.EpisodePagesRead, number) {
				numbers = append(numbers, number)
			}
		}
	}
	before := len(state.EpisodePagesRead)
	type numbered struct {
		page
		number int
	}
	for _, result := range lookUp(ctx, min(e.concurrency, listWorkers), numbers, func(number int) (numbered, error) {
		value, err := read(number)
		return numbered{value, number}, err
	}) {
		if result.err != nil {
			if ctx.Err() == nil {
				state.EpisodeListRead = true
			}
			continue
		}
		if state.EpisodePages == 0 {
			state.EpisodePages = 1
			if size := len(result.items); size > 0 {
				state.EpisodePages = max(1, (result.total+size-1)/size)
			}
			if state.EpisodePages > max(maxPages, 1) {
				state.ListsRead = true
			}
		}
		state.EpisodePagesRead = append(state.EpisodePagesRead, result.number)
		for _, item := range result.items {
			id, parent := item.IDs.ID, item.IDs.ParentSeries
			if id <= 0 || !linked[id] && (item.IsHidden || !wantedSeries[parent]) {
				continue
			}
			state.Episodes[id] = storedEpisode(item.Episode)
			state.EpisodeDone[id] = true
			// The episode belongs to a series that no file names.
			if parent > 0 && !wantedSeries[parent] {
				wantedSeries[parent] = true
				state.SeriesIDs = append(state.SeriesIDs, parent)
			}
		}
	}
	slices.Sort(state.SeriesIDs)
	if ctx.Err() != nil && len(state.EpisodePagesRead) == before {
		state.missedList()
	}
	if len(state.EpisodePagesRead) >= state.EpisodePages && state.EpisodePages > 0 {
		state.EpisodeListRead = true
	}
	return ctx.Err()
}

// listWorkers bounds the pages of the episode list read at once: Shoko goes
// through every episode it has for each.
const listWorkers = 4

// listedOrder puts the series of a group in Shoko's order, by air date, and
// reports whether the dates alone decide it; see orderHolds.
func listedOrder(members []shoko.Series) ([]int, bool) {
	dates := make(map[int]time.Time, len(members))
	order := make([]int, 0, len(members))
	for _, item := range members {
		date, err := time.Parse(time.DateOnly, item.AniDB.AirDate)
		if err != nil && len(members) > 1 {
			return nil, false
		}
		dates[item.IDs.ID] = date
		order = append(order, item.IDs.ID)
	}
	slices.SortFunc(order, func(a, b int) int { return cmp.Or(dates[a].Compare(dates[b]), cmp.Compare(a, b)) })
	for i := 1; i < len(order); i++ {
		if dates[order[i-1]].Equal(dates[order[i]]) {
			return nil, false
		}
	}
	return order, len(order) > 0
}

// missedList notes a step that ended before a list was read.
func (s *crawlState) missedList() {
	s.ListMisses++
	s.ListsRead = s.ListMisses >= 2
}

// seriesMissingEpisodes returns the series with an episode that a file links to
// and no list had. They are read with their episodes, as one request each for
// the episodes could be many more.
func (s *crawlState) seriesMissingEpisodes() map[int]bool {
	missing := make(map[int]bool)
	for _, file := range s.Files {
		for _, reference := range file.SeriesIDs {
			for _, episode := range reference.EpisodeIDs {
				if reference.SeriesID.ID != nil && episode.ID != nil && !s.EpisodeDone[*episode.ID] {
					missing[*reference.SeriesID.ID] = true
				}
			}
		}
	}
	return missing
}
