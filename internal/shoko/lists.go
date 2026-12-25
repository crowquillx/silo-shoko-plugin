package shoko

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"sync"
)

// listPageSize is the largest page Shoko serves of its groups, series and
// anime. It answers a larger one with an error.
const listPageSize = 100

// maxListGrowth is how often a list that grew while it was read is read on. A
// server that is importing can add to it faster than it is read.
const maxListGrowth = 3

// ErrListTooLong means a list has more pages than the caller allowed.
var ErrListTooLong = errors.New("shoko: the list has too many pages")

// ListedGroup is a group with the number of series directly in it.
type ListedGroup struct {
	Group
	Size int `json:"size"`
}

// Groups lists every group the API key's user may see, at any level and also
// without files, each as Group returns it. It fails with ErrListTooLong if the
// list has more than maxPages. See readPages for what it can miss.
func (c *Client) Groups(ctx context.Context, maxPages int) ([]ListedGroup, error) {
	query := url.Values{"topLevelOnly": {"false"}, "includeEmpty": {"true"}}
	return listAll[ListedGroup](ctx, c, "/Group", query, maxPages)
}

// AllSeries lists every series the API key's user may see, each as Series
// returns it, with the limits of Groups. A series whose AniDB data Shoko did not
// list has none here.
func (c *Client) AllSeries(ctx context.Context, maxPages int) ([]Series, error) {
	list, err := listAll[Series](ctx, c, "/Series", url.Values{"includeDataFrom": {"AniDB"}}, maxPages)
	if err != nil || slices.ContainsFunc(list, func(series Series) bool { return series.AniDB != nil }) {
		return list, err
	}
	// Shoko 5 ignores includeDataFrom here and lists the AniDB data apart.
	anime, err := listAll[AnimeMetadata](ctx, c, "/Series/AniDB", nil, maxPages)
	if err != nil {
		return nil, err
	}
	byID := make(map[int]*AnimeMetadata, len(anime))
	for _, item := range anime {
		byID[item.ID] = &item
	}
	for index := range list {
		list[index].AniDB = byID[list[index].IDs.AniDB]
	}
	return list, nil
}

// AllEpisodes lists every episode with files that the API key's user may see
// and nobody hid in Shoko, each as Episode returns it, with the limits of
// Groups. Only what keep returns of each is held in memory.
func (c *Client) AllEpisodes(ctx context.Context, maxPages int, keep func(Episode) Episode) ([]Episode, error) {
	return readPages(ctx, c, fileListWorkers, maxPages, func(page int) ([]Episode, int, error) {
		episodes, total, err := listPage[Episode](ctx, c, "/Episode", url.Values{"includeDataFrom": {"AniDB"}}, page, MaxPageSize)
		for index := range episodes {
			episodes[index] = keep(episodes[index])
		}
		return episodes, total, err
	})
}

func listAll[T any](ctx context.Context, c *Client, endpoint string, query url.Values, maxPages int) ([]T, error) {
	return readPages(ctx, c, c.concurrency, maxPages, func(page int) ([]T, int, error) {
		return listPage[T](ctx, c, endpoint, query, page, listPageSize)
	})
}

func listPage[T any](ctx context.Context, c *Client, endpoint string, query url.Values, page, size int) ([]T, int, error) {
	values := url.Values{"pageSize": {strconv.Itoa(size)}, "page": {strconv.Itoa(page)}}
	for key, value := range query {
		values[key] = value
	}
	var raw json.RawMessage
	if err := c.get(ctx, endpoint, values, &raw); err != nil {
		return nil, 0, err
	}
	items, total, err := decodePage[T](raw)
	if err != nil {
		return nil, 0, fmt.Errorf("shoko: decode %s page %d: %w", endpoint, page, err)
	}
	return items, total, nil
}

// readPages reads every page of a list, the first by itself since its total
// says how many there are, and the others side by side, by that many workers.
// Without a total it reads on until a page is shorter than the first. When a
// page reports more items than the first did, the end of the list is read
// again, up to maxListGrowth times. The list can still change while its pages
// are read, so an item may be missing or appear twice: that an item is not
// listed does not mean that Shoko does not have it.
func readPages[T any](ctx context.Context, c *Client, workers, maxPages int, read func(page int) ([]T, int, error)) ([]T, error) {
	first, total, err := read(1)
	if total <= 0 {
		list := first
		for page, last := 2, first; err == nil && len(last) > 0 && len(last) == len(first); page++ {
			if page > maxPages {
				return nil, ErrListTooLong
			}
			last, _, err = read(page)
			list = append(list, last...)
		}
		return list, err
	}
	if err != nil || len(first) == 0 || len(first) >= total {
		return first, err
	}
	results := map[int][]T{1: first}
	var mu sync.Mutex
	pages := 0
	for start, growth := 2, 0; ; growth++ {
		pages = (total + len(first) - 1) / len(first)
		if pages > maxPages {
			return nil, ErrListTooLong
		}
		pending := make([]int, 0, pages-start+1)
		for page := start; page <= pages; page++ {
			pending = append(pending, page)
		}
		latest := total
		if err := c.parallelBy(ctx, workers, pending, func(page int) error {
			items, count, err := read(page)
			mu.Lock()
			defer mu.Unlock()
			results[page] = items
			latest = max(latest, count)
			return err
		}); err != nil {
			return nil, err
		}
		if latest == total || growth == maxListGrowth {
			break
		}
		// The page the list ended on, unless it was full, has more now.
		start = max(total/len(first)+1, 2)
		total = latest
	}
	list := make([]T, 0, total)
	for page := 1; page <= pages; page++ {
		list = append(list, results[page]...)
	}
	return list, nil
}
