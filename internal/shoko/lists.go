package shoko

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"slices"
	"strconv"
)

// listPageSize is the largest page Shoko serves of its groups, series and
// anime. It answers a larger one with an error.
const listPageSize = 100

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

func listAll[T any](ctx context.Context, c *Client, endpoint string, query url.Values, maxPages int) ([]T, error) {
	return readPages(ctx, c, maxPages, func(page int) ([]T, int, error) {
		values := url.Values{"pageSize": {strconv.Itoa(listPageSize)}, "page": {strconv.Itoa(page)}}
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
	})
}

// readPages reads every page of a list, the first by itself since its total
// says how many there are, and the others side by side. Without a total it
// reads on until a page is shorter than the first. The list can change while its
// pages are read, so an item may be missing or appear twice: that an item is
// not listed does not mean that Shoko does not have it.
func readPages[T any](ctx context.Context, c *Client, maxPages int, read func(page int) ([]T, int, error)) ([]T, error) {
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
	pages := (total + len(first) - 1) / len(first)
	if pages > maxPages {
		return nil, ErrListTooLong
	}
	results := make([][]T, pages+1)
	results[1] = first
	rest := make([]int, 0, pages-1)
	for page := 2; page <= pages; page++ {
		rest = append(rest, page)
	}
	if err := c.parallel(ctx, rest, func(page int) error {
		items, _, err := read(page)
		results[page] = items
		return err
	}); err != nil {
		return nil, err
	}
	return slices.Concat(results...), nil
}

// ListedEpisode is an episode with whether a Shoko user hid it.
type ListedEpisode struct {
	Episode
	IsHidden bool `json:"isHidden"`
}

// EpisodeListPage returns one page of up to MaxPageSize episodes of the whole
// server, hidden ones included, and the total number of them. It leaves out
// episodes without files and those the API key's user may not see.
func (c *Client) EpisodeListPage(ctx context.Context, page int) ([]ListedEpisode, int, error) {
	query := url.Values{
		"page":            {strconv.Itoa(page)},
		"pageSize":        {strconv.Itoa(MaxPageSize)},
		"includeHidden":   {"true"},
		"includeDataFrom": {"AniDB"},
	}
	var raw json.RawMessage
	if err := c.get(ctx, "/Episode", query, &raw); err != nil {
		return nil, 0, err
	}
	items, total, err := decodePage[ListedEpisode](raw)
	if err != nil {
		return nil, 0, fmt.Errorf("shoko: decode episode list page %d: %w", page, err)
	}
	return items, total, nil
}

// listPages reads a list whose pages may hold up to MaxPageSize items.
func listPages[T any](ctx context.Context, c *Client, endpoint string, query url.Values) ([]T, error) {
	return readPages(ctx, c, math.MaxInt, func(page int) ([]T, int, error) {
		query := maps.Clone(query)
		query["pageSize"], query["page"] = []string{strconv.Itoa(MaxPageSize)}, []string{strconv.Itoa(page)}
		var raw json.RawMessage
		if err := c.get(ctx, endpoint, query, &raw); err != nil {
			return nil, 0, err
		}
		return decodePage[T](raw)
	})
}
