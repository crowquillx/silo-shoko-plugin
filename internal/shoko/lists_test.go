package shoko

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// listServer serves total items of each list, at most limit on a page.
func listServer(t *testing.T, total, limit int, item func(r *http.Request, id int) string) (*Client, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var requests []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requests = append(requests, r.URL.String())
		mu.Unlock()
		size, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		if size < 1 || size > 100 {
			http.Error(w, "The field pageSize must be between 0 and 100.", http.StatusBadRequest)
			return
		}
		size = min(size, limit)
		var items []string
		for id := (page-1)*size + 1; id <= min(page*size, total); id++ {
			items = append(items, item(r, id))
		}
		fmt.Fprintf(w, `{"Total":%d,"List":[%s]}`, total, strings.Join(items, ","))
	}))
	t.Cleanup(server.Close)
	client, err := NewClient(Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	return client, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), requests...)
	}
}

func TestGroupsReadsEveryPage(t *testing.T) {
	for _, limit := range []int{100, 40} {
		client, requests := listServer(t, 250, limit, func(_ *http.Request, id int) string {
			return fmt.Sprintf(`{"IDs":{"ID":%d},"Name":"G","Size":%d}`, id, id%3)
		})
		groups, err := client.Groups(context.Background(), 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(groups) != 250 || groups[249].IDs.ID != 250 || groups[4].Size != 2 {
			t.Fatalf("groups = %d, last %+v", len(groups), groups[len(groups)-1])
		}
		if got, want := len(requests()), (250+limit-1)/limit; got != want {
			t.Fatalf("%d requests, want %d", got, want)
		}
		for _, request := range requests() {
			if !strings.Contains(request, "topLevelOnly=false") || !strings.Contains(request, "includeEmpty=true") {
				t.Fatalf("request %s leaves groups out", request)
			}
		}
	}
}

func TestListStopsAfterOnePageWhenItIsTooLong(t *testing.T) {
	client, requests := listServer(t, 1000, 100, func(_ *http.Request, id int) string { return `{}` })
	if _, err := client.Groups(context.Background(), 9); !errors.Is(err, ErrListTooLong) {
		t.Fatalf("err = %v", err)
	}
	if len(requests()) != 1 {
		t.Fatalf("requests = %v", requests())
	}
}

// Shoko 6 lists series with their AniDB data when asked to. Shoko 5 has a list
// of its own for that data.
func TestAllSeriesHasAniDBDataOnBothGenerations(t *testing.T) {
	for _, generation := range []int{5, 6} {
		client, requests := listServer(t, 150, 100, func(r *http.Request, id int) string {
			anime := fmt.Sprintf(`{"ID":%d,"AirDate":"2020-01-01"}`, 1000+id)
			switch {
			case strings.HasSuffix(r.URL.Path, "/AniDB"):
				return anime
			case generation == 6 && r.URL.Query().Get("includeDataFrom") == "AniDB":
				return fmt.Sprintf(`{"IDs":{"ID":%d,"AniDB":%d},"AniDB":%s}`, id, 1000+id, anime)
			}
			return fmt.Sprintf(`{"IDs":{"ID":%d,"AniDB":%d}}`, id, 1000+id)
		})
		series, err := client.AllSeries(context.Background(), 10)
		if err != nil {
			t.Fatal(err)
		}
		for _, item := range series {
			if item.AniDB == nil || item.AniDB.ID != 1000+item.IDs.ID {
				t.Fatalf("Shoko %d: series %d has AniDB data %+v", generation, item.IDs.ID, item.AniDB)
			}
		}
		if want := map[int]int{5: 4, 6: 2}[generation]; len(series) != 150 || len(requests()) != want {
			t.Fatalf("Shoko %d: %d series with %d requests, want %d", generation, len(series), len(requests()), want)
		}
	}
}

// Every known Shoko sends a total. Without one, a short page ends the list.
func TestReadPagesWithoutATotal(t *testing.T) {
	for _, total := range []int{0, 5, 10, 25} {
		items, err := readPages(context.Background(), nil, 10, func(page int) ([]int, int, error) {
			return make([]int, max(min(10, total-(page-1)*10), 0)), 0, nil
		})
		if err != nil || len(items) != total {
			t.Fatalf("%d items, %v, want %d", len(items), err, total)
		}
	}
}

// A page that cannot be read fails the whole list, so a part of it is never
// taken for all of it.
func TestReadPagesFailsWithAnyPage(t *testing.T) {
	client := &Client{concurrency: 4}
	broken := errors.New("connection dropped")
	for page := 1; page <= 5; page++ {
		items, err := readPages(context.Background(), client, 10, func(number int) ([]int, int, error) {
			if number == page {
				return nil, 0, broken
			}
			return make([]int, 10), 50, nil
		})
		if !errors.Is(err, broken) || items != nil {
			t.Fatalf("page %d: %d items, %v", page, len(items), err)
		}
	}
}
