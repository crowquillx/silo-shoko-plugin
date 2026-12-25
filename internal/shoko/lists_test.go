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
	"time"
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
		items, err := readPages(context.Background(), nil, 4, 10, func(page int) ([]int, int, error) {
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
		items, err := readPages(context.Background(), client, 4, 10, func(number int) ([]int, int, error) {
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

// Items added while the pages are read are found if a page reports them, also
// when they are on a page that was already read. A list that never stops
// growing is not read forever.
func TestReadPagesReadsOnWhenTheListGrows(t *testing.T) {
	for name, test := range map[string]struct {
		total  func(reads int) int
		pages  int
		reads  int
		items  int
		tooBig bool
	}{
		"not at all":          {total: func(int) int { return 25 }, pages: 10, reads: 3, items: 25},
		"on the last page":    {total: func(reads int) int { return 25 + 3*min(reads/3, 1) }, pages: 10, reads: 4, items: 28},
		"by whole pages":      {total: func(reads int) int { return 25 + 20*min(reads/3, 1) }, pages: 10, reads: 6, items: 45},
		"after a full page":   {total: func(reads int) int { return 30 + min(reads/3, 1) }, pages: 10, reads: 4, items: 31},
		"with every read":     {total: func(reads int) int { return 20 + reads }, pages: 10, reads: 6, items: 26},
		"beyond what is read": {total: func(reads int) int { return 25 + 20*min(reads/3, 1) }, pages: 4, reads: 3, tooBig: true},
	} {
		t.Run(name, func(t *testing.T) {
			reads := 0
			// One worker, so the reads come in order.
			items, err := readPages(context.Background(), &Client{}, 1, test.pages, func(page int) ([]int, int, error) {
				reads++
				total := test.total(reads)
				var list []int
				for id := (page-1)*10 + 1; id <= min(page*10, total); id++ {
					list = append(list, id)
				}
				return list, total, nil
			})
			if reads != test.reads || errors.Is(err, ErrListTooLong) != test.tooBig || !test.tooBig && err != nil {
				t.Fatalf("%d reads, %v, want %d", reads, err, test.reads)
			}
			if len(items) != test.items {
				t.Fatalf("%d items, want %d: %v", len(items), test.items, items)
			}
			for index, id := range items {
				if id != index+1 {
					t.Fatalf("items = %v", items)
				}
			}
		})
	}
}

// Shoko goes through the whole folder for each page of files, so only a few
// are read at once. A file added meanwhile is still found.
func TestFilesForManagedFolderReadsAFewPagesAtOnce(t *testing.T) {
	var mu sync.Mutex
	open, most, total := 0, 0, 11500
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page, _ := strconv.Atoi(r.URL.Query().Get("page"))
		mu.Lock()
		open++
		most = max(most, open)
		if page == 6 {
			total = 11501
		}
		now := total
		mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		var items []string
		for id := (page-1)*pageSize + 1; id <= min(page*pageSize, now); id++ {
			items = append(items, fmt.Sprintf(`{"ID":%d}`, id))
		}
		mu.Lock()
		open--
		mu.Unlock()
		fmt.Fprintf(w, `{"Total":%d,"List":[%s]}`, now, strings.Join(items, ","))
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	files, err := client.FilesForManagedFolder(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 11501 || files[11500].ID != 11501 {
		t.Fatalf("%d files, want the one added meanwhile too", len(files))
	}
	if most < 2 || most > fileListWorkers {
		t.Fatalf("%d pages were read at once, want up to %d", most, fileListWorkers)
	}
}
