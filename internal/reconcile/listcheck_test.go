package reconcile

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// unchecked returns an engine that crawled the library but has not swept it.
func unchecked(t *testing.T, fake *fakeShoko) (*Engine, string) {
	t.Helper()
	engine, root := newSweepEngine(t, fake)
	if _, err := engine.Step(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	fake.resetRequests()
	return engine, root
}

func sweepOnce(t *testing.T, engine *Engine, fake *fakeShoko) int {
	t.Helper()
	fake.resetRequests()
	if _, err := engine.Sweep(context.Background()); err != nil {
		t.Fatal(err)
	}
	return fake.total()
}

// wrongLists are ways in which lists could differ from the groups and series
// read by themselves without showing it.
var wrongLists = map[string]func(path string, list []any) []any{
	"old group name": func(path string, list []any) []any {
		return relist(list, path == "/Group", func(item map[string]any) { item["Name"] = "Group 1005" }, "IDs", "ID", 1005)
	},
	"old series name": func(path string, list []any) []any {
		return relist(list, path == "/Series", func(item map[string]any) { item["name"] = "Old" }, "ids", "id", 1005)
	},
	"old air date": func(path string, list []any) []any {
		return relist(list, path == "/Series", func(item map[string]any) {
			item["aniDB"].(map[string]any)["airDate"] = "2004-04-04"
		}, "ids", "id", 103)
	},
	"deleted group": func(path string, list []any) []any {
		switch path {
		case "/Group":
			return append(list, map[string]any{"IDs": map[string]any{"ID": 1007}, "Name": "Group 1007", "Size": 1})
		case "/Series":
			return append(list, map[string]any{"ids": map[string]any{"id": 1007, "parentGroup": 1007}, "name": "Series 1007", "aniDB": map[string]any{"airDate": "2020-01-01"}})
		}
		return list
	},
}

func relist(list []any, here bool, change func(map[string]any), ids, key string, id int) []any {
	for _, item := range list {
		if item := item.(map[string]any); here && item[ids].(map[string]any)[key] == id {
			change(item)
		}
	}
	return list
}

// On a server whose lists do not say what the groups say, the first sweep finds
// what they hide, and no later one relies on them.
func TestSweepStopsUsingListsThatAreWrong(t *testing.T) {
	for name, wrong := range wrongLists {
		t.Run(name, func(t *testing.T) {
			fake := listedLibrary(6)
			engine, root := unchecked(t, fake)
			fake.update(func() {
				fake.groupNames[1005] = "Renamed"
				if name == "deleted group" {
					delete(fake.seriesGroup, 1007)
					delete(fake.files, 10070)
				}
				fake.listedAs = wrong
			})
			sweepOnce(t, engine, fake)
			links := strings.Join(vfsLinks(t, root), "\n")
			if !strings.Contains(links, "Renamed (2020)/") || (name == "deleted group") == strings.Contains(links, "Group 1007") {
				t.Fatalf("the first sweep left the links\n%s", links)
			}
			if checkedAt, problem := engine.ListStatus(); !checkedAt.IsZero() || !strings.Contains(problem, "disagree with group") {
				t.Fatalf("list status = %v, %q, want a problem", checkedAt, problem)
			}
			// The rest of the process reads the groups, also a day later.
			for range 2 {
				fake.update(func() { fake.groupNames[1006] += "Again" })
				sweepOnce(t, engine, fake)
				if fake.count("/Group") != 0 || fake.count("/Group/1006") != 1 {
					t.Fatalf("a later sweep still used the lists: %v", fake.requests)
				}
				if links := strings.Join(vfsLinks(t, root), "\n"); !strings.Contains(links, fake.groupNames[1006]+" (2020)/") {
					t.Fatalf("a later sweep missed a change:\n%s", links)
				}
				engine.lists.checkedAt = time.Now().Add(-2 * listCheckInterval)
			}
		})
	}
}

// Lists that were right are checked again after a day, in case the server was
// updated meanwhile.
func TestSweepChecksTheListsDaily(t *testing.T) {
	fake := listedLibrary(6)
	engine, _ := unchecked(t, fake)
	first, second := sweepOnce(t, engine, fake), sweepOnce(t, engine, fake)
	if first < 2*42 || second > 20 {
		t.Fatalf("the first two sweeps sent %d and %d requests", first, second)
	}
	engine.lists.checkedAt = time.Now().Add(-listCheckInterval)
	if again := sweepOnce(t, engine, fake); again != first {
		t.Fatalf("the sweep a day later sent %d requests, want %d", again, first)
	}
	if again := sweepOnce(t, engine, fake); again != second {
		t.Fatalf("the sweep after it sent %d requests, want %d", again, second)
	}
	fake.update(func() { fake.groupNames[1005], fake.listedAs = "Renamed", wrongLists["old group name"] })
	engine.lists.checkedAt = time.Now().Add(-listCheckInterval)
	sweepOnce(t, engine, fake)
	if _, problem := engine.ListStatus(); problem == "" {
		t.Fatal("lists that went wrong are still trusted")
	}
}

// A group that changes between the lists and its own read is not held against
// the lists, however often it does.
func TestChangeDuringTheCheckDoesNotCondemnTheLists(t *testing.T) {
	for _, keepsChanging := range []bool{false, true} {
		t.Run(fmt.Sprint("keeps changing ", keepsChanging), func(t *testing.T) {
			fake := listedLibrary(6)
			engine, root := unchecked(t, fake)
			renames := 0
			fake.update(func() {
				// The groups were listed before the series are.
				fake.onList = func(_ http.ResponseWriter, path string, page int) bool {
					if path == "/Series" && page == 1 && (keepsChanging || renames == 0) {
						renames++
						fake.update(func() { fake.groupNames[1005] = fmt.Sprint("Renamed ", renames) })
					}
					return false
				}
			})
			sweepOnce(t, engine, fake)
			if renames != 1 && !keepsChanging || renames != 2 && keepsChanging {
				t.Fatalf("renamed %d times", renames)
			}
			// What the groups said in the first read counts.
			if links := strings.Join(vfsLinks(t, root), "\n"); !strings.Contains(links, "Renamed 1 (2020)/") {
				t.Fatalf("links =\n%s", links)
			}
			if checkedAt, problem := engine.ListStatus(); checkedAt.IsZero() != keepsChanging || problem != "" {
				t.Fatalf("list status = %v, %q", checkedAt, problem)
			}
			fake.update(func() { fake.onList = nil })
			sweepOnce(t, engine, fake)
			if checkedAt, problem := engine.ListStatus(); checkedAt.IsZero() || problem != "" {
				t.Fatalf("list status once it is quiet = %v, %q", checkedAt, problem)
			}
			if got := sweepOnce(t, engine, fake); got > 20 {
				t.Fatalf("a sweep after the check sent %d requests", got)
			}
		})
	}
}

// Lists that fail while they are checked say nothing about whether they are
// right, so the next sweep checks them.
func TestListsThatFailDuringTheCheckAreCheckedAgain(t *testing.T) {
	fake := listedLibrary(6)
	engine, _ := unchecked(t, fake)
	fake.update(func() {
		fake.onList = func(w http.ResponseWriter, _ string, _ int) bool {
			w.WriteHeader(http.StatusInternalServerError)
			return true
		}
	})
	sweepOnce(t, engine, fake)
	if checkedAt, problem := engine.ListStatus(); !checkedAt.IsZero() || problem != "" {
		t.Fatalf("list status = %v, %q", checkedAt, problem)
	}
	fake.update(func() { fake.onList = nil })
	sweepOnce(t, engine, fake)
	if got := sweepOnce(t, engine, fake); got > 20 {
		t.Fatalf("a sweep after the check sent %d requests", got)
	}
}

// Lists that take the server longer than the groups are left alone until the
// next check.
func TestSweepLeavesSlowListsAlone(t *testing.T) {
	fake := listedLibrary(6)
	engine, _ := crawled(t, fake)
	for _, took := range []time.Duration{slowLists / 2, 2 * slowLists} {
		if err := engine.checkLists(context.Background(), &crawlState{}, &listCheck{took: took}, took/2); err != nil {
			t.Fatal(err)
		}
		slow := took > slowLists
		if _, problem := engine.ListStatus(); (problem != "") != slow {
			t.Fatalf("problem = %q after lists that took %s", problem, took)
		}
		sweepOnce(t, engine, fake)
		if (fake.count("/Group") == 0) != slow {
			t.Fatalf("lists that took %s were used = %v", took, slow)
		}
	}
	engine.lists.checkedAt = time.Now().Add(-listCheckInterval)
	sweepOnce(t, engine, fake)
	if _, problem := engine.ListStatus(); problem != "" {
		t.Fatalf("problem = %q after a quick check", problem)
	}
}
