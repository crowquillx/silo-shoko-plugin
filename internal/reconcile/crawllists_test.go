package reconcile

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

var crawledAt = regexp.MustCompile(`(?m)^ "crawled_at": .*\n`)

// crawlResult returns all that a crawl leaves behind, the snapshot file without
// its date, settings and count of tries, the plan and the links.
func crawlResult(t *testing.T, engine *Engine, root string) string {
	t.Helper()
	state, err := loadState(vfs.SnapshotPath(root))
	if err != nil || state == nil {
		t.Fatalf("snapshot = %v, %v", state, err)
	}
	state.UpdatedAt, state.ListTries, state.Fingerprint = time.Time{}, 0, ""
	data, err := json.MarshalIndent(state, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	// Nor may it depend on when the crawl was, which a state can record.
	data = crawledAt.ReplaceAll(data, nil)
	view, err := engine.View()
	if err != nil {
		t.Fatal(err)
	}
	plan, err := json.MarshalIndent(view.Plan, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	// The two engines have roots of their own.
	return strings.NewReplacer(root, "", engine.managedFolderMap[1], "").Replace(string(data) + string(plan) + strings.Join(vfsLinks(t, root), "\n"))
}

// crawl crawls the library in one step and returns the result.
func crawl(t *testing.T, fake *fakeShoko) string {
	t.Helper()
	engine, root := newSweepEngine(t, fake)
	outcome, err := engine.Step(context.Background(), 0)
	if err != nil || !outcome.Complete {
		t.Fatalf("crawl complete = %v, %v", outcome.Complete, err)
	}
	return crawlResult(t, engine, root)
}

// firstDifference shows where two results part.
func firstDifference(got, want string) string {
	left, right := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := range min(len(left), len(right)) {
		if left[i] != right[i] {
			from := max(i-8, 0)
			return fmt.Sprintf("line %d:\n%s\nwant\n%s", i, strings.Join(left[from:i+1], "\n"), strings.Join(right[from:i+1], "\n"))
		}
	}
	return fmt.Sprintf("%d lines, want %d", len(left), len(right))
}

// variedLibrary returns a library with a bit of everything that Shoko can have.
// The same seed gives the same one.
func variedLibrary(seed int64, lists int) *fakeShoko {
	rng := rand.New(rand.NewSource(seed))
	fake := &fakeShoko{
		files: map[int]fakeFile{}, seriesGroup: map[int]int{}, episodes: map[int][2]int{},
		hiddenSeries: map[int]bool{}, unlistedEpisodes: map[int]bool{}, airDates: map[int]string{},
		noAnime: map[int]bool{}, parentGroups: map[int]int{}, memberOrder: rng.Perm(80),
		anidbIDs: true, lists: lists, listCap: 11 + rng.Intn(30),
	}
	groups, odd := 5+rng.Intn(50), 1+rng.Intn(20)
	oneIn := func(n int) bool { return rng.Intn(n*odd) == 0 }
	for series := 1; series <= 30+rng.Intn(40); series++ {
		fake.seriesGroup[series] = 100 + rng.Intn(groups)
		if oneIn(4) {
			fake.seriesGroup[series] = 0
		}
		fake.airDates[series] = fmt.Sprintf("20%02d-0%d-01", rng.Intn(25), 1+rng.Intn(9))
		if oneIn(2) {
			fake.airDates[series] = []string{"", "2010", "2010-05", "2010-05-01", "2010-05-01"}[rng.Intn(5)]
		}
		fake.hiddenSeries[series] = oneIn(5)
		fake.noAnime[series] = oneIn(5)
		for number := 1; number <= rng.Intn(5); number++ {
			episode := series*10 + number
			fake.episodes[episode] = [2]int{series, number}
			fake.unlistedEpisodes[episode] = oneIn(3)
			if oneIn(3) {
				continue // its file is in another folder
			}
			file := fakeFile{path: fmt.Sprintf("%d/%d.mkv", series, episode), series: series, episode: episode}
			if oneIn(3) { // of a series that has moved the episode
				file.series = 1 + rng.Intn(series)
			}
			other := 1 + rng.Intn(series)
			for _, link := range [][2]int{{other, other*10 + 1}, {0, other*10 + 1}, {other, -(other*10 + 1)}, {other, -9999}, {0, -(other*10 + 1)}} {
				if _, ok := fake.episodes[link[1]]; (ok || link[1] < 0) && oneIn(5) && !fake.hiddenSeries[other] {
					file.more = append(file.more, link)
				}
			}
			fake.files[episode] = file
		}
	}
	// Reading any of these by ID ends the crawl.
	for id, file := range fake.files {
		if fake.hiddenSeries[file.series] || fake.hiddenSeries[fake.episodes[file.episode][0]] {
			delete(fake.files, id)
		}
	}
	for group := 100; group < 100+groups; group++ {
		if oneIn(2) {
			fake.parentGroups[group] = 100 + rng.Intn(groups)
		}
	}
	return fake
}

// Whatever the library, a crawl that reads the lists leaves the same snapshot,
// plan and links as one that reads everything by ID, and costs no more than the
// lists themselves on top.
func TestCrawlFromListsMatchesReadingByID(t *testing.T) {
	cheaper := 0
	const seeds = 60
	for seed := range int64(seeds) {
		byID := variedLibrary(seed, 0)
		want := crawl(t, byID)
		for _, lists := range []int{5, 6} {
			fake := variedLibrary(seed, lists)
			if got := crawl(t, fake); got != want {
				t.Fatalf("seed %d, Shoko %d: the crawl from the lists differs at %s", seed, lists, firstDifference(got, want))
			}
			pages := fake.count("/Group") + fake.count("/Series") + fake.count("/Series/AniDB") + fake.count("/Episode")
			if got, limit := fake.total(), byID.total()+pages; got > limit {
				t.Errorf("seed %d, Shoko %d: %d requests, want at most %d", seed, lists, got, limit)
			}
			if fake.total() < byID.total()/2 {
				cheaper++
			}
		}
	}
	if cheaper < seeds/2 {
		t.Errorf("only %d of %d crawls took less than half the requests", cheaper, 2*seeds)
	}
}

// What a list lacks is read by ID and never left out.
func TestCrawlReadsWhatTheListsLack(t *testing.T) {
	want := make([]string, 6)
	for seed := range want {
		want[seed] = crawl(t, variedLibrary(int64(seed), 0))
	}
	for _, kind := range []string{"/Group/", "/Series/", "/Series/AniDB/", "/Episode/"} {
		for _, every := range []int{1, 2, 7} {
			t.Run(fmt.Sprint(kind, every), func(t *testing.T) {
				for seed := range want {
					fake := variedLibrary(int64(seed), 5)
					fake.skipped = map[string]bool{}
					skip := func(id int) { fake.skipped[fmt.Sprint(kind, id)] = id%every == 0 }
					switch kind {
					case "/Group/":
						for _, id := range fake.seriesGroup {
							skip(id)
						}
					case "/Episode/":
						// An episode that no file links to does not matter.
						for _, file := range fake.files {
							skip(file.episode)
							for _, link := range file.more {
								skip(max(link[1], -link[1]))
							}
						}
					default:
						for id := range fake.seriesGroup {
							skip(id)
						}
					}
					if got := crawl(t, fake); got != want[seed] {
						t.Fatalf("seed %d: the crawl differs at %s", seed, firstDifference(got, want[seed]))
					}
				}
			})
		}
	}
}

// Shoko can know the episode of a file by its AniDB ID only when it answers for
// the file, and by its own ID later. If the list lacks it, its series is read.
func TestCrawlReadsAnUnlistedEpisodeKnownByAniDBID(t *testing.T) {
	library := func(lists int) *fakeShoko {
		fake := listedLibrary(lists)
		file := fake.files[10050]
		file.more = [][2]int{{1005, -50}}
		fake.files[10050], fake.episodes[50] = file, [2]int{1005, 2}
		fake.skipped = map[string]bool{"/Episode/50": true}
		return fake
	}
	want := crawl(t, library(0))
	if !strings.Contains(want, "[Shoko Episode=50]") {
		t.Fatal("the episode has no link")
	}
	if got := crawl(t, library(6)); got != want {
		t.Fatalf("the crawl differs at %s", firstDifference(got, want))
	}
}

// Episodes that the list lacks are read with their series, not one at a time.
func TestCrawlReadsUnlistedEpisodesBySeries(t *testing.T) {
	fake := listedLibrary(6)
	fake.skipped = map[string]bool{}
	for number := 2; number <= 9; number++ {
		id := 10050 + number
		fake.episodes[id] = [2]int{1005, number}
		fake.files[id] = fakeFile{path: fmt.Sprintf("%d.mkv", id), series: 1005, episode: id}
		fake.skipped[fmt.Sprint("/Episode/", id)] = true
	}
	crawl(t, fake)
	if series, single := fake.count("/Series/1005/Episode"), fake.count("/Episode/10052"); series != 1 || single != 0 {
		t.Errorf("read the series' episodes %d times and one by itself %d times", series, single)
	}
}

// The cost of a crawl of listedLibrary, which has 42 groups, 46 series and 46
// episodes, 15 to a page.
func TestCrawlFromListsIsCheap(t *testing.T) {
	// The folders, the file list and the lists. Then the group whose series
	// share an air date, by itself and with its series.
	for lists, want := range map[int]int{0: 2 + 1 + 2*46 + 2*42, 5: 2 + 3 + 4 + 4 + 4 + 2, 6: 2 + 3 + 4 + 4 + 2} {
		fake := listedLibrary(lists)
		crawl(t, fake)
		if got := fake.total(); got != want {
			t.Errorf("Shoko %d: the crawl sent %d requests, want %d: %v", lists, got, want, fake.requests)
		}
	}
}

// However a list breaks, the crawl reads the rest by ID.
func TestCrawlSurvivesBrokenLists(t *testing.T) {
	want := crawl(t, listedLibrary(0))
	answers := map[string]func(http.ResponseWriter){
		"server error":  func(w http.ResponseWriter) { w.WriteHeader(http.StatusInternalServerError) },
		"route missing": func(w http.ResponseWriter) { w.WriteHeader(http.StatusNotFound) },
		"forbidden":     func(w http.ResponseWriter) { w.WriteHeader(http.StatusForbidden) },
		"empty list":    func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"total":0,"list":[]}`)) },
		"empty page":    func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"total":46,"list":[]}`)) },
		"no body":       func(http.ResponseWriter) {},
		"proxy page":    func(w http.ResponseWriter) { _, _ = w.Write([]byte("<html>")) },
		"no IDs":        func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"total":2,"list":[{},{}]}`)) },
		"dropped":       func(http.ResponseWriter) { panic(http.ErrAbortHandler) },
	}
	for name, answer := range answers {
		for _, path := range []string{"/Group", "/Series", "/Series/AniDB", "/Episode"} {
			for _, page := range []int{1, 2} {
				t.Run(fmt.Sprintf("%s, %s page %d", name, path, page), func(t *testing.T) {
					t.Parallel()
					fake, hit := listedLibrary(5), false
					fake.onList = func(w http.ResponseWriter, got string, number int) bool {
						if got != path || number != page {
							return false
						}
						fake.update(func() { hit = true })
						answer(w)
						return true
					}
					if got := crawl(t, fake); got != want {
						t.Fatalf("the crawl differs at %s", firstDifference(got, want))
					}
					if !hit {
						t.Fatal("the broken page was not read")
					}
				})
			}
		}
	}
}

// Items added or removed while the pages are read shift the others between
// pages, so some are never listed.
func TestCrawlWhileTheListsShift(t *testing.T) {
	shrink := func(f *fakeShoko) { delete(f.seriesGroup, 1); delete(f.episodes, 10) }
	grow := func(f *fakeShoko) {
		f.seriesGroup[2], f.episodes[20] = 902, [2]int{2, 1}
		f.seriesGroup[2000], f.episodes[20000] = 2000, [2]int{2000, 1}
	}
	for name, shift := range map[string]func(*fakeShoko){
		"shrinking": shrink, "growing": grow, "both": func(f *fakeShoko) { shrink(f); grow(f) },
	} {
		for _, path := range []string{"/Group", "/Series", "/Series/AniDB", "/Episode"} {
			t.Run(name+" "+path, func(t *testing.T) {
				library := func(lists int) *fakeShoko {
					fake := listedLibrary(lists)
					fake.seriesGroup[1], fake.episodes[10] = 901, [2]int{1, 1} // in another folder
					return fake
				}
				fake, shifted := library(5), false
				fake.onList = func(_ http.ResponseWriter, got string, page int) bool {
					if got == path && page > 1 {
						fake.update(func() {
							if !shifted {
								shifted = true
								shift(fake)
							}
						})
					}
					return false
				}
				if got, want := crawl(t, fake), crawl(t, library(0)); got != want {
					t.Fatalf("the crawl differs at %s", firstDifference(got, want))
				}
				if !shifted {
					t.Fatal("the list did not shift")
				}
			})
		}
	}
}

// While daily Shoko's APIv3 is off every route answers 404 with an empty body.
// The crawl fails, and finishes once it is back.
func TestCrawlWithAPIv3TurnedOffMidway(t *testing.T) {
	want := crawl(t, listedLibrary(0))
	for _, path := range []string{"/Group", "/Series", "/Episode"} {
		fake := listedLibrary(6)
		engine, root := newSweepEngine(t, fake)
		fake.onList = func(_ http.ResponseWriter, got string, page int) bool {
			if got == path && page == 2 {
				fake.update(func() { fake.apiOff = true })
			}
			return false
		}
		for range 2 {
			if _, err := engine.Step(context.Background(), 0); err == nil {
				t.Fatal("a crawl succeeded while APIv3 was off")
			}
		}
		fake.update(func() { fake.apiOff, fake.onList = false, nil })
		if outcome, err := engine.Step(context.Background(), 0); err != nil || !outcome.Complete {
			t.Fatalf("crawl complete = %v, %v", outcome.Complete, err)
		}
		if got := crawlResult(t, engine, root); got != want {
			t.Fatalf("the crawl differs at %s", firstDifference(got, want))
		}
	}
}

// On a server with far more series than the mapped folders have, the lists
// would cost more than reading by ID.
func TestCrawlSkipsListsThatCostMoreThanTheySave(t *testing.T) {
	fake := listedLibrary(6)
	fake.listCap = 2
	crawl(t, fake)
	if read := fake.count("/Group") + fake.count("/Series") + fake.count("/Episode"); read != 1 {
		t.Errorf("read %d list pages, want only the one that shows how many there are", read)
	}
	// Of a long list of episodes only the first page is read, but the series
	// and groups are not read by ID.
	fake = listedLibrary(6)
	pages := 0
	fake.onList = func(w http.ResponseWriter, path string, page int) bool {
		if path == "/Episode" {
			fake.update(func() { pages++ })
			fmt.Fprintf(w, `{"total":%d,"list":[{"ids":{"id":1}}]}`, 1+maxEpisodePages)
		}
		return path == "/Episode"
	}
	for id := 2001; id <= 2300; id++ { // enough for more pages than that
		fake.add(id, id)
	}
	crawl(t, fake)
	if got := fake.total(); got != 2+23+24+346+2 || pages != 1 {
		t.Errorf("a crawl with a long list of episodes read %d pages of it and sent %d other requests", pages, got)
	}
	small := &fakeShoko{files: map[int]fakeFile{}, seriesGroup: map[int]int{}, episodes: map[int][2]int{}, lists: 6}
	for id := range 9 {
		small.add(id+1, id+1)
	}
	crawl(t, small)
	if small.count("/Group") != 0 {
		t.Error("read lists for nine series")
	}
}

// Steps that end while the lists are read are few, and then the crawl goes on
// without the lists.
func TestCrawlGivesUpOnSlowLists(t *testing.T) {
	want := crawl(t, listedLibrary(0))
	for slow, wantLists := range map[int]int{1: 2, 5: maxListTries} {
		fake := listedLibrary(6)
		engine, root := newSweepEngine(t, fake)
		var stop context.CancelFunc
		tries := 0
		fake.onList = func(_ http.ResponseWriter, path string, page int) bool {
			if path == "/Episode" && page == 1 {
				fake.update(func() {
					if tries++; tries <= slow {
						stop() // as when the budget ends
					}
				})
			}
			return false
		}
		for complete, steps := false, 0; !complete; steps++ {
			if steps > maxListTries {
				t.Fatal("the crawl does not finish")
			}
			var ctx context.Context
			fake.update(func() { ctx, stop = context.WithCancel(context.Background()) })
			outcome, err := engine.Step(ctx, 0)
			stop()
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			complete = outcome.Complete
		}
		if got := crawlResult(t, engine, root); got != want {
			t.Fatalf("the crawl differs at %s", firstDifference(got, want))
		}
		if tries != wantLists {
			t.Errorf("began to read the episodes %d times, want %d", tries, wantLists)
		}
		if byID := fake.count("/Series/1005/Episode") > 0; byID != (slow > 1) {
			t.Errorf("after %d slow tries, read by ID = %v", slow, byID)
		}
	}
}

// A state left halfway by a version without the lists, or by this one for such
// a version, is finished with nothing read twice.
func TestCrawlWithListsResumesEitherWay(t *testing.T) {
	want := crawl(t, listedLibrary(0))
	for _, order := range [][2]int{{0, 6}, {6, 0}, {6, 6}, {0, 5}} {
		for stopAt := 3; stopAt < 200; stopAt += 9 {
			fake := listedLibrary(order[0])
			engine, root := newSweepEngine(t, fake)
			ctx, stop := context.WithCancel(context.Background())
			left := stopAt
			fake.onRequest = func() {
				if left--; left == 0 {
					stop()
				}
			}
			outcome, _ := engine.Step(ctx, 0)
			stop()
			if outcome.Complete {
				break
			}
			fake.update(func() { fake.onRequest, fake.lists = nil, order[1] })
			if order[0] == 0 { // that version does not count tries
				path := vfs.CrawlStatePath(root)
				state, err := loadState(path)
				if err != nil {
					t.Fatal(err)
				}
				state.ListTries = 0
				if err := saveState(path, state); err != nil {
					t.Fatal(err)
				}
			}
			before := maps.Clone(fake.requests)
			restarted := restartedEngine(t, engine)
			if outcome, err := restarted.Step(context.Background(), 0); err != nil || !outcome.Complete {
				t.Fatalf("%v stopped at request %d: complete = %v, %v", order, stopAt, outcome.Complete, err)
			}
			if got := crawlResult(t, restarted, root); got != want {
				t.Fatalf("%v stopped at request %d: the crawl differs at %s", order, stopAt, firstDifference(got, want))
			}
			if before["/ManagedFolder/1/File"] == 1 && fake.count("/ManagedFolder/1/File") != 1 {
				t.Fatalf("%v stopped at request %d: the files were read again", order, stopAt)
			}
		}
	}
}
