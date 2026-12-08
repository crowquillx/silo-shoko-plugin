package animap

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func loadFixture(t *testing.T) *Index {
	t.Helper()
	f, err := os.Open("testdata/animap.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	x, err := Parse(f)
	if err != nil {
		t.Fatal(err)
	}
	return x
}

func TestParseFixture(t *testing.T) {
	x := loadFixture(t)
	if x.Anime() != 5 || x.Runs() != 11 {
		t.Fatalf("anime = %d, runs = %d", x.Anime(), x.Runs())
	}
	if !x.GeneratedAt.Equal(time.Date(2026, 12, 7, 9, 10, 22, 0, time.UTC)) || x.Revision != "test" || x.Notice != "Test notice." {
		t.Fatalf("index = %+v", x)
	}
}

func TestEpisodeReadingRule(t *testing.T) {
	x := loadFixture(t)
	lands := func(placements ...Placement) Episode { return Episode{TVDB: Lands, Placements: placements} }
	for _, test := range []struct {
		name   string
		anime  int
		kind   Kind
		number int
		want   Episode
		ok     bool
	}{
		{"regular", 100, Regular, 1, lands(Placement{Series: 5000, Season: 1, Episode: 1}), true},
		{"later in a run", 100, Regular, 2, lands(Placement{Series: 5000, Season: 1, Episode: 2}), true},
		{"double episode", 100, Regular, 3, lands(Placement{Series: 5000, Season: 1, Episode: 3}, Placement{Series: 5000, Season: 1, Episode: 4}), true},
		{"default", 100, Regular, 4, lands(Placement{Series: 5000, Season: 1, Episode: 5, Default: true}), true},
		{"special in season 0", 100, Special, 1, lands(Placement{Series: 5000, Season: 0, Episode: 3}), true},
		{"special on another series", 100, Special, 2, lands(Placement{Series: 6000, Season: 0, Episode: 7}), true},
		{"stated nowhere", 100, Credit, 1, Episode{TVDB: Nowhere}, true},
		{"past last", 100, Regular, 5, Episode{}, false},
		{"kind with no last", 100, Parody, 1, Episode{}, false},
		{"shared TVDB episode", 101, Regular, 1, lands(Placement{Series: 5000, Season: 2, Episode: 1, Shared: true}), true},
		{"gap within last", 101, Regular, 3, Episode{TVDB: Nowhere}, true},
		{"movie on no series", 102, Regular, 1, Episode{TVDB: Nowhere, Movies: []int{777}}, true},
		{"movie in parts", 103, Regular, 2, Episode{TVDB: Nowhere, Movies: []int{888}, MovieShared: true}, true},
		{"unstated", 104, Regular, 1, Episode{TVDB: Unstated}, true},
		{"unknown anime", 99, Regular, 1, Episode{}, false},
		{"number below 1", 100, Regular, 0, Episode{}, false},
	} {
		got, ok := x.Episode(test.anime, test.kind, test.number)
		if ok != test.ok || !reflect.DeepEqual(normalize(got), normalize(test.want)) {
			t.Errorf("%s: got %+v, %v; want %+v, %v", test.name, got, ok, test.want, test.ok)
		}
	}
}

// normalize treats empty and nil lists alike.
func normalize(e Episode) Episode {
	if len(e.Placements) == 0 {
		e.Placements = nil
	}
	if len(e.Movies) == 0 {
		e.Movies = nil
	}
	return e
}

func TestParseRefuses(t *testing.T) {
	data, err := os.ReadFile("testdata/animap.json")
	if err != nil {
		t.Fatal(err)
	}
	fixture := string(data)
	for _, test := range []struct {
		name string
		doc  string
	}{
		{"another version", strings.Replace(fixture, `"version":2`, `"version":3`, 1)},
		{"version not first", strings.Replace(fixture, `{"version":2,"generated_at":"2026-12-07T09:10:22Z",`, `{"generated_at":"2026-12-07T09:10:22Z","version":2,`, 1)},
		{"earlier shape", strings.Replace(fixture, `"anidb":{"titles_dump":"2026-12-07"}`, `"anime_lists":{}`, 1)},
		{"another licence", strings.Replace(fixture, `"license":"ODbL-1.0"`, `"license":"CC0-1.0"`, 1)},
		{"time not in UTC", strings.Replace(fixture, `09:10:22Z`, `09:10:22+02:00`, 1)},
		{"anime out of order", strings.Replace(fixture, `{"anidb_id":101,`, `{"anidb_id":100,`, 1)},
		{"overlapping runs", strings.Replace(fixture, `{"kind":"regular","start":3,"end":3,`, `{"kind":"regular","start":2,"end":3,`, 1)},
		{"unknown kind", strings.Replace(fixture, `{"kind":"credit"`, `{"kind":"opening"`, 1)},
		{"target on its own row's series", strings.Replace(fixture, `"series":6000`, `"series":5000`, 1)},
		{"target with no series on a row with none", strings.Replace(fixture, `"tmdb_movies":[777]`, `"tvdb":[{"season":1,"episode":1}]`, 1)},
		{"truncated", fixture[:len(fixture)/2]},
		{"anime missing", strings.Replace(fixture, `"anime":[`, `"animes":[`, 1)},
	} {
		if _, err := Parse(strings.NewReader(test.doc)); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v", test.name, err)
		}
	}
}
