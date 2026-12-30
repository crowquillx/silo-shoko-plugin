// Package animap reads animap's animap.json (https://github.com/cplieger/animap),
// a weekly mapping of AniDB anime and episodes to TheTVDB episodes and TMDB
// movies, and answers where an AniDB episode lands. It keeps only the anime
// table's placements in memory, not the AniList entries or the AniDB episode
// IDs, and TheTVDB's episode IDs only for specials and the like.
//
// The data is made available under the Open Database License (ODbL) 1.0 and
// its contents under the Database Contents License (DbCL) 1.0.
package animap

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"time"
)

// FormatVersion is the animap.json format this package reads.
const FormatVersion = 2

// maxNumber bounds episode numbers, seasons and counts, as animap does.
const maxNumber = 1 << 20

// ErrInvalid means a document is not an animap.json this package can read.
var ErrInvalid = errors.New("animap: invalid document")

// Kind is an AniDB episode kind.
type Kind uint8

const (
	Regular Kind = iota
	Special
	Credit
	Promotion
	Parody
	Other
	kindCount
)

var kindNames = [kindCount]string{"regular", "special", "credit", "promotion", "parody", "other"}

func (k Kind) String() string {
	if k < kindCount {
		return kindNames[k]
	}
	return fmt.Sprintf("Kind(%d)", uint8(k))
}

// ParseKind reads a kind as animap writes it.
func ParseKind(value string) (Kind, bool) {
	for i, name := range kindNames {
		if value == name {
			return Kind(i), true
		}
	}
	return 0, false
}

// Statement is what the file says about an episode on TheTVDB.
type Statement uint8

const (
	// Unstated means the file names the episode but not where it lands.
	Unstated Statement = iota
	// Nowhere means the episode is on no TheTVDB episode.
	Nowhere
	// Lands means the episode lands on the placements given.
	Lands
)

// Placement is one TheTVDB episode an AniDB episode lands on.
type Placement struct {
	Series  int
	Season  int
	Episode int
	// Default is set when the placement rests only on a default carried over
	// from Anime-Lists, with no stated placement behind it.
	Default bool
	// Shared is set when another AniDB episode lands on the same TheTVDB
	// episode, so the TheTVDB episode is more than this one.
	Shared bool
	// EpisodeID is TheTVDB's ID of the episode, or 0 when the file does not
	// give it. It is kept only for the kinds other than Regular.
	EpisodeID int64
}

// Episode is what the file says about one AniDB episode.
type Episode struct {
	TVDB       Statement
	Placements []Placement
	// Movies are the TMDB movies the episode is, several IDs being records of
	// one work. MovieShared is set when another AniDB episode is the same
	// movie, as with a film AniDB lists in parts.
	Movies      []int
	MovieShared bool
}

// Index answers lookups over one animap.json. It is never changed after
// Parse, so it can be shared.
type Index struct {
	// GeneratedAt is when animap built the file, and Revision the state of
	// its mapping database.
	GeneratedAt time.Time
	Revision    string
	// Notice is the attribution the data's licence asks to be kept.
	Notice string

	rows         []row
	sharedTVDB   map[tvdbEpisode]struct{}
	sharedMovies map[int32]struct{}
}

type tvdbEpisode struct {
	series, season, episode int32
}

type row struct {
	anidb  int32
	tvdb   int32
	listed bool
	last   [kindCount]int32
	runs   []run
}

type run struct {
	kind       Kind
	tvdbStated bool
	start, end int32
	targets    []target
	movies     []int32
}

type target struct {
	series, season, episode int32
	isDefault               bool
	ids                     []int64
}

// Anime returns how many anime the index holds.
func (x *Index) Anime() int {
	if x == nil {
		return 0
	}
	return len(x.rows)
}

// Episode reads where episode number of kind of the AniDB anime lands, by
// animap's reading rule. ok is false when the file cannot say: it has no row
// for the anime, or the number is past the highest the file places of that
// kind and no run names it. The rule reads such a number as one AniDB does
// not list when the row holds AniDB's list, but a caller that knows the
// episode exists, as Shoko does, knows the file predates it.
func (x *Index) Episode(anidbID int, kind Kind, number int) (Episode, bool) {
	if x == nil || anidbID < 1 || anidbID > 1<<31-1 || kind >= kindCount || number < 1 || number > maxNumber {
		return Episode{}, false
	}
	i := sort.Search(len(x.rows), func(i int) bool { return x.rows[i].anidb >= int32(anidbID) })
	if i == len(x.rows) || x.rows[i].anidb != int32(anidbID) {
		return Episode{}, false
	}
	r := &x.rows[i]
	n := int32(number)
	j := sort.Search(len(r.runs), func(j int) bool {
		current := r.runs[j]
		return current.kind > kind || (current.kind == kind && current.end >= n)
	})
	if j < len(r.runs) && r.runs[j].kind == kind && r.runs[j].start <= n {
		return x.read(r, &r.runs[j], n), true
	}
	if n > r.last[kind] {
		return Episode{}, false
	}
	// No run names a number up to the kind's last: it lands nowhere.
	return Episode{TVDB: Nowhere}, true
}

func (x *Index) read(r *row, current *run, n int32) Episode {
	offset := n - current.start
	var out Episode
	switch {
	case len(current.targets) > 0:
		out.TVDB = Lands
		out.Placements = make([]Placement, 0, len(current.targets))
		for _, t := range current.targets {
			key := tvdbEpisode{t.series, t.season, t.episode + offset}
			_, shared := x.sharedTVDB[key]
			placement := Placement{
				Series: int(key.series), Season: int(key.season), Episode: int(key.episode),
				Default: t.isDefault, Shared: shared,
			}
			if int(offset) < len(t.ids) {
				placement.EpisodeID = t.ids[offset]
			}
			out.Placements = append(out.Placements, placement)
		}
	case current.tvdbStated:
		out.TVDB = Nowhere
	case r.tvdb == 0:
		// A row on no TheTVDB series is on TheTVDB only where a run lands.
		out.TVDB = Nowhere
	default:
		out.TVDB = Unstated
	}
	if len(current.movies) > 0 {
		out.Movies = make([]int, len(current.movies))
		for i, id := range current.movies {
			out.Movies[i] = int(id)
			if _, shared := x.sharedMovies[id]; shared {
				out.MovieShared = true
			}
		}
	}
	return out
}

// The document as far as this package reads it. Members it does not know are
// skipped at every level, as the format asks of a reader.
type rawSources struct {
	Mapping *struct {
		Revision string `json:"revision"`
	} `json:"mapping"`
	// The members of the format's earlier shape, which this reader refuses.
	AnimeOfflineDatabase json.RawMessage `json:"anime_offline_database"`
	AnimeLists           json.RawMessage `json:"anime_lists"`
	AniDBMirror          json.RawMessage `json:"anidb_mirror"`
	Overlay              json.RawMessage `json:"overlay"`
}

type rawAttribution struct {
	License         string `json:"license"`
	ContentsLicense string `json:"contents_license"`
	Notice          string `json:"notice"`
}

type rawAnime struct {
	AniDBID        int64            `json:"anidb_id"`
	TVDBID         int64            `json:"tvdb_id"`
	Last           map[string]int64 `json:"last"`
	EpisodesListed bool             `json:"episodes_listed"`
	Episodes       []rawRun         `json:"episodes"`
}

type rawRun struct {
	Kind       string       `json:"kind"`
	Start      int64        `json:"start"`
	End        int64        `json:"end"`
	TVDB       *[]rawTarget `json:"tvdb"`
	TMDBMovies []int64      `json:"tmdb_movies"`
}

type rawTarget struct {
	Series     int64   `json:"series"`
	Season     *int64  `json:"season"`
	Episode    int64   `json:"episode"`
	EpisodeIDs []int64 `json:"episode_ids"`
	Default    bool    `json:"default"`
}

// topMembers are the document's members in the order the format writes them.
var topMembers = []string{"version", "generated_at", "sources", "attribution", "anime", "entries"}

// Parse reads and checks an animap.json. It refuses a document of another
// version or of the format's earlier shape, and one that breaks a rule the
// lookups rely on.
func Parse(r io.Reader) (*Index, error) {
	dec := json.NewDecoder(r)
	dec.UseNumber()
	if err := expectDelim(dec, '{'); err != nil {
		return nil, err
	}
	x := &Index{}
	seen := make(map[string]bool, len(topMembers))
	position := -1
	tvdbCounts := make(map[tvdbEpisode]int32)
	movieCounts := make(map[int32]int32)
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return nil, invalid("read member: %v", err)
		}
		name, _ := token.(string)
		at := slices.Index(topMembers, name)
		if position == -1 && name != "version" {
			return nil, invalid("the first member is %q, not version", name)
		}
		if at >= 0 {
			if seen[name] || at < position {
				return nil, invalid("member %q is out of order or repeated", name)
			}
			seen[name], position = true, at
		}
		switch name {
		case "version":
			var version json.Number
			if err := dec.Decode(&version); err != nil {
				return nil, invalid("version: %v", err)
			}
			if version.String() != fmt.Sprint(FormatVersion) {
				return nil, invalid("version %s, this reader reads %d", version.String(), FormatVersion)
			}
		case "generated_at":
			var value string
			if err := dec.Decode(&value); err != nil {
				return nil, invalid("generated_at: %v", err)
			}
			generated, err := time.Parse(time.RFC3339, value)
			if err != nil {
				return nil, invalid("generated_at %q is not an RFC 3339 time", value)
			}
			if _, offset := generated.Zone(); offset != 0 {
				return nil, invalid("generated_at %q is not in UTC", value)
			}
			x.GeneratedAt = generated.UTC()
		case "sources":
			var sources rawSources
			if err := dec.Decode(&sources); err != nil {
				return nil, invalid("sources: %v", err)
			}
			if sources.AnimeOfflineDatabase != nil || sources.AnimeLists != nil || sources.AniDBMirror != nil || sources.Overlay != nil {
				return nil, invalid("the file has the format's earlier shape")
			}
			if sources.Mapping == nil || sources.Mapping.Revision == "" || len(sources.Mapping.Revision) > 100 {
				return nil, invalid("sources.mapping.revision is missing or too long")
			}
			x.Revision = sources.Mapping.Revision
		case "attribution":
			var attribution rawAttribution
			if err := dec.Decode(&attribution); err != nil {
				return nil, invalid("attribution: %v", err)
			}
			if attribution.License != "ODbL-1.0" || attribution.ContentsLicense != "DbCL-1.0" {
				return nil, invalid("the data's licence is %q and %q, not ODbL-1.0 and DbCL-1.0", attribution.License, attribution.ContentsLicense)
			}
			x.Notice = strings.TrimSpace(attribution.Notice)
		case "anime":
			if err := expectDelim(dec, '['); err != nil {
				return nil, err
			}
			for dec.More() {
				var raw rawAnime
				if err := dec.Decode(&raw); err != nil {
					return nil, invalid("anime row %d: %v", len(x.rows)+1, err)
				}
				parsed, err := convertRow(raw)
				if err != nil {
					return nil, err
				}
				if len(x.rows) > 0 && parsed.anidb <= x.rows[len(x.rows)-1].anidb {
					return nil, invalid("anime %d is out of order", parsed.anidb)
				}
				countLandings(parsed, tvdbCounts, movieCounts)
				x.rows = append(x.rows, parsed)
			}
			if err := expectDelim(dec, ']'); err != nil {
				return nil, err
			}
		case "entries":
			// The AniList entries are not needed. Decoding them into empty
			// structs checks their syntax without keeping them.
			var entries []struct{}
			if err := dec.Decode(&entries); err != nil {
				return nil, invalid("entries: %v", err)
			}
		default:
			// A member a newer file may add.
			var skip json.RawMessage
			if err := dec.Decode(&skip); err != nil {
				return nil, invalid("member %q: %v", name, err)
			}
		}
	}
	if err := expectDelim(dec, '}'); err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, invalid("data after the document")
	}
	for _, name := range topMembers {
		if !seen[name] {
			return nil, invalid("member %q is missing", name)
		}
	}
	x.rows = append([]row(nil), x.rows...) // drop the capacity append left over
	x.sharedTVDB = make(map[tvdbEpisode]struct{})
	for key, count := range tvdbCounts {
		if count > 1 {
			x.sharedTVDB[key] = struct{}{}
		}
	}
	x.sharedMovies = make(map[int32]struct{})
	for id, count := range movieCounts {
		if count > 1 {
			x.sharedMovies[id] = struct{}{}
		}
	}
	return x, nil
}

func expectDelim(dec *json.Decoder, want json.Delim) error {
	token, err := dec.Token()
	if err != nil {
		return invalid("expected %q: %v", want, err)
	}
	if delim, ok := token.(json.Delim); !ok || delim != want {
		return invalid("expected %q, found %v", want, token)
	}
	return nil
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalid, fmt.Sprintf(format, args...))
}

func inRange(value int64, low int64) bool {
	return value >= low && value <= maxNumber
}

func convertRow(raw rawAnime) (row, error) {
	if raw.AniDBID < 1 || raw.AniDBID > 1<<31-1 {
		return row{}, invalid("anime row with anidb_id %d", raw.AniDBID)
	}
	out := row{anidb: int32(raw.AniDBID), listed: raw.EpisodesListed}
	if raw.TVDBID != 0 {
		if raw.TVDBID < 1 || raw.TVDBID > 1<<31-1 {
			return row{}, invalid("anime %d: tvdb_id %d", raw.AniDBID, raw.TVDBID)
		}
		out.tvdb = int32(raw.TVDBID)
	}
	for name, value := range raw.Last {
		kind, ok := ParseKind(name)
		if !ok {
			continue // a kind a newer file may add
		}
		if !inRange(value, 1) {
			return row{}, invalid("anime %d: last %s is %d", raw.AniDBID, name, value)
		}
		out.last[kind] = int32(value)
	}
	out.runs = make([]run, 0, len(raw.Episodes))
	for _, rawRun := range raw.Episodes {
		converted, err := convertRun(raw.AniDBID, out.tvdb, rawRun)
		if err != nil {
			return row{}, err
		}
		if n := len(out.runs); n > 0 {
			previous := out.runs[n-1]
			if converted.kind < previous.kind || (converted.kind == previous.kind && converted.start <= previous.end) {
				return row{}, invalid("anime %d: runs out of order or overlapping at %s %d", raw.AniDBID, converted.kind, converted.start)
			}
		}
		out.runs = append(out.runs, converted)
	}
	return out, nil
}

func convertRun(anidbID int64, rowTVDB int32, raw rawRun) (run, error) {
	kind, ok := ParseKind(raw.Kind)
	if !ok {
		return run{}, invalid("anime %d: run of kind %q", anidbID, raw.Kind)
	}
	if !inRange(raw.Start, 1) || !inRange(raw.End, raw.Start) {
		return run{}, invalid("anime %d: run %s %d-%d", anidbID, raw.Kind, raw.Start, raw.End)
	}
	out := run{kind: kind, start: int32(raw.Start), end: int32(raw.End)}
	span := raw.End - raw.Start
	if raw.TVDB != nil {
		out.tvdbStated = true
		if len(*raw.TVDB) == 0 && rowTVDB == 0 {
			return run{}, invalid("anime %d: empty tvdb on a row with no tvdb_id", anidbID)
		}
		out.targets = make([]target, 0, len(*raw.TVDB))
		for _, t := range *raw.TVDB {
			series := int64(rowTVDB)
			if t.Series != 0 {
				if t.Series < 1 || t.Series > 1<<31-1 || t.Series == int64(rowTVDB) {
					return run{}, invalid("anime %d: target series %d", anidbID, t.Series)
				}
				series = t.Series
			}
			if series == 0 {
				return run{}, invalid("anime %d: target without a series on a row with no tvdb_id", anidbID)
			}
			if t.Season == nil || !inRange(*t.Season, 0) || !inRange(t.Episode, 1) || t.Episode+span > maxNumber {
				return run{}, invalid("anime %d: target season or episode out of range", anidbID)
			}
			converted := target{
				series: int32(series), season: int32(*t.Season), episode: int32(t.Episode), isDefault: t.Default,
			}
			if kind != Regular && int64(len(t.EpisodeIDs)) == span+1 {
				converted.ids = t.EpisodeIDs
			}
			out.targets = append(out.targets, converted)
		}
	}
	if raw.TMDBMovies != nil {
		if len(raw.TMDBMovies) == 0 {
			return run{}, invalid("anime %d: empty tmdb_movies", anidbID)
		}
		out.movies = make([]int32, len(raw.TMDBMovies))
		for i, id := range raw.TMDBMovies {
			if id < 1 || id > 1<<31-1 {
				return run{}, invalid("anime %d: tmdb movie %d", anidbID, id)
			}
			out.movies[i] = int32(id)
		}
	}
	return out, nil
}

// countLandings counts the AniDB episodes on each TheTVDB episode and each
// TMDB movie, so a lookup can tell when one is shared.
func countLandings(r row, tvdb map[tvdbEpisode]int32, movies map[int32]int32) {
	for _, current := range r.runs {
		length := current.end - current.start + 1
		for _, t := range current.targets {
			for i := int32(0); i < length; i++ {
				tvdb[tvdbEpisode{t.series, t.season, t.episode + i}]++
			}
		}
		for _, id := range current.movies {
			movies[id] += length
		}
	}
}
