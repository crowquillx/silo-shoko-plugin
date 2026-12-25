// Package shoko contains the small, read-only portion of the Shoko API v3
// model needed by the first VFS milestone. Unknown upstream fields are
// intentionally ignored so dev-server additions do not break the adapter.
//
// Two API generations are supported. Stable servers (5.x) expose import
// folders and integer image IDs; daily servers (6.x) renamed import folders to
// managed folders and address images by UUID. The differences are normalized
// while decoding, so the rest of the plugin sees one model.
//
// The crawl state stores these types as JSON without the fields it does not
// need, so those are left out when empty.
package shoko

import (
	"encoding/json"
	"slices"
	"strings"
	"time"
)

type Version struct {
	Version        string `json:"version"`
	Commit         string `json:"commit"`
	ReleaseDate    string `json:"releaseDate"`
	ReleaseChannel string `json:"releaseChannel"`
}

type VersionSet struct {
	Server Version `json:"server"`
}

// User is a Shoko user account, as /User/Current returns it.
type User struct {
	ID       int    `json:"id"`
	Username string `json:"username"`
	IsAdmin  bool   `json:"isAdmin"`
	// RestrictedTags are the tags whose groups and series Shoko hides from
	// the user.
	RestrictedTags []int `json:"restrictedTags"`
}

type listResult[T any] struct {
	Total int `json:"total"`
	List  []T `json:"list"`
}

type IDs struct {
	ID            int      `json:"id,omitempty"`
	ParentSeries  int      `json:"parentSeries,omitempty"`
	ParentGroup   int      `json:"parentGroup,omitempty"`
	TopLevelGroup int      `json:"topLevelGroup,omitempty"`
	AniDB         int      `json:"aniDB,omitempty"`
	TvDB          []int    `json:"tvDB,omitempty"`
	IMDB          []string `json:"imDB,omitempty"`
	TMDB          TMDBIDs  `json:"tmdb,omitzero"`
}

type TMDBIDs struct {
	Episode []int `json:"episode,omitempty"`
	Movie   []int `json:"movie,omitempty"`
	Show    []int `json:"show,omitempty"`
}

// IsZero leaves the IDs out of JSON when there are none. Shoko sends empty lists
// then, and a record with them is stored as one without.
func (t TMDBIDs) IsZero() bool { return len(t.Episode) == 0 && len(t.Movie) == 0 && len(t.Show) == 0 }

type ManagedFolder struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
	Path string `json:"path"`
}

type Location struct {
	ID              int    `json:"id"`
	FileID          int    `json:"fileId,omitempty"`
	ManagedFolderID int    `json:"managedFolderId"`
	RelativePath    string `json:"relativePath"`
	AbsolutePath    string `json:"absolutePath,omitempty"`
	IsAccessible    bool   `json:"isAccessible"`
	// Daily Shoko groups the locations that are the same file, hard links of
	// each other and symbolic links with the file they lead to. PrimaryID is
	// the ID of the group's primary location, the file itself rather than a
	// link to it. IsPreferredGroup marks the groups to keep rather than
	// duplicates. Stable servers send none of these.
	PrimaryID        int  `json:"primaryId,omitempty"`
	IsPreferredGroup bool `json:"isPreferredGroup,omitempty"`
	IsSymbolicLink   bool `json:"isSymbolicLink,omitempty"`
}

// UnmarshalJSON accepts the import-folder field used by stable servers.
func (l *Location) UnmarshalJSON(data []byte) error {
	type plain Location
	var decoded struct {
		plain
		ImportFolderID int `json:"importFolderId"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*l = Location(decoded.plain)
	if l.ManagedFolderID == 0 {
		l.ManagedFolderID = decoded.ImportFolderID
	}
	return nil
}

type CrossReferencePercentage struct {
	Start int `json:"start"`
	End   int `json:"end"`
	Size  int `json:"size"`
	Group int `json:"group"`
}

type SeriesCrossReferenceIDs struct {
	ID    *int    `json:"id"`
	AniDB int     `json:"aniDB"`
	TMDB  TMDBIDs `json:"tmdb"`
}

type EpisodeCrossReferenceIDs struct {
	ID           *int                     `json:"id"`
	AniDB        int                      `json:"aniDB"`
	TMDB         TMDBIDs                  `json:"tmdb"`
	ReleaseGroup *int                     `json:"releaseGroup,omitempty"`
	ED2K         string                   `json:"ed2k,omitempty"`
	FileSize     int64                    `json:"fileSize,omitempty"`
	Percentage   CrossReferencePercentage `json:"percentage,omitzero"`
	Source       string                   `json:"source,omitempty"`
}

type FileCrossReference struct {
	SeriesID   SeriesCrossReferenceIDs    `json:"seriesId"`
	EpisodeIDs []EpisodeCrossReferenceIDs `json:"episodeIds"`
}

type File struct {
	ID          int                  `json:"id"`
	Size        int64                `json:"size"`
	IsVariation bool                 `json:"isVariation"`
	IsIgnored   bool                 `json:"isIgnored"`
	Locations   []Location           `json:"locations"`
	SeriesIDs   []FileCrossReference `json:"seriesIds"`
	// MetadataCrossReferences lists the entries of any source the file is
	// linked to directly. Daily servers send it since
	// ShokoAnime/ShokoServer@ebb30535; a file linked only to sources other
	// than AniDB has these and no SeriesIDs.
	// The plugin keeps them only for such a file; see UnmarshalJSON.
	MetadataCrossReferences []MetadataCrossReference `json:"metadataCrossReferences,omitempty"`
	Created                 time.Time                `json:"created,omitzero"`
	Updated                 time.Time                `json:"updated"`
}

// UnmarshalJSON keeps a file's direct links only when it has no AniDB link,
// the one case the plugin reads them for, so the crawl state does not store
// them for every file.
func (f *File) UnmarshalJSON(data []byte) error {
	type plain File
	var value plain
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if len(value.SeriesIDs) > 0 {
		value.MetadataCrossReferences = nil
	}
	*f = File(value)
	return nil
}

// MetadataCrossReference is one entry a file is linked to directly. Each ID is
// written <source>://<entity type>/<id>, such as tmdb://episode/1.
type MetadataCrossReference struct {
	IDs []string `json:"ids"`
}

// LinkedOnlyElsewhere reports whether Shoko links the file to entries of
// sources other than AniDB and to no AniDB episode, which the VFS, built
// from AniDB, cannot place.
func (f File) LinkedOnlyElsewhere() bool {
	return len(f.SeriesIDs) == 0 && len(MetadataSources(f.MetadataCrossReferences)) > 0
}

// MetadataSources returns the sources, such as tmdb, that references name, in
// order of first appearance.
func MetadataSources(references []MetadataCrossReference) []string {
	var sources []string
	for _, reference := range references {
		for _, id := range reference.IDs {
			source, _, found := strings.Cut(id, "://")
			source = strings.ToLower(strings.TrimSpace(source))
			if !found || source == "" || slices.Contains(sources, source) {
				continue
			}
			sources = append(sources, source)
		}
	}
	return sources
}

type AnimeMetadata struct {
	ID            int    `json:"id,omitempty"`
	AnimeID       int    `json:"animeId,omitempty"`
	Type          string `json:"type,omitempty"`
	EpisodeNumber int    `json:"episodeNumber,omitempty"`
	AirDate       string `json:"airDate,omitempty"`
	EndDate       string `json:"endDate,omitempty"`
	// EpisodeCount is the number of regular episodes, sent for series.
	EpisodeCount int     `json:"episodeCount,omitempty"`
	Title        string  `json:"title,omitempty"`
	Titles       []Title `json:"titles,omitempty"`
	Rating       *Rating `json:"rating,omitempty"`
	Restricted   bool    `json:"restricted,omitempty"`
}

// Rating is a community score. AniDB series use a MaxValue of 1000 and AniDB
// and TMDB episodes 10.
type Rating struct {
	Value    float64 `json:"value"`
	MaxValue float64 `json:"maxValue"`
	Votes    int64   `json:"votes"`
	Source   string  `json:"source"`
}

// Title is one AniDB title. Type is Main, Official, Short, Synonym, TitleCard,
// KanjiReading or None, and Language is an AniDB code such as x-jat or en.
type Title struct {
	Name      string `json:"name"`
	Language  string `json:"language"`
	Type      string `json:"type"`
	Default   bool   `json:"default"`
	Preferred bool   `json:"preferred"`
}

// Tag is one series tag from /Series/{id}/Tags.
type Tag struct {
	ID       int    `json:"id"`
	ParentID *int   `json:"parentId"`
	Name     string `json:"name"`
	Weight   *int   `json:"weight"`
	Source   string `json:"source"`
}

// Role is one cast or staff credit from /Series/{id}/Cast. RoleName is one of
// Actor, Staff, Studio, Producer, Director, SeriesComposer, CharacterDesign,
// Music or SourceWork.
type Role struct {
	Character   *Person `json:"character"`
	Staff       Person  `json:"staff"`
	RoleName    string  `json:"roleName"`
	RoleDetails string  `json:"roleDetails"`
}

// Person is a credited person, character or company. Type is Person, Company,
// Collaboration, Other or Unknown.
type Person struct {
	ID    *int   `json:"id"`
	Type  string `json:"type"`
	Name  string `json:"name"`
	Image *Image `json:"image"`
}

// TMDBEpisode is the part of a TMDB episode the plugin reads: where it sits in
// its TMDB show. Season 0 holds TMDB's specials.
type TMDBEpisode struct {
	ID            int `json:"ID"`
	ShowID        int `json:"ShowID"`
	SeasonNumber  int `json:"SeasonNumber"`
	EpisodeNumber int `json:"EpisodeNumber"`
}

// TMDBShow is the part of a linked TMDB show the plugin reads.
type TMDBShow struct {
	ContentRatings []ContentRating `json:"contentRatings"`
}

// ContentRating is one country's rating, such as TV-14 for US.
type ContentRating struct {
	Rating  string `json:"rating"`
	Country string `json:"country"`
}

// AirYear returns the AniDB release year when AirDate is a complete ISO date.
// Invalid or unavailable dates deliberately remain unknown instead of
// manufacturing a year that could make Silo trust the wrong metadata match.
func (m *AnimeMetadata) AirYear() int {
	if m == nil {
		return 0
	}
	date, err := time.Parse("2006-01-02", m.AirDate)
	if err != nil {
		return 0
	}
	return date.Year()
}

type Image struct {
	ID           int     `json:"id"`
	UID          string  `json:"uid"`
	Type         string  `json:"type"`
	Source       string  `json:"source"`
	ResourceID   string  `json:"resourceID"`
	ContentType  string  `json:"contentType"`
	Available    bool    `json:"available"`
	Disabled     bool    `json:"disabled"`
	Preferred    bool    `json:"preferred"`
	Desired      bool    `json:"desired"`
	LanguageCode *string `json:"languageCode"`
	Width        *int    `json:"width"`
	Height       *int    `json:"height"`
}

// UnmarshalJSON derives availability on stable servers, which have no
// available field and instead leave relativeFilepath null for images that are
// not stored locally.
func (i *Image) UnmarshalJSON(data []byte) error {
	type plain Image
	var decoded struct {
		plain
		Available        *bool   `json:"available"`
		RelativeFilepath *string `json:"relativeFilepath"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*i = Image(decoded.plain)
	if decoded.Available != nil {
		i.Available = *decoded.Available
	} else {
		i.Available = decoded.RelativeFilepath != nil
	}
	return nil
}

type Images struct {
	Posters   []Image `json:"posters,omitempty"`
	Backdrops []Image `json:"backdrops,omitempty"`
	Banners   []Image `json:"banners,omitempty"`
	Logos     []Image `json:"logos,omitempty"`
	Discs     []Image `json:"discs,omitempty"`
	// Thumbnails holds episode stills on stable servers. Daily servers put an
	// episode's still in Backdrops instead.
	Thumbnails []Image `json:"thumbnails,omitempty"`
}

type GroupIDs struct {
	ID              int  `json:"id"`
	PreferredSeries *int `json:"preferredSeries"`
	MainSeries      int  `json:"mainSeries"`
	MainAnime       int  `json:"mainAnime"`
	ParentGroup     *int `json:"parentGroup"`
	TopLevelGroup   int  `json:"topLevelGroup"`
}

type Group struct {
	IDs         GroupIDs  `json:"ids"`
	Name        string    `json:"name"`
	SortName    string    `json:"sortName,omitempty"`
	Description string    `json:"description,omitempty"`
	Images      Images    `json:"images,omitzero"`
	Created     time.Time `json:"created,omitzero"`
	Updated     time.Time `json:"updated,omitzero"`
}

type Episode struct {
	IDs         IDs            `json:"ids"`
	Name        string         `json:"name,omitempty"`
	Description string         `json:"description,omitempty"`
	Created     time.Time      `json:"created,omitzero"`
	Updated     time.Time      `json:"updated,omitzero"`
	AniDB       *AnimeMetadata `json:"aniDB,omitempty"`
	Images      Images         `json:"images,omitzero"`
	// TMDB is only filled when requested with includeDataFrom=TMDB. It is kept
	// raw and read leniently so a TMDB shape change cannot break decoding.
	TMDB json.RawMessage `json:"tmdb,omitempty"`
	// Watched is when the API key's user last watched the episode, empty when
	// they have not. It is kept as text and read by WatchedAt, so an
	// unexpected date format cannot break decoding.
	Watched string `json:"watched,omitempty"`
	// WatchCount is how many times the API key's user watched the episode.
	WatchCount int `json:"watchCount,omitempty"`
	// HasCustomName is set when a Shoko user named the episode.
	HasCustomName bool `json:"hasCustomName,omitempty"`
}

// WatchedAt returns when the API key's user last watched the episode.
func (e Episode) WatchedAt() (time.Time, bool) {
	value := strings.TrimSpace(e.Watched)
	if value == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.9999999", "2006-01-02T15:04:05"} {
		if parsed, err := time.Parse(layout, value); err == nil {
			// Shoko reports UTC; a time without a zone is read as UTC.
			return parsed.UTC(), !parsed.IsZero()
		}
	}
	return time.Time{}, false
}

// TMDBTitles returns the titles of the linked TMDB episodes, in Shoko's order.
func (e Episode) TMDBTitles() []string {
	if len(e.TMDB) == 0 {
		return nil
	}
	var data struct {
		Episodes []struct {
			Title string `json:"title"`
		} `json:"episodes"`
	}
	if err := json.Unmarshal(e.TMDB, &data); err != nil {
		return nil
	}
	titles := make([]string, 0, len(data.Episodes))
	for _, episode := range data.Episodes {
		titles = append(titles, episode.Title)
	}
	return titles
}

// TMDBRating returns the community rating of the first linked TMDB episode
// that has one.
func (e Episode) TMDBRating() (Rating, bool) {
	if len(e.TMDB) == 0 {
		return Rating{}, false
	}
	var data struct {
		Episodes []struct {
			UserRating *Rating `json:"userRating"`
		} `json:"episodes"`
	}
	if err := json.Unmarshal(e.TMDB, &data); err != nil {
		return Rating{}, false
	}
	for _, episode := range data.Episodes {
		if rating := episode.UserRating; rating != nil && rating.Value > 0 && rating.MaxValue > 0 {
			return *rating, true
		}
	}
	return Rating{}, false
}

type Series struct {
	IDs         IDs            `json:"ids"`
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Created     time.Time      `json:"created,omitzero"`
	Updated     time.Time      `json:"updated,omitzero"`
	AniDB       *AnimeMetadata `json:"aniDB"`
	Images      Images         `json:"images,omitzero"`
}

// Snapshot is the graph consumed by the topology planner.
type Snapshot struct {
	ManagedFolders map[int]ManagedFolder
	Files          []File
	Groups         map[int]Group
	GroupSeries    map[int][]int
	Series         map[int]Series
	Episodes       map[int]Episode
}
