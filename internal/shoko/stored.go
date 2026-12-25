package shoko

import (
	"encoding/json"
	"strings"
	"time"
)

// Snapshot is the graph consumed by the topology planner. It holds the stored
// types below and not what Shoko sent, so its size follows what the plugin
// reads and not how much metadata Shoko has.
//
// The stored types are what the crawl state, the snapshot of the last commit
// and a dry run keep of each entry. They have only the fields that are kept, so
// code that reads any other field of a stored entry does not compile. A field
// that such code needs has to be added here, set in Stored, and stateVersion in
// internal/reconcile raised, as older files do not have it. The JSON names are
// those of the whole types, since versions up to 0.9.2 stored those.
type Snapshot struct {
	ManagedFolders map[int]ManagedFolder
	Files          []StoredFile
	Groups         map[int]StoredGroup
	GroupSeries    map[int][]int
	Series         map[int]StoredSeries
	Episodes       map[int]StoredEpisode
}

// StoredFile is what decides a file's links. The TMDB IDs in SeriesIDs and
// Updated are there for the sweep, which re-reads a file's series when they
// differ.
type StoredFile struct {
	ID                      int                      `json:"id"`
	Size                    int64                    `json:"size"`
	IsVariation             bool                     `json:"isVariation"`
	IsIgnored               bool                     `json:"isIgnored"`
	Locations               []StoredLocation         `json:"locations,omitempty"`
	SeriesIDs               []StoredFileReference    `json:"seriesIds,omitempty"`
	MetadataCrossReferences []MetadataCrossReference `json:"metadataCrossReferences,omitempty"`
	Updated                 time.Time                `json:"updated"`
}

// StoredLocation is a Location; see there.
type StoredLocation struct {
	ID               int    `json:"id"`
	ManagedFolderID  int    `json:"managedFolderId"`
	RelativePath     string `json:"relativePath"`
	IsAccessible     bool   `json:"isAccessible"`
	PrimaryID        int    `json:"primaryId,omitempty"`
	IsPreferredGroup bool   `json:"isPreferredGroup,omitempty"`
	IsSymbolicLink   bool   `json:"isSymbolicLink,omitempty"`
}

type StoredFileReference struct {
	SeriesID   SeriesCrossReferenceIDs  `json:"seriesId"`
	EpisodeIDs []StoredEpisodeReference `json:"episodeIds,omitempty"`
}

type StoredEpisodeReference struct {
	ID    *int    `json:"id"`
	AniDB int     `json:"aniDB"`
	TMDB  TMDBIDs `json:"tmdb"`
}

// StoredSeries has the season metadata too: a series that has left its group
// is described from the snapshot until the VFS follows.
type StoredSeries struct {
	IDs         IDs                `json:"ids"`
	Name        string             `json:"name"`
	Description string             `json:"description"`
	AniDB       *StoredSeriesAnime `json:"aniDB"`
	Images      StoredImages       `json:"images"`
}

type StoredSeriesAnime struct {
	Type    string `json:"type"`
	AirDate string `json:"airDate"`
	Title   string `json:"title"`
	// MainTitles are the titles of type Main.
	MainTitles []Title `json:"titles"`
}

type StoredImages struct {
	Posters   []Image `json:"posters"`
	Backdrops []Image `json:"backdrops"`
}

type StoredGroup struct {
	IDs  GroupIDs `json:"ids"`
	Name string   `json:"name"`
}

type StoredEpisode struct {
	IDs   IDs                 `json:"ids"`
	AniDB *StoredEpisodeAnime `json:"aniDB"`
}

type StoredEpisodeAnime struct {
	ID            int    `json:"id"`
	AnimeID       int    `json:"animeId"`
	Type          string `json:"type"`
	EpisodeNumber int    `json:"episodeNumber"`
}

func (f File) Stored() StoredFile {
	stored := StoredFile{
		ID:                      f.ID,
		Size:                    f.Size,
		IsVariation:             f.IsVariation,
		IsIgnored:               f.IsIgnored,
		MetadataCrossReferences: f.MetadataCrossReferences,
		Updated:                 f.Updated,
	}
	for _, location := range f.Locations {
		stored.Locations = append(stored.Locations, StoredLocation{
			ID:               location.ID,
			ManagedFolderID:  location.ManagedFolderID,
			RelativePath:     location.RelativePath,
			IsAccessible:     location.IsAccessible,
			PrimaryID:        location.PrimaryID,
			IsPreferredGroup: location.IsPreferredGroup,
			IsSymbolicLink:   location.IsSymbolicLink,
		})
	}
	for _, reference := range f.SeriesIDs {
		var episodes []StoredEpisodeReference
		for _, episode := range reference.EpisodeIDs {
			episodes = append(episodes, StoredEpisodeReference{ID: episode.ID, AniDB: episode.AniDB, TMDB: episode.TMDB})
		}
		stored.SeriesIDs = append(stored.SeriesIDs, StoredFileReference{SeriesID: reference.SeriesID, EpisodeIDs: episodes})
	}
	return stored
}

func (s Series) Stored() StoredSeries {
	stored := StoredSeries{
		IDs:         s.IDs,
		Name:        s.Name,
		Description: s.Description,
		Images:      s.Images.Stored(),
	}
	if s.AniDB != nil {
		stored.AniDB = &StoredSeriesAnime{Type: s.AniDB.Type, AirDate: s.AniDB.AirDate, Title: s.AniDB.Title, MainTitles: mainTitles(s.AniDB.Titles)}
	}
	return stored
}

func mainTitles(titles []Title) []Title {
	var main []Title
	for _, title := range titles {
		if strings.EqualFold(title.Type, "main") {
			main = append(main, title)
		}
	}
	return main
}

// UnmarshalJSON drops the other titles versions up to 0.9.2 stored.
func (a *StoredSeriesAnime) UnmarshalJSON(data []byte) error {
	type plain StoredSeriesAnime
	var value plain
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	value.MainTitles = mainTitles(value.MainTitles)
	*a = StoredSeriesAnime(value)
	return nil
}

func (i Images) Stored() StoredImages {
	return StoredImages{Posters: i.Posters, Backdrops: i.Backdrops}
}

func (g Group) Stored() StoredGroup {
	return StoredGroup{IDs: g.IDs, Name: g.Name}
}

func (e Episode) Stored() StoredEpisode {
	stored := StoredEpisode{IDs: e.IDs}
	if e.AniDB != nil {
		stored.AniDB = &StoredEpisodeAnime{ID: e.AniDB.ID, AnimeID: e.AniDB.AnimeID, Type: e.AniDB.Type, EpisodeNumber: e.AniDB.EpisodeNumber}
	}
	return stored
}

// LinkedOnlyElsewhere reports whether Shoko links the file to entries of
// sources other than AniDB and to no AniDB episode, which the VFS, built
// from AniDB, cannot place.
func (f StoredFile) LinkedOnlyElsewhere() bool {
	return len(f.SeriesIDs) == 0 && len(MetadataSources(f.MetadataCrossReferences)) > 0
}

// AirYear is AnimeMetadata.AirYear for a stored series.
func (a *StoredSeriesAnime) AirYear() int {
	if a == nil {
		return 0
	}
	return airYear(a.AirDate)
}
