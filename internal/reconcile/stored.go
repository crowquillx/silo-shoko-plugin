package reconcile

import (
	"strings"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// The stored functions return what the crawl state and the snapshot keep of an
// entry read from Shoko, so their size follows what the plugin reads from them
// and not how much metadata Shoko has. Everything put in a crawlState goes
// through them. They may change the entry they are given, and running one again
// on its own result changes nothing. A field that a reader of the state or of
// a View starts to use must be added here.

// storedFile keeps what decides a file's links. The TMDB IDs and the time of
// the last update are kept for Sweep, which re-reads a file's series when they
// differ.
func storedFile(file shoko.File) shoko.File {
	for i, location := range file.Locations {
		location.FileID, location.AbsolutePath = 0, ""
		file.Locations[i] = location
	}
	for _, reference := range file.SeriesIDs {
		for i, episode := range reference.EpisodeIDs {
			reference.EpisodeIDs[i] = shoko.EpisodeCrossReferenceIDs{ID: episode.ID, AniDB: episode.AniDB, TMDB: episode.TMDB}
		}
	}
	return shoko.File{
		ID:                      file.ID,
		Size:                    file.Size,
		IsVariation:             file.IsVariation,
		IsIgnored:               file.IsIgnored,
		Locations:               file.Locations,
		SeriesIDs:               file.SeriesIDs,
		MetadataCrossReferences: file.MetadataCrossReferences,
		Updated:                 file.Updated,
	}
}

func storedFiles(files []shoko.File) []shoko.File {
	for i, file := range files {
		files[i] = storedFile(file)
	}
	return files
}

// storedSeries keeps the season metadata too. A series that has left its group
// is described from the snapshot until the VFS follows; see GroupMembers.
func storedSeries(series shoko.Series) shoko.Series {
	stored := shoko.Series{
		IDs:         series.IDs,
		Name:        series.Name,
		Description: series.Description,
		Images:      shoko.Images{Posters: series.Images.Posters, Backdrops: series.Images.Backdrops},
	}
	if anime := series.AniDB; anime != nil {
		stored.AniDB = &shoko.AnimeMetadata{
			ID:      anime.ID,
			Type:    anime.Type,
			AirDate: anime.AirDate,
			Title:   anime.Title,
		}
		// Seasons with the same name are told apart by the main title.
		for _, title := range anime.Titles {
			if strings.EqualFold(title.Type, "main") {
				stored.AniDB.Titles = append(stored.AniDB.Titles, title)
			}
		}
	}
	return stored
}

func storedGroup(group shoko.Group) shoko.Group {
	return shoko.Group{IDs: group.IDs, Name: group.Name}
}

func storedEpisode(episode shoko.Episode) shoko.Episode {
	stored := shoko.Episode{IDs: episode.IDs}
	if anime := episode.AniDB; anime != nil {
		stored.AniDB = &shoko.AnimeMetadata{
			ID:            anime.ID,
			AnimeID:       anime.AnimeID,
			Type:          anime.Type,
			EpisodeNumber: anime.EpisodeNumber,
		}
	}
	return stored
}
