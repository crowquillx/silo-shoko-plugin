package reconcile

import "github.com/crowquillx/silo-shoko-plugin/internal/shoko"

// The stored functions return what a crawlState keeps of an entry read from
// Shoko; see shoko.Snapshot.

func storedFile(file shoko.File) shoko.StoredFile { return file.Stored() }

func storedFiles(files []shoko.File) []shoko.StoredFile {
	stored := make([]shoko.StoredFile, 0, len(files))
	for _, file := range files {
		stored = append(stored, file.Stored())
	}
	return stored
}

func storedSeries(series shoko.Series) shoko.StoredSeries { return series.Stored() }

func storedGroup(group shoko.Group) shoko.StoredGroup { return group.Stored() }

func storedEpisode(episode shoko.Episode) shoko.StoredEpisode { return episode.Stored() }
