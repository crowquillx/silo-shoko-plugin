package reconcile

import (
	"fmt"
	"slices"
	"strings"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/topology"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// isMissing reports whether err means that Shoko has no such entry, or none the
// API key's user may see, so that the entry is left out. The file list that
// named it may be older than that, and failing would ask for it on every later
// step of a crawl. Any other refusal fails the lookup.
func isMissing(err error) bool {
	return shoko.IsGone(err)
}

func (s *crawlState) skip(kind string, id int) {
	if !s.skipped(kind, id) {
		s.Skipped = append(s.Skipped, skippedEntry(kind, id))
	}
}

func (s *crawlState) skipped(kind string, id int) bool {
	return slices.Contains(s.Skipped, skippedEntry(kind, id))
}

func skippedEntry(kind string, id int) string { return fmt.Sprintf("%s %d", kind, id) }

// recheck sends a crawl that left entries out back to read the folders and
// file lists again, which may have been saved long ago, and then those entries.
// What it read otherwise is kept.
func (e *Engine) recheck(state *crawlState) {
	fresh := e.newState()
	state.Rechecked = true
	state.Skipped = nil
	state.Phase, state.FolderIndex = fresh.Phase, fresh.FolderIndex
	state.NextFilePage, state.FolderFiles, state.Files = fresh.NextFilePage, fresh.FolderFiles, fresh.Files
	for id := range state.SeriesDone {
		if _, known := state.Series[id]; !known {
			delete(state.SeriesDone, id)
		}
	}
	for id := range state.GroupDone {
		if _, known := state.Groups[id]; !known {
			delete(state.GroupDone, id)
		}
	}
	for id := range state.EpisodeDone {
		if _, known := state.Episodes[id]; !known {
			delete(state.EpisodeDone, id)
		}
	}
}

// maxLostShows is how many series may lose their links at once, whatever the
// size of the library, to entries that Shoko lists but does not return.
const maxLostShows = 2

// checkLoss fails when leaving out the skipped entries would take the links of
// more than a few series whose files Shoko still lists, or of all of them. The
// lists and the lookups then contradict each other, which a server that is
// starting up or that lost its data can cause, and the VFS is kept as it is.
// Files that Shoko no longer lists do not count, as those shows were removed,
// unless it lists no files at all. The caller holds the VFS lock.
func checkLoss(locked *vfs.Reconciler, state *crawlState, plan topology.Plan) error {
	if len(state.Skipped) == 0 && len(state.Files) > 0 {
		return nil
	}
	links, err := locked.LinksLocked()
	if err != nil {
		return err
	}
	if len(state.Files) == 0 {
		had := make(map[int]struct{})
		for _, path := range links {
			had[topology.PathSeriesID(path)] = struct{}{}
		}
		if len(had) <= maxLostShows {
			return nil
		}
		return fmt.Errorf("reconcile: Shoko lists no files, which would empty the VFS of %d series, so it is left as it is; check that Shoko has its data and that its folders are the ones in the managed-folder map. "+acceptLoss, len(had))
	}
	skipped := make(map[string]bool, len(state.Skipped))
	for _, entry := range state.Skipped {
		skipped[entry] = true
	}
	files := make(map[int]shoko.File, len(state.Files))
	for _, file := range state.Files {
		files[file.ID] = file
	}
	planned := make(map[string]topology.Entry, len(plan.Entries))
	for _, entry := range plan.Entries {
		planned[entry.StableKey] = entry
	}
	all, lost := make(map[int]struct{}), make(map[int]struct{})
	for key, path := range links {
		fileID, episodeID := topology.KeyIDs(key)
		file, listed := files[fileID]
		if !listed {
			continue
		}
		seriesID := topology.PathSeriesID(path)
		all[seriesID] = struct{}{}
		// Without its group, a season moves to a folder of its own. One that
		// already is in such a folder has nothing more to lose.
		if entry, kept := planned[key]; kept && (entry.ShokoGroupID != 0 || !topology.PathHasGroup(path)) {
			continue
		}
		if skipped[skippedEntry("episode", episodeID)] || explainsLoss(state, skipped, file) {
			lost[seriesID] = struct{}{}
		}
	}
	if len(plan.Entries) > 0 && (len(lost) == 0 || len(lost) < len(all) && len(lost) <= max(maxLostShows, len(all)/10)) {
		return nil
	}
	first := state.Skipped[:min(len(state.Skipped), 5)]
	return fmt.Errorf("reconcile: Shoko lists files of series that it then does not return (such as %s), which would take the links of %d of %d series, so the VFS is left as it is; check that Shoko has finished starting, and what the API key's user may see. "+acceptLoss, strings.Join(first, ", "), len(lost), len(all))
}

const acceptLoss = "If the loss is right, delete the VFS output root and run the reconcile task to build it again"

// explainsLoss reports whether a series the file is linked to now was left
// out, or its group was. The one its link belonged to does not count: a file
// that moved to another series is not lost.
func explainsLoss(state *crawlState, skipped map[string]bool, file shoko.File) bool {
	for id := range fileSeriesIDs(file) {
		if skipped[skippedEntry("series", id)] || skipped[skippedEntry("group", state.Series[id].IDs.ParentGroup)] {
			return true
		}
	}
	return false
}
