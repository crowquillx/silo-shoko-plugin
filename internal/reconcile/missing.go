package reconcile

import (
	"fmt"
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
	s.Skipped = append(s.Skipped, fmt.Sprintf("%s %d", kind, id))
}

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

// checkLoss fails when leaving out the skipped entries would take the links of
// more than a few shows whose files Shoko still lists, or of all of them. The
// lists and the lookups then contradict each other, which a server that is
// starting up or that lost its data can cause, and the VFS is kept as it is.
// Files that Shoko no longer lists do not count: those shows were removed.
// The caller holds the VFS lock.
func checkLoss(locked *vfs.Reconciler, state *crawlState, plan topology.Plan) error {
	if len(state.Skipped) == 0 {
		return nil
	}
	keys, err := locked.LinkKeysLocked()
	if err != nil {
		return err
	}
	had, planned := make(map[int]int), make(map[int]int)
	for _, key := range keys {
		had[topology.KeyFileID(key)]++
	}
	for _, entry := range plan.Entries {
		// Without its group, a season would move to a folder of its own.
		if entry.ShokoGroupID != 0 || state.Series[entry.ShokoSeriesID].IDs.ParentGroup == 0 {
			planned[entry.ShokoFileID]++
		}
	}
	all, lost := make(map[int]struct{}), make(map[int]struct{})
	for _, file := range state.Files {
		if had[file.ID] == 0 {
			continue
		}
		for id := range fileSeriesIDs(file) {
			all[id] = struct{}{}
			if planned[file.ID] < had[file.ID] {
				lost[id] = struct{}{}
			}
		}
	}
	emptied := len(plan.Entries) == 0 && len(state.Files) > 0
	if !emptied && (len(lost) == 0 || len(lost) < len(all) && len(lost) <= max(2, len(all)/10)) {
		return nil
	}
	first := state.Skipped[:min(len(state.Skipped), 5)]
	return fmt.Errorf("reconcile: Shoko lists files of shows that it then does not return (such as %s), which would take the links of %d of %d shows, so the VFS is left as it is; check that Shoko has finished starting, and what the API key's user may see", strings.Join(first, ", "), len(lost), len(all))
}
