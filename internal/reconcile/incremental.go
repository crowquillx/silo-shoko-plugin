package reconcile

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/topology"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
)

// ErrNoSnapshot means there is no committed crawl for the current settings to
// apply changes to, so only a full crawl can bring the VFS up to date.
var ErrNoSnapshot = errors.New("reconcile: no snapshot of the last crawl")

// ErrCrawlPending means a full crawl has started but not committed. Changes
// are applied after it commits, since it may already have read the old data.
var ErrCrawlPending = errors.New("reconcile: a full crawl is in progress")

// Changes names what Shoko reported changed since the last commit.
type Changes struct {
	// Files are re-read with their episode links. A file Shoko no longer has,
	// or that is no longer in a mapped managed folder, is dropped.
	Files []int
	// Series are re-read with their episodes and their group.
	Series []int
	// Groups are re-read with their member series, for a renamed group or
	// one whose members changed.
	Groups []int
}

// Empty reports whether there is nothing to apply.
func (c Changes) Empty() bool {
	return len(c.Files) == 0 && len(c.Series) == 0 && len(c.Groups) == 0
}

// Merge adds other's IDs to c, without duplicates.
func (c *Changes) Merge(other Changes) {
	for _, id := range other.Files {
		c.Files = appendUnique(c.Files, id)
	}
	for _, id := range other.Series {
		c.Series = appendUnique(c.Series, id)
	}
	for _, id := range other.Groups {
		c.Groups = appendUnique(c.Groups, id)
	}
}

// SnapshotInfo describes the snapshot of the last committed crawl.
type SnapshotInfo struct {
	Exists bool
	// CommittedAt is when the snapshot was last committed to the VFS, or last
	// found to match Shoko by a sweep.
	CommittedAt time.Time
	// CrawledAt is when the last full crawl started, if it had the same
	// Config.Source as this engine, and zero otherwise.
	CrawledAt time.Time
}

// View is the snapshot of the last commit with the plan built from it. It is
// shared between callers and must not be changed.
type View struct {
	Snapshot shoko.Snapshot
	Plan     topology.Plan
	// CommittedAt is when the snapshot was last committed to the VFS, or last
	// found to match Shoko by a sweep.
	CommittedAt time.Time
	// crawledAt is SnapshotInfo.CrawledAt.
	crawledAt time.Time
}

// View returns the snapshot behind the last commit and its plan. It fails
// with ErrNoSnapshot when there is none for the current settings. The file is
// read once per version, usable or not, and without the VFS lock, which a crawl
// holds for long stretches: the file is only ever replaced whole. A file that
// could not be read or decoded is read again on the next call.
func (e *Engine) View() (*View, error) {
	if e == nil || e.reconciler == nil {
		return nil, errors.New("reconcile: engine is not configured")
	}
	path := vfs.SnapshotPath(e.reconciler.Root())
	e.viewMu.Lock()
	defer e.viewMu.Unlock()
	info, err := os.Lstat(path)
	if err != nil {
		e.view = nil
		return nil, ErrNoSnapshot
	}
	if e.view != nil && e.viewStamp == stampOf(info) {
		return e.view, nil
	}
	if e.unusable != nil && stampOf(e.unusable) == stampOf(info) && os.SameFile(e.unusable, info) {
		return nil, ErrNoSnapshot
	}
	state, stamp, err := loadStampedState(path)
	if errors.Is(err, errStaleState) {
		e.unusable = info
		return nil, ErrNoSnapshot
	}
	if err != nil {
		return nil, err
	}
	if state == nil {
		return nil, ErrNoSnapshot
	}
	if state.Fingerprint != e.fingerprint || state.Phase != phaseReady {
		e.unusable = info
		return nil, ErrNoSnapshot
	}
	snapshot := stateSnapshot(state)
	plan, err := e.Plan(snapshot)
	if err != nil {
		return nil, err
	}
	e.view = &View{Snapshot: snapshot, Plan: plan, CommittedAt: time.Unix(0, stamp.modified), crawledAt: e.crawledAt(state)}
	e.viewStamp, e.viewManifest = stamp, fileStamp{}
	return e.view, nil
}

// rememberView keeps the view of a snapshot that was just written, so it is
// not read back from disk. The caller holds the VFS lock.
func (e *Engine) rememberView(locked *vfs.Reconciler, state *crawlState, plan topology.Plan, result vfs.Result) {
	stamp, ok := stampFile(vfs.SnapshotPath(locked.Root()))
	if !ok {
		return
	}
	view := &View{Snapshot: stateSnapshot(state), Plan: plan, CommittedAt: time.Unix(0, stamp.modified), crawledAt: e.crawledAt(state)}
	var manifest fileStamp
	if len(result.Failures) == 0 && (result.Themes == nil || len(result.Themes.Failures) == 0) {
		manifest, _ = stampFile(vfs.ManifestPath(locked.Root()))
	}
	e.viewMu.Lock()
	e.view, e.viewStamp, e.viewManifest, e.unusable = view, stamp, manifest, nil
	e.viewMu.Unlock()
}

// confirm dates the snapshot at path now without writing it again: state, read
// from it, still matches Shoko, so a plugin that restarts soon need not crawl.
// It returns false if the date could not be set. The caller holds the VFS lock
// and has checked that the snapshot is the one in view.
func (e *Engine) confirm(path string, state *crawlState) bool {
	// Held throughout, or View could meet the new date first and read the
	// whole file again.
	e.viewMu.Lock()
	defer e.viewMu.Unlock()
	now := time.Now()
	if err := os.Chtimes(path, now, now); err != nil {
		return false
	}
	stamp, ok := stampFile(path)
	if !ok {
		return false
	}
	// Others may be reading the old view.
	view := *e.view
	view.CommittedAt = time.Unix(0, stamp.modified)
	e.view, e.viewStamp = &view, stamp
	e.applyMu.Lock()
	e.applyState, e.applyStamp = state, stamp
	e.applyMu.Unlock()
	return true
}

// settledPlan returns the plan of the snapshot on disk, and false unless this
// process committed it without a failure, the VFS manifest is still the one it
// wrote, and the saved theme pairs and the change journal are in order.
// Committing the same snapshot again would then change nothing. It
// can otherwise, by trying a link that failed again or by planning with a newer
// version of the plugin. The caller holds the VFS lock.
func (e *Engine) settledPlan(locked *vfs.Reconciler) (topology.Plan, bool) {
	snapshot, haveSnapshot := stampFile(vfs.SnapshotPath(locked.Root()))
	manifest, haveManifest := stampFile(vfs.ManifestPath(locked.Root()))
	e.viewMu.Lock()
	defer e.viewMu.Unlock()
	if !haveSnapshot || !haveManifest || e.view == nil || e.viewStamp != snapshot || e.viewManifest != manifest ||
		!locked.SettledLocked(e.view.Plan.ThemePairs) {
		return topology.Plan{}, false
	}
	return e.view.Plan, true
}

// Snapshot reports whether a snapshot of a committed crawl exists for the
// current settings, and when it was last written.
func (e *Engine) Snapshot(context.Context) (SnapshotInfo, error) {
	view, err := e.View()
	if errors.Is(err, ErrNoSnapshot) {
		return SnapshotInfo{}, nil
	}
	if err != nil {
		return SnapshotInfo{}, err
	}
	return SnapshotInfo{Exists: true, CommittedAt: view.CommittedAt, CrawledAt: view.crawledAt}, nil
}

// crawledAt is SnapshotInfo.CrawledAt. A date in the future, from a clock that
// has been set back since, says nothing about the snapshot's age.
func (e *Engine) crawledAt(state *crawlState) time.Time {
	if e.source == "" || state.Source != e.source || state.CrawledAt.After(time.Now()) {
		return time.Time{}
	}
	return state.CrawledAt
}

// SnapshotData returns the Shoko data behind the last commit, which must not
// be changed. It fails with ErrNoSnapshot when there is none for the current
// settings.
func (e *Engine) SnapshotData(context.Context) (shoko.Snapshot, error) {
	view, err := e.View()
	if err != nil {
		return shoko.Snapshot{}, err
	}
	return view.Snapshot, nil
}

// GroupMembers returns a group's series in the order the VFS numbers its
// seasons, and false when the last commit does not have the group.
func (e *Engine) GroupMembers(groupID int) ([]shoko.Series, bool) {
	view, err := e.View()
	if err != nil {
		return nil, false
	}
	memberIDs, ok := view.Snapshot.GroupSeries[groupID]
	if !ok {
		return nil, false
	}
	members := make([]shoko.Series, 0, len(memberIDs))
	for _, id := range memberIDs {
		if series, known := view.Snapshot.Series[id]; known {
			members = append(members, series)
		}
	}
	return members, true
}

func (e *Engine) loadSnapshot(locked *vfs.Reconciler) (*crawlState, fileStamp, error) {
	state, stamp, err := loadStampedState(vfs.SnapshotPath(locked.Root()))
	if errors.Is(err, errStaleState) {
		return nil, fileStamp{}, ErrNoSnapshot
	}
	if err != nil {
		return nil, fileStamp{}, err
	}
	if state == nil || state.Fingerprint != e.fingerprint || state.Phase != phaseReady {
		return nil, fileStamp{}, ErrNoSnapshot
	}
	return state, stamp, nil
}

// Apply re-reads only what changed from Shoko, updates the snapshot of the
// last crawl, and reconciles the VFS from it. The reconcile compares the whole
// plan with the links on disk, so only links whose path or target changed are
// written and journaled. It fails with ErrNoSnapshot or ErrCrawlPending when a
// full crawl has to run first.
//
// Shoko is read without holding the VFS lock, so scan-source polls are not
// held up by a large batch. If another commit lands meanwhile, the changes
// are read again on top of it.
func (e *Engine) Apply(ctx context.Context, changes Changes) (Outcome, error) {
	return e.update(ctx, false, func(state *crawlState) error {
		return e.refresh(ctx, state, changes)
	})
}

// Sweep brings the snapshot up to date without being told what changed, for
// changes Shoko sent no event for or sent while nobody was listening. It
// reads the file list of every mapped folder and re-reads the files that
// differ, then compares every group with its series, which covers renamed
// groups and series and seasons that were added, removed or reordered. Groups
// are compared with Shoko's lists where those can tell, and re-read where
// they cannot. It costs a fraction of a full crawl, and like Apply only
// touches the links that change. When nothing changed it writes nothing, and only
// moves the snapshot's date. An engine's first sweep also checks every link on
// disk, unless a full crawl did: links may have been deleted while the plugin
// was not running, and a short restart is followed by a sweep, not a crawl.
// Changes to the episodes of a series whose files did not change are left to a
// full crawl. It fails as Apply does.
func (e *Engine) Sweep(ctx context.Context) (Outcome, error) {
	return e.update(ctx, true, func(state *crawlState) error {
		return e.sweep(ctx, state)
	})
}

// update changes the snapshot with read, which reads Shoko without the VFS
// lock held, and reconciles the VFS from it. When read changed nothing, it
// leaves the VFS and the snapshot's contents as they are. sweeping says that
// read compares everything, so that it need not run again when it changed
// nothing and another commit landed meanwhile, and that every link on disk has
// to be checked if this engine has not done so yet.
func (e *Engine) update(ctx context.Context, sweeping bool, read func(*crawlState) error) (Outcome, error) {
	if e == nil || e.client == nil || e.reconciler == nil {
		return Outcome{}, errors.New("reconcile: engine is not configured")
	}
	if err := e.reconciler.EnsureRoot(); err != nil {
		return Outcome{}, err
	}
	for attempt := 0; attempt < 3; attempt++ {
		var state *crawlState
		var base fileStamp
		err := e.reconciler.WithExclusive(ctx, func(locked *vfs.Reconciler) error {
			var err error
			state, base, err = e.takeApplicable(locked)
			return err
		})
		if err != nil {
			return Outcome{}, err
		}
		before := stateSnapshot(state)
		state.Skipped = nil
		if err := read(state); err != nil {
			return Outcome{}, err
		}
		unchanged := sameSnapshot(before, stateSnapshot(state))
		checkLinks := sweeping && !e.linksChecked.Load()
		var outcome Outcome
		stale := false
		err = e.reconciler.WithExclusive(ctx, func(locked *vfs.Reconciler) error {
			if err := e.checkApplicable(locked); err != nil {
				return err
			}
			path := vfs.SnapshotPath(locked.Root())
			current, ok := stampFile(path)
			// What another commit wrote during a sweep stands: there is nothing
			// here to add to it. A change that Shoko reported may be newer than
			// what that commit read, so it is read again on top of it.
			if unchanged && !checkLinks && (sweeping || ok && current == base) {
				if plan, settled := e.settledPlan(locked); settled && (current != base || e.confirm(path, state)) {
					outcome = e.progress(state)
					outcome.Complete = true
					outcome.Plan = plan
					return nil
				}
			}
			if !ok || current != base {
				stale = true
				return nil
			}
			plan, result, err := e.commit(ctx, locked, state, !checkLinks)
			if err != nil {
				return err
			}
			if err := saveState(path, state); err != nil {
				return err
			}
			if stamp, ok := stampFile(path); ok {
				e.applyMu.Lock()
				e.applyState, e.applyStamp = state, stamp
				e.applyMu.Unlock()
			}
			e.rememberView(locked, state, plan, result)
			outcome = e.progress(state)
			outcome.Complete = true
			outcome.Plan = plan
			outcome.Result = result
			return nil
		})
		if err != nil || !stale {
			return outcome, err
		}
	}
	return Outcome{}, errors.New("reconcile: the snapshot kept changing while changes were applied")
}

// checkApplicable fails when a full crawl has to commit before changes can be
// applied.
func (e *Engine) checkApplicable(locked *vfs.Reconciler) error {
	if err := locked.EnsureRootLocked(); err != nil {
		return err
	}
	if _, err := os.Lstat(vfs.CrawlStatePath(locked.Root())); err == nil {
		return ErrCrawlPending
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("reconcile: inspect pending state: %w", err)
	}
	return nil
}

// takeApplicable returns the snapshot that changes can be applied to, with
// the stamp of its file. The caller owns the snapshot and may change it: the
// copy Apply kept from its last save is handed over rather than shared, so a
// failed Apply leaves nothing half changed behind.
func (e *Engine) takeApplicable(locked *vfs.Reconciler) (*crawlState, fileStamp, error) {
	if err := e.checkApplicable(locked); err != nil {
		return nil, fileStamp{}, err
	}
	e.applyMu.Lock()
	state, stamp := e.applyState, e.applyStamp
	e.applyState = nil
	e.applyMu.Unlock()
	if current, ok := stampFile(vfs.SnapshotPath(locked.Root())); state != nil && ok && current == stamp {
		return state, stamp, nil
	}
	return e.loadSnapshot(locked)
}

// refresh re-reads the changed files and series, then what they depend on.
func (e *Engine) refresh(ctx context.Context, state *crawlState, changes Changes) error {
	seriesToFetch := make(map[int]struct{})
	for _, id := range changes.Series {
		if id > 0 {
			seriesToFetch[id] = struct{}{}
		}
	}

	files, err := fetchAll(ctx, e.concurrency, positiveIDs(changes.Files), e.client.File)
	if err != nil {
		return err
	}
	if len(files) > 0 {
		byID := make(map[int]shoko.File, len(files))
		for id, file := range files {
			byID[id] = file.value
		}
		kept := state.Files[:0]
		for _, file := range state.Files {
			if _, changed := byID[file.ID]; changed {
				// The old links tell which series lose an episode.
				for id := range fileSeriesIDs(file) {
					seriesToFetch[id] = struct{}{}
				}
				continue
			}
			kept = append(kept, file)
		}
		state.Files = kept
		for _, id := range sortedKeys(files) {
			item := files[id]
			if item.missing || !e.inMappedFolder(item.value) {
				continue
			}
			state.Files = append(state.Files, storedFile(item.value))
			for seriesID := range fileSeriesIDs(item.value) {
				seriesToFetch[seriesID] = struct{}{}
			}
		}
	}

	return e.refreshGraph(ctx, state, seriesToFetch, changes.Groups)
}

// sweep is the reading half of Sweep.
func (e *Engine) sweep(ctx context.Context, state *crawlState) error {
	listed := make(map[int]shoko.File)
	order := make([]int, 0, len(state.Files))
	for _, folderID := range e.folderIDs {
		files, err := e.client.FilesForManagedFolder(ctx, folderID)
		if err != nil {
			return err
		}
		for _, file := range files {
			if _, seen := listed[file.ID]; !seen {
				order = append(order, file.ID)
			}
			listed[file.ID] = storedFile(file)
		}
	}
	seriesToFetch := make(map[int]struct{})
	touch := func(file shoko.File) {
		for id := range fileSeriesIDs(file) {
			seriesToFetch[id] = struct{}{}
		}
	}
	known := make(map[int]struct{}, len(state.Files))
	var unlisted []int
	for _, file := range state.Files {
		known[file.ID] = struct{}{}
		current, still := listed[file.ID]
		switch {
		case !still:
			unlisted = append(unlisted, file.ID)
			touch(file)
		case !sameRecord(file, current):
			touch(file)
			touch(current)
		default:
			listed[file.ID] = file
		}
	}
	for _, id := range order {
		if _, old := known[id]; !old {
			touch(listed[id])
		}
	}
	// A list read while Shoko imports can skip a file, as files move between
	// its pages. So a file that is no longer listed is only dropped once Shoko
	// confirms it is gone.
	sort.Ints(unlisted)
	confirmed, err := fetchAll(ctx, e.concurrency, unlisted, e.client.File)
	if err != nil {
		return err
	}
	for _, id := range unlisted {
		if item := confirmed[id]; !item.missing && e.inMappedFolder(item.value) {
			listed[id] = storedFile(item.value)
			order = append(order, id)
			touch(item.value)
		}
	}
	state.Files = make([]shoko.File, 0, len(order))
	for _, id := range order {
		state.Files = append(state.Files, listed[id])
	}
	groups, err := e.refreshListed(ctx, state)
	if err != nil {
		return err
	}
	if err := e.refreshGraph(ctx, state, seriesToFetch, groups); err != nil {
		return err
	}
	// A series that no group lists any more has moved to a group the snapshot
	// does not have. Reading the series names that group.
	listedIn := make(map[int]struct{})
	for _, members := range state.GroupSeries {
		for _, id := range members {
			listedIn[id] = struct{}{}
		}
	}
	moved := make(map[int]struct{})
	for _, file := range state.Files {
		for id := range fileSeriesIDs(file) {
			if _, grouped := listedIn[id]; !grouped {
				moved[id] = struct{}{}
			}
		}
	}
	if len(moved) == 0 {
		return nil
	}
	return e.refreshGraph(ctx, state, moved, nil)
}

// refreshGraph re-reads the given series and groups, then everything they
// depend on that the snapshot does not have or that may have moved: the
// groups the series left and joined, and episodes a file links to that are
// not known yet.
func (e *Engine) refreshGraph(ctx context.Context, state *crawlState, seriesToFetch map[int]struct{}, groups []int) error {
	// Episodes a file links to that the snapshot lacks are fetched one by one,
	// and can name a series that is new to the snapshot.
	fetchedSeries := make(map[int]bool)
	for round := 0; round < 3; round++ {
		groupsToFetch, err := e.refreshSeries(ctx, state, seriesToFetch, fetchedSeries)
		if err != nil {
			return err
		}
		if round == 0 {
			for _, id := range positiveIDs(groups) {
				groupsToFetch[id] = struct{}{}
			}
		}
		if err := e.refreshGroups(ctx, state, groupsToFetch, nil); err != nil {
			return err
		}
		seriesToFetch = make(map[int]struct{})
		missing := missingEpisodes(state)
		if len(missing) == 0 {
			break
		}
		episodes, err := fetchAll(ctx, e.concurrency, missing, e.client.Episode)
		if err != nil {
			return err
		}
		for _, id := range sortedKeys(episodes) {
			item := episodes[id]
			if item.missing {
				state.skip("episode", id)
				continue
			}
			state.Episodes[id] = storedEpisode(item.value)
			state.EpisodeDone[id] = true
			parent := item.value.IDs.ParentSeries
			if _, known := state.Series[parent]; parent > 0 && !known && !fetchedSeries[parent] {
				seriesToFetch[parent] = struct{}{}
			}
		}
		if len(seriesToFetch) == 0 {
			break
		}
	}
	state.SeriesIDs = sortedSet(seriesSetOf(state))
	state.GroupIDs = sortedSet(groupSetOf(state))
	return nil
}

// refreshSeries re-reads each series with its episodes and returns the groups
// to re-read: the series' old and new parent groups.
func (e *Engine) refreshSeries(ctx context.Context, state *crawlState, ids map[int]struct{}, fetched map[int]bool) (map[int]struct{}, error) {
	groups := make(map[int]struct{})
	pending := make([]int, 0, len(ids))
	for id := range ids {
		if !fetched[id] {
			pending = append(pending, id)
		}
	}
	sort.Ints(pending)
	type seriesData struct {
		series   shoko.Series
		episodes []shoko.Episode
	}
	results, err := fetchAll(ctx, e.concurrency, pending, func(ctx context.Context, id int) (seriesData, error) {
		series, err := e.client.Series(ctx, id)
		if err != nil {
			return seriesData{}, err
		}
		episodes, err := e.client.Episodes(ctx, id)
		return seriesData{series: series, episodes: episodes}, err
	})
	if err != nil {
		return nil, err
	}
	for _, id := range sortedKeys(results) {
		item := results[id]
		fetched[id] = true
		if old, ok := state.Series[id]; ok && old.IDs.ParentGroup > 0 {
			groups[old.IDs.ParentGroup] = struct{}{}
		}
		for groupID, members := range state.GroupSeries {
			if containsID(members, id) {
				groups[groupID] = struct{}{}
			}
		}
		if item.missing {
			delete(state.Series, id)
			delete(state.SeriesDone, id)
			state.skip("series", id)
			continue
		}
		state.Series[id] = storedSeries(item.value.series)
		state.SeriesDone[id] = true
		for _, episode := range item.value.episodes {
			if episode.IDs.ID > 0 {
				state.Episodes[episode.IDs.ID] = storedEpisode(episode)
				state.EpisodeDone[episode.IDs.ID] = true
			}
		}
		if parent := item.value.series.IDs.ParentGroup; parent > 0 {
			groups[parent] = struct{}{}
		}
	}
	return groups, nil
}

// refreshGroups re-reads each group with its series, or only its series if
// listed has the group.
func (e *Engine) refreshGroups(ctx context.Context, state *crawlState, ids map[int]struct{}, listed map[int]shoko.Group) error {
	pending := make([]int, 0, len(ids))
	for id := range ids {
		pending = append(pending, id)
	}
	sort.Ints(pending)
	type groupData struct {
		group  shoko.Group
		series []shoko.Series
	}
	results, err := fetchAll(ctx, e.concurrency, pending, func(ctx context.Context, id int) (groupData, error) {
		group, ok := listed[id]
		if !ok {
			var err error
			if group, err = e.client.Group(ctx, id); err != nil {
				return groupData{}, err
			}
		}
		series, err := e.client.GroupSeries(ctx, id)
		return groupData{group: group, series: series}, err
	})
	if err != nil {
		return err
	}
	for _, id := range sortedKeys(results) {
		item := results[id]
		if item.missing {
			delete(state.Groups, id)
			delete(state.GroupSeries, id)
			delete(state.GroupDone, id)
			state.skip("group", id)
			continue
		}
		state.Groups[id] = storedGroup(item.value.group)
		state.GroupDone[id] = true
		// Keep Shoko's order: it decides the group's season numbers, so
		// appendUnique, which sorts, must not be used here.
		members := make([]int, 0, len(item.value.series))
		for _, series := range item.value.series {
			if series.IDs.ID <= 0 {
				continue
			}
			state.Series[series.IDs.ID] = storedSeries(series)
			if !containsID(members, series.IDs.ID) {
				members = append(members, series.IDs.ID)
			}
		}
		state.GroupSeries[id] = members
	}
	return nil
}

func (e *Engine) inMappedFolder(file shoko.File) bool {
	for _, location := range file.Locations {
		if _, ok := e.managedFolderMap[location.ManagedFolderID]; ok {
			return true
		}
	}
	return false
}

func fileSeriesIDs(file shoko.File) map[int]struct{} {
	ids := make(map[int]struct{})
	for _, reference := range file.SeriesIDs {
		if reference.SeriesID.ID != nil && *reference.SeriesID.ID > 0 {
			ids[*reference.SeriesID.ID] = struct{}{}
		}
	}
	return ids
}

func missingEpisodes(state *crawlState) []int {
	missing := make(map[int]struct{})
	for _, file := range state.Files {
		for _, reference := range file.SeriesIDs {
			for _, episode := range reference.EpisodeIDs {
				if episode.ID == nil || *episode.ID <= 0 {
					continue
				}
				if _, ok := state.Episodes[*episode.ID]; !ok {
					missing[*episode.ID] = struct{}{}
				}
			}
		}
	}
	return sortedSet(missing)
}

func seriesSetOf(state *crawlState) map[int]struct{} {
	set := make(map[int]struct{}, len(state.Series))
	for id := range state.Series {
		set[id] = struct{}{}
	}
	return set
}

func groupSetOf(state *crawlState) map[int]struct{} {
	set := make(map[int]struct{}, len(state.Groups))
	for id := range state.Groups {
		set[id] = struct{}{}
	}
	return set
}

func stateSnapshot(state *crawlState) shoko.Snapshot {
	return shoko.Snapshot{
		ManagedFolders: cloneFolders(state.ManagedFolders),
		Files:          append([]shoko.File(nil), state.Files...),
		Series:         cloneSeries(state.Series),
		Groups:         cloneGroups(state.Groups),
		GroupSeries:    cloneGroupSeries(state.GroupSeries),
		Episodes:       cloneEpisodes(state.Episodes),
	}
}

func positiveIDs(ids []int) []int {
	set := make(map[int]struct{}, len(ids))
	for _, id := range ids {
		if id > 0 {
			set[id] = struct{}{}
		}
	}
	return sortedSet(set)
}

func sortedKeys[T any](values map[int]T) []int {
	keys := make([]int, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Ints(keys)
	return keys
}

// fetched is one ID lookup. missing means Shoko answered 404, or 403 for an
// entry the API key's user may not see.
type fetched[T any] struct {
	value   T
	missing bool
}

// fetchAll looks up ids with at most limit requests in flight. A 404 is a
// result, not an error, and so is a 403: Shoko leaves an entry the user may
// not see out of its lists, so the VFS leaves it out too. Any other error
// fails the whole call.
func fetchAll[T any](ctx context.Context, limit int, ids []int, get func(context.Context, int) (T, error)) (map[int]fetched[T], error) {
	results := make(map[int]fetched[T], len(ids))
	if len(ids) == 0 {
		return results, nil
	}
	if limit < 1 {
		limit = 1
	}
	var (
		mu       sync.Mutex
		firstErr error
		wg       sync.WaitGroup
	)
	slots := make(chan struct{}, limit)
	for _, id := range ids {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return nil, ctx.Err()
		}
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			defer func() { <-slots }()
			value, err := get(ctx, id)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case isMissing(err):
				results[id] = fetched[T]{missing: true}
			case err != nil:
				if firstErr == nil {
					firstErr = err
				}
			default:
				results[id] = fetched[T]{value: value}
			}
		}(id)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	return results, nil
}

// Plan returns the VFS plan for a snapshot, as a commit would build it.
func (e *Engine) Plan(snapshot shoko.Snapshot) (topology.Plan, error) {
	return topology.Build(snapshot, topology.Policy{
		Mode:             topology.ModeAniDB,
		VFSRoot:          e.reconciler.Root(),
		ManagedFolderMap: e.managedFolderMap,
	})
}
