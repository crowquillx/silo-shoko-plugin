package main

import (
	"slices"
	"sync"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// showReads lets the calls Silo makes one after another to refresh a show use
// what an earlier one of them read from Shoko: GetSeasons the group and series
// GetMetadata read, and GetEpisodes the episodes GetSeasons read.
//
// Shoko sends no event for some changes, so nothing here relies on events to
// keep a refresh from showing old data. Silo starts a refresh with Search or,
// when a user identifies a show, with GetMetadata. Neither ever uses shared
// data, and both end what was shared for the show before they read anything.
// So whatever a later call of the refresh is given was read after the refresh
// began.
//
// Only finished reads are shared, so a call never waits for another's read, or
// fails because another call failed or was canceled.
type showReads struct {
	mu   sync.Mutex
	runs map[int]*showRun
}

const (
	// maxRunAge is how long after its GetMetadata began a run can be used. It
	// bounds how old the data can be for a call that is not part of a refresh,
	// such as one for an artwork picker, and for a change made in Shoko while
	// a refresh is running.
	maxRunAge = 10 * time.Second
	// maxRuns bounds how many shows' data is held at once. Silo refreshes at
	// most 12 shows at a time.
	maxRuns = 32
)

// showRun is what one refresh of one group has read so far. showReads.mu guards
// its fields. The data is shared, so callers must not change it.
type showRun struct {
	client  *shoko.Client
	groupID int
	started time.Time
	expiry  *time.Timer

	group    shoko.Group
	members  []shoko.Series // nil until GetMetadata has read them
	episodes map[int][]shoko.Episode
	// used holds the calls that were given the run's data, as their season
	// number, or allSeasons for GetSeasons. Each is given it once: a repeated
	// call is not part of the same refresh.
	used map[int]bool
}

const allSeasons = -1

// begin ends the group's run and starts a new one, which GetMetadata does
// before it reads anything.
func (s *showReads) begin(client *shoko.Client, groupID int) *showRun {
	run := &showRun{client: client, groupID: groupID, started: time.Now(), used: make(map[int]bool)}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.endLocked(groupID)
	if len(s.runs) >= maxRuns {
		oldest := run
		for _, other := range s.runs {
			if other.started.Before(oldest.started) {
				oldest = other
			}
		}
		s.endLocked(oldest.groupID)
	}
	if s.runs == nil {
		s.runs = make(map[int]*showRun)
	}
	s.runs[groupID] = run
	run.expiry = time.AfterFunc(maxRunAge, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.runs[groupID] == run {
			s.endLocked(groupID)
		}
	})
	return run
}

// end ends the runs of the groups. Reads already under way for them are not
// stopped, but are no longer shared.
func (s *showReads) end(groupIDs ...int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, id := range groupIDs {
		s.endLocked(id)
	}
}

// endAll ends every run.
func (s *showReads) endAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range s.runs {
		s.endLocked(id)
	}
}

func (s *showReads) endLocked(groupID int) {
	if run := s.runs[groupID]; run != nil {
		// A timer left running would keep the run's data in memory.
		run.expiry.Stop()
		delete(s.runs, groupID)
	}
}

// shareGroup lets GetSeasons use the group and series GetMetadata read.
func (s *showReads) shareGroup(run *showRun, group shoko.Group, members []shoko.Series) {
	s.mu.Lock()
	defer s.mu.Unlock()
	run.group, run.members = group, slices.Clone(members)
}

// shareEpisodes lets GetEpisodes use the episodes GetSeasons read.
func (s *showReads) shareEpisodes(run *showRun, episodes map[int][]shoko.Episode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	run.episodes = episodes
}

// forSeasons returns the run, the group and its series for GetSeasons, or a nil
// run when it has to read them itself.
func (s *showReads) forSeasons(client *shoko.Client, groupID int) (*showRun, shoko.Group, []shoko.Series) {
	s.mu.Lock()
	defer s.mu.Unlock()
	run := s.runs[groupID]
	if run == nil || run.client != client || run.members == nil || run.used[allSeasons] {
		return nil, shoko.Group{}, nil
	}
	run.used[allSeasons] = true
	return run, run.group, slices.Clone(run.members)
}

// forEpisodes returns the group's series and their episodes for one season's
// GetEpisodes, or false when it has to read them itself.
func (s *showReads) forEpisodes(client *shoko.Client, groupID, season int) ([]shoko.Series, map[int][]shoko.Episode, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	run := s.runs[groupID]
	if run == nil || run.client != client || run.episodes == nil || run.used[season] {
		return nil, nil, false
	}
	run.used[season] = true
	return slices.Clone(run.members), run.episodes, true
}
