package main

import (
	"context"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// Silo refreshes a show with a fixed run of calls: Search, GetMetadata,
// GetImages and GetSeasons together, then GetEpisodes for every season, up to
// eight at once. Each needs some of the same Shoko data. showReads lets the
// calls of one run share what the first of them read.
//
// It never carries data from one refresh into the next. Only a Search starts a
// run others can join, each call can join it once, and a new Search replaces
// it, so a refresh that begins after a change in Shoko reads everything after
// that change. An event from Shoko, a lost event connection and new settings
// end every run at once, and maxRunAge ends one whose remaining calls never
// came.
type showReads struct {
	mu   sync.Mutex
	runs map[int]*showRun
}

// maxRunAge bounds how long after its Search a run can be joined.
const maxRunAge = 10 * time.Second

// maxRuns bounds how many shows' data is held at once. Silo refreshes at most
// 12 shows at a time.
const maxRuns = 32

// showRun is what one refresh of one group has read so far. Its values are
// shared, so callers must not change them.
type showRun struct {
	client  *shoko.Client
	groupID int
	// calls are the calls that joined the run, guarded by showReads.mu.
	calls   map[string]bool
	started time.Time
	// limit bounds how many requests the run has at Shoko at once.
	limit chan struct{}

	mu    sync.Mutex
	reads map[string]*sharedRead
}

type sharedRead struct {
	done  chan struct{}
	value any
	err   error
}

// join returns the run that call belongs to. after names the call Silo makes
// before this one in a refresh, or is "" for Search, which begins a new run. A
// call that does not follow the current run's, such as one of an artwork
// picker, reads everything itself.
func (s *showReads) join(client *shoko.Client, groupID int, call, after string) *showRun {
	s.mu.Lock()
	defer s.mu.Unlock()
	if after != "" {
		run := s.runs[groupID]
		if run != nil && run.client == client && run.calls[after] && !run.calls[call] {
			run.calls[call] = true
			return run
		}
		return newShowRun(client, groupID)
	}
	run := newShowRun(client, groupID)
	run.calls, run.started = map[string]bool{call: true}, time.Now()
	if len(s.runs) >= maxRuns {
		oldest := run
		for _, other := range s.runs {
			if other.started.Before(oldest.started) {
				oldest = other
			}
		}
		delete(s.runs, oldest.groupID)
	}
	if s.runs == nil {
		s.runs = make(map[int]*showRun)
	}
	s.runs[groupID] = run
	// The timer must not keep an ended run's data in memory.
	started := run.started
	time.AfterFunc(maxRunAge, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if current := s.runs[groupID]; current != nil && current.started.Equal(started) {
			delete(s.runs, groupID)
		}
	})
	return run
}

func newShowRun(client *shoko.Client, groupID int) *showRun {
	return &showRun{client: client, groupID: groupID, limit: make(chan struct{}, detailConcurrency), reads: make(map[string]*sharedRead)}
}

// drop ends every run, so the next call of each show reads Shoko again.
func (s *showReads) drop() {
	s.mu.Lock()
	s.runs = nil
	s.mu.Unlock()
}

// start begins reading key unless the run already has. A failed read is
// forgotten, so the next call that needs it asks again.
func (r *showRun) start(ctx context.Context, key string, read func(context.Context) (any, error)) *sharedRead {
	r.mu.Lock()
	defer r.mu.Unlock()
	if current := r.reads[key]; current != nil {
		return current
	}
	current := &sharedRead{done: make(chan struct{})}
	r.reads[key] = current
	go func() {
		// Another call may be waiting for the result, so the one that
		// happened to ask first does not take it away by ending. The HTTP
		// client's timeout still bounds it.
		r.limit <- struct{}{}
		current.value, current.err = read(context.WithoutCancel(ctx))
		<-r.limit
		if current.err != nil {
			r.mu.Lock()
			delete(r.reads, key)
			r.mu.Unlock()
		}
		close(current.done)
	}()
	return current
}

func wait[T any](ctx context.Context, read *sharedRead) (T, error) {
	var none T
	select {
	case <-ctx.Done():
		return none, ctx.Err()
	case <-read.done:
	}
	if read.err != nil {
		return none, read.err
	}
	return read.value.(T), nil
}

func (r *showRun) startGroup(ctx context.Context) *sharedRead {
	return r.start(ctx, "group", func(ctx context.Context) (any, error) { return r.client.Group(ctx, r.groupID) })
}

func (r *showRun) startMembers(ctx context.Context) *sharedRead {
	return r.start(ctx, "members", func(ctx context.Context) (any, error) { return r.client.GroupSeries(ctx, r.groupID) })
}

// GroupSeries returns the group's series as Shoko lists them now.
func (r *showRun) GroupSeries(ctx context.Context) ([]shoko.Series, error) {
	members, err := wait[[]shoko.Series](ctx, r.startMembers(ctx))
	return slices.Clone(members), err
}

// GroupAndSeries reads the group and its series at the same time.
func (r *showRun) GroupAndSeries(ctx context.Context) (shoko.Group, []shoko.Series, error) {
	groupRead := r.startGroup(ctx)
	r.startMembers(ctx)
	group, err := wait[shoko.Group](ctx, groupRead)
	if err != nil {
		return shoko.Group{}, nil, err
	}
	members, err := r.GroupSeries(ctx)
	return group, members, err
}

func (r *showRun) Group(ctx context.Context) (shoko.Group, error) {
	return wait[shoko.Group](ctx, r.startGroup(ctx))
}

func (r *showRun) SeriesGenres(ctx context.Context, id int) ([]shoko.Tag, error) {
	return wait[[]shoko.Tag](ctx, r.start(ctx, "genres"+strconv.Itoa(id), func(ctx context.Context) (any, error) { return r.client.SeriesGenres(ctx, id) }))
}

func (r *showRun) SeriesCast(ctx context.Context, id int) ([]shoko.Role, error) {
	return wait[[]shoko.Role](ctx, r.start(ctx, "cast"+strconv.Itoa(id), func(ctx context.Context) (any, error) { return r.client.SeriesCast(ctx, id) }))
}

func (r *showRun) SeriesTMDBShows(ctx context.Context, id int) ([]shoko.TMDBShow, error) {
	return wait[[]shoko.TMDBShow](ctx, r.start(ctx, "tmdb"+strconv.Itoa(id), func(ctx context.Context) (any, error) { return r.client.SeriesTMDBShows(ctx, id) }))
}

// MetadataEpisodes lists a series' episodes with their TMDB data. GetSeasons
// needs less, but GetEpisodes asks for the same episodes right after it.
func (r *showRun) MetadataEpisodes(ctx context.Context, id int) ([]shoko.Episode, error) {
	return wait[[]shoko.Episode](ctx, r.startEpisodes(ctx, id))
}

func (r *showRun) startEpisodes(ctx context.Context, id int) *sharedRead {
	return r.start(ctx, "episodes"+strconv.Itoa(id), func(ctx context.Context) (any, error) { return r.client.MetadataEpisodes(ctx, id) })
}

// prefetchEpisodes starts reading the episodes of every member.
func (r *showRun) prefetchEpisodes(ctx context.Context, members []shoko.Series) {
	for _, series := range members {
		r.startEpisodes(ctx, series.IDs.ID)
	}
}
