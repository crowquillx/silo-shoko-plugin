package reconcile

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

const (
	// listCheckInterval is how long the lists are trusted after they agreed
	// with the groups read one by one.
	listCheckInterval = 24 * time.Hour
	// slowLists is the least the lists take before they are given up for
	// taking longer than the groups one by one. Once an hour, less is no harm,
	// and may only be a server that was busy for a moment.
	slowLists = 10 * time.Second
)

// listTrust is whether sweeps may rely on Shoko's lists of groups and series.
// Only a server on which they were seen to say the same as the groups read one
// by one is trusted, since what it sends could differ from what is known of
// Shoko, and a change the lists hide would go unnoticed until the next crawl.
type listTrust struct {
	mu sync.Mutex
	// checkedAt is when the lists were last seen to agree.
	checkedAt time.Time
	// slower is set when reading them took longer than the groups did.
	slower string
	// wrong is how the lists were seen to be wrong. It is never cleared.
	wrong string
}

// use reports whether a sweep may read the lists, and whether it has to check
// them against the groups.
func (l *listTrust) use() (read, check bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	check = l.checkedAt.IsZero() || time.Since(l.checkedAt) >= listCheckInterval
	return l.wrong == "" && (check || l.slower == ""), check
}

// ListStatus returns when Shoko's lists of groups and series were last seen to
// say the same as the groups read one by one, and why sweeps do not use them if
// a check found a reason not to.
func (e *Engine) ListStatus() (checkedAt time.Time, problem string) {
	e.lists.mu.Lock()
	defer e.lists.mu.Unlock()
	if e.lists.wrong != "" {
		return e.lists.checkedAt, e.lists.wrong
	}
	return e.lists.checkedAt, e.lists.slower
}

// listCheck is what the lists said before the groups were read one by one.
type listCheck struct {
	lists *listedGroups
	took  time.Duration
	// order is the groups' series as the snapshot had them.
	order map[int][]int
}

// groupRecord is what the snapshot holds of a group. One that Shoko does not
// have is empty.
type groupRecord struct {
	Group  shoko.Group
	Series []shoko.Series
}

func recordOf(state *crawlState, id int) groupRecord {
	record := groupRecord{Group: state.Groups[id]}
	for _, member := range state.GroupSeries[id] {
		record.Series = append(record.Series, state.Series[member])
	}
	return record
}

// disagree returns the groups for which the lists vouch for something other than
// what state has.
func (c *listCheck) disagree(lists *listedGroups, ids []int, state *crawlState) []int {
	var wrong []int
	for _, id := range ids {
		if listed, sure := lists.record(id, c.order[id]); sure && !sameRecord(listed, recordOf(state, id)) {
			wrong = append(wrong, id)
		}
	}
	return wrong
}

// checkLists compares the lists with state, whose groups were read one by one
// right after them, in took. A group can change between the two reads, so those
// that differ are read both ways again. The lists are wrong only if such a
// group still says the same and the lists, read in between, still do not. If it
// changed again nothing is known, and the next sweep checks once more. The
// snapshot keeps what the groups said in any case.
func (e *Engine) checkLists(ctx context.Context, state *crawlState, check *listCheck, took time.Duration) error {
	started := time.Now()
	wrong := ""
	if differ := check.disagree(check.lists, sortedKeys(check.order), state); len(differ) > 0 {
		lists, err := e.readLists(ctx, len(check.order)/10)
		if err != nil {
			return ctx.Err()
		}
		again := &crawlState{Groups: map[int]shoko.Group{}, GroupSeries: map[int][]int{}, GroupDone: map[int]bool{}, Series: map[int]shoko.Series{}}
		ids := make(map[int]struct{}, len(differ))
		for _, id := range differ {
			ids[id] = struct{}{}
		}
		if err := e.refreshGroups(ctx, again, ids, nil); err != nil {
			return ctx.Err()
		}
		differ = check.disagree(lists, differ, again)
		for _, id := range differ {
			if sameRecord(recordOf(state, id), recordOf(again, id)) {
				wrong = fmt.Sprintf("Shoko's lists disagree with group %d read by itself (%d groups differ)", id, len(differ))
				break
			}
		}
		if wrong == "" && len(differ) > 0 {
			return nil
		}
	}
	e.lists.mu.Lock()
	defer e.lists.mu.Unlock()
	if wrong != "" {
		e.lists.wrong = wrong
		return nil
	}
	e.lists.checkedAt, e.lists.slower = started, ""
	if check.took >= slowLists && check.took > took {
		e.lists.slower = fmt.Sprintf("Shoko's lists took %.1fs, longer than the %.1fs of every group by itself", check.took.Seconds(), took.Seconds())
	}
	return nil
}

// newListCheck reads the lists to be compared with the groups, or returns nil if
// they cannot be read.
func (e *Engine) newListCheck(ctx context.Context, state *crawlState, known []int) *listCheck {
	started := time.Now()
	lists, err := e.readLists(ctx, len(known)/10)
	if err != nil {
		return nil
	}
	check := &listCheck{lists: lists, took: time.Since(started), order: make(map[int][]int, len(known))}
	maps.Copy(check.order, state.GroupSeries)
	return check
}
