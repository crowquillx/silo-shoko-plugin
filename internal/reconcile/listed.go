package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"time"
	"unsafe"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// refreshListed updates the snapshot's groups and their series from Shoko's
// lists of all groups and all series, and returns the groups that are not
// listed, which have to be read one by one. The series of a listed group are
// read as well unless the lists show that they are still the same ones in the
// same order, so a list with something missing costs requests but never drops
// anything.
//
// Every group is returned when Shoko does not serve the lists, when they cannot
// be read, or when they would cost more than they save, as on a server where
// only a few of many groups are in the mapped folders.
func (e *Engine) refreshListed(ctx context.Context, state *crawlState) ([]int, error) {
	known := sortedSet(groupSetOf(state))
	maxPages := len(known) / 10
	if maxPages == 0 {
		return known, nil
	}
	groupList, err := e.client.Groups(ctx, maxPages)
	var seriesList []shoko.Series
	if err == nil {
		seriesList, err = e.client.AllSeries(ctx, maxPages)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil {
		return known, nil
	}
	groups := make(map[int]shoko.Group, len(groupList))
	sizes := make(map[int]int, len(groupList))
	for _, group := range groupList {
		groups[group.IDs.ID], sizes[group.IDs.ID] = storedGroup(group.Group), group.Size
	}
	series := make(map[int]shoko.Series, len(seriesList))
	for _, item := range seriesList {
		series[item.IDs.ID] = storedSeries(item)
	}
	members := make(map[int]int, len(groupList))
	for _, item := range series {
		members[item.IDs.ParentGroup]++
	}
	var unlisted []int
	unsure := make(map[int]struct{})
	for _, id := range known {
		group, listed := groups[id]
		order := state.GroupSeries[id]
		if !listed {
			unlisted = append(unlisted, id)
			continue
		}
		if sizes[id] != len(order) || members[id] != len(order) || !orderHolds(id, order, series) {
			unsure[id] = struct{}{}
			continue
		}
		if !sameRecord(state.Groups[id], group) {
			state.Groups[id] = group
		}
		for _, member := range order {
			if !sameRecord(state.Series[member], series[member]) {
				state.Series[member] = series[member]
			}
		}
	}
	return unlisted, e.refreshGroups(ctx, state, unsure, groups)
}

// orderHolds reports whether the listed series show that the group still has
// the series in order, in that order. Shoko orders a group's series by air
// date. What it does with series that share a date, or have none or only a
// year, depends on data that no list has, so those groups have to be read.
func orderHolds(groupID int, order []int, series map[int]shoko.Series) bool {
	var last time.Time
	for _, id := range order {
		item, listed := series[id]
		if !listed || item.IDs.ParentGroup != groupID || item.AniDB == nil {
			return false
		}
		if len(order) == 1 {
			return true
		}
		date, err := time.Parse(time.DateOnly, item.AniDB.AirDate)
		if err != nil || !date.After(last) {
			return false
		}
		last = date
	}
	return true
}

// sameSnapshot reports whether two snapshots hold the same data. Files count
// as changed when only their order differs, since the plan depends on it.
func sameSnapshot(a, b shoko.Snapshot) bool {
	if len(a.Files) != len(b.Files) {
		return false
	}
	for index := range a.Files {
		if !sameRecord(a.Files[index], b.Files[index]) {
			return false
		}
	}
	return sameRecords(a.Groups, b.Groups) && sameRecords(a.GroupSeries, b.GroupSeries) &&
		sameRecords(a.Series, b.Series) && sameRecords(a.Episodes, b.Episodes)
}

func sameRecords[T any](a, b map[int]T) bool {
	if len(a) != len(b) {
		return false
	}
	for id, left := range a {
		if right, ok := b[id]; !ok || !sameRecord(left, right) {
			return false
		}
	}
	return true
}

// identical reports whether two records are copies of one. A record that was not
// read again still has the lists and pointers it had, so this answers for nearly
// all of a library in a fraction of the time that comparing what they hold does.
func identical[T any](a, b *T) bool {
	size := unsafe.Sizeof(*a)
	return bytes.Equal(unsafe.Slice((*byte)(unsafe.Pointer(a)), size), unsafe.Slice((*byte)(unsafe.Pointer(b)), size))
}

// sameRecord reports whether two reads of a record say the same. Those that
// differ are compared again as stored, since a record from the snapshot has
// been through JSON, which does not tell an empty list from a missing one.
func sameRecord[T any](a, b T) bool {
	if identical(&a, &b) || reflect.DeepEqual(a, b) {
		return true
	}
	left, leftErr := json.Marshal(a)
	right, rightErr := json.Marshal(b)
	return leftErr == nil && rightErr == nil && bytes.Equal(left, right)
}
