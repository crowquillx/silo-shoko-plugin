package reconcile

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// listedGroups is what Shoko's lists of all groups and all series say, as the
// snapshot stores it.
type listedGroups struct {
	groups map[int]shoko.Group
	series map[int]shoko.Series
	// sizes is how many series each group says it has, and members how many
	// the lists have.
	sizes, members map[int]int
}

func (e *Engine) readLists(ctx context.Context, maxPages int) (*listedGroups, error) {
	groupList, err := e.client.Groups(ctx, maxPages)
	if err != nil {
		return nil, err
	}
	seriesList, err := e.client.AllSeries(ctx, maxPages)
	if err != nil {
		return nil, err
	}
	lists := &listedGroups{
		groups:  make(map[int]shoko.Group, len(groupList)),
		series:  make(map[int]shoko.Series, len(seriesList)),
		sizes:   make(map[int]int, len(groupList)),
		members: make(map[int]int, len(groupList)),
	}
	for _, group := range groupList {
		lists.groups[group.IDs.ID], lists.sizes[group.IDs.ID] = storedGroup(group.Group), group.Size
	}
	for _, item := range seriesList {
		lists.series[item.IDs.ID] = storedSeries(item)
	}
	for _, item := range lists.series {
		lists.members[item.IDs.ParentGroup]++
	}
	return lists, nil
}

// record returns the group with its series, and false unless the lists show that
// it still has the series in order, in that order.
func (l *listedGroups) record(id int, order []int) (groupRecord, bool) {
	group, listed := l.groups[id]
	if !listed || l.sizes[id] != len(order) || l.members[id] != len(order) || !orderHolds(id, order, l.series) {
		return groupRecord{}, false
	}
	record := groupRecord{Group: group}
	for _, member := range order {
		record.Series = append(record.Series, l.series[member])
	}
	return record, true
}

// refreshListed updates the snapshot's groups and their series from Shoko's
// lists of all groups and all series, and returns the groups that are not
// listed, which have to be read one by one. The series of a listed group are
// read as well unless the lists show that they are still the same ones in the
// same order, so a list with something missing costs requests but never drops
// anything.
//
// Every group is returned when Shoko does not serve the lists, when they cannot
// be read, when they were found wrong, or when they would cost more than they
// save, as on a server where only a few of many groups are in the mapped
// folders. So it is when the lists have to be checked first, with the
// check to make once the groups are read.
func (e *Engine) refreshListed(ctx context.Context, state *crawlState) ([]int, *listCheck, error) {
	known := sortedSet(groupSetOf(state))
	maxPages := len(known) / 10
	read, check := e.lists.use()
	if maxPages == 0 || !read {
		return known, nil, nil
	}
	if check {
		return known, e.newListCheck(ctx, state, known), ctx.Err()
	}
	lists, err := e.readLists(ctx, maxPages)
	if ctx.Err() != nil {
		return nil, nil, ctx.Err()
	}
	if err != nil {
		return known, nil, nil
	}
	var unlisted []int
	unsure := make(map[int]struct{})
	for _, id := range known {
		order := state.GroupSeries[id]
		record, sure := lists.record(id, order)
		if _, listed := lists.groups[id]; !listed {
			unlisted = append(unlisted, id)
			continue
		}
		if !sure {
			unsure[id] = struct{}{}
			continue
		}
		if !sameRecord(state.Groups[id], record.Group) {
			state.Groups[id] = record.Group
		}
		for index, member := range order {
			if !sameRecord(state.Series[member], record.Series[index]) {
				state.Series[member] = record.Series[index]
			}
		}
	}
	return unlisted, nil, e.refreshGroups(ctx, state, unsure, lists.groups)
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

// sameRecord reports whether two reads of a record say the same. Those that
// differ are compared again as stored, since a record from the snapshot has
// been through JSON, which does not tell an empty list from a missing one.
func sameRecord[T any](a, b T) bool {
	if reflect.DeepEqual(a, b) {
		return true
	}
	left, leftErr := json.Marshal(a)
	right, rightErr := json.Marshal(b)
	return leftErr == nil && rightErr == nil && bytes.Equal(left, right)
}
