package vfs

import (
	"cmp"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
)

// fsWorkers is how many filesystem calls a reconcile makes at once. On a
// network share each call waits for a round trip, so waiting for several at a
// time shortens the reconcile. An NFS server on Linux answers eight at a time by
// default, so more would mostly queue there and hold up others.
const fsWorkers = 8

// parallel calls fn for 0 to n-1, in about that order, with at most fsWorkers
// calls at once, and returns when all are done.
func parallel(n int, fn func(i int)) {
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(fsWorkers, n) {
		wg.Go(func() {
			for i := int(next.Add(1)) - 1; i < n; i = int(next.Add(1)) - 1 {
				fn(i)
			}
		})
	}
	wg.Wait()
}

// keysByPath returns the keys of items in the order of their logical paths, so
// the links of a folder follow each other.
func keysByPath(items map[string]ManifestItem) []string {
	type link struct{ path, key string }
	links := make([]link, 0, len(items))
	for key, item := range items {
		links = append(links, link{item.LogicalPath, key})
	}
	slices.SortFunc(links, func(a, b link) int {
		return cmp.Or(strings.Compare(a.path, b.path), strings.Compare(a.key, b.key))
	})
	keys := make([]string, len(links))
	for i, link := range links {
		keys[i] = link.key
	}
	return keys
}

// parallelFolders calls fn at the same time for the links of different
// folders, given as the range of keys that are in one folder. Linux lets only
// one call at a time change a folder, so more would only wait. The keys must be
// in the order of keysByPath.
func parallelFolders(keys []string, items map[string]ManifestItem, fn func(from, to int)) {
	var starts []int
	previous := ""
	for i, key := range keys {
		if dir := filepath.Dir(items[key].LogicalPath); i == 0 || dir != previous {
			starts = append(starts, i)
			previous = dir
		}
	}
	parallel(len(starts), func(n int) {
		to := len(keys)
		if n+1 < len(starts) {
			to = starts[n+1]
		}
		fn(starts[n], to)
	})
}

// readlinkFile is syscall.Readlink, replaceable in tests.
var readlinkFile = syscall.Readlink

// readLink is os.Readlink with room for any target from the start: that reads
// a link again when its target is 128 bytes or more.
func readLink(path string) (string, error) {
	var buffer [4096]byte
	n, err := readlinkFile(path, buffer[:])
	if err == syscall.EINTR || n == len(buffer) {
		return os.Readlink(path)
	}
	if err != nil {
		return "", err
	}
	return string(buffer[:n]), nil
}
