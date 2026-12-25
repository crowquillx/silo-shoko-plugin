package vfs

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/crowquillx/silo-shoko-plugin/internal/topology"
)

// gate counts the calls that are running, in all and per folder. It holds the
// first ones back until fsWorkers are running, so that a caller that makes
// one call at a time is found out without measuring time.
type gate struct {
	mu            sync.Mutex
	calls         map[string]int
	running, most int
	inFolder      map[string]int
	sharedFolder  bool
	full          chan struct{}
	once          sync.Once
}

func newGate() *gate {
	return &gate{calls: map[string]int{}, inFolder: map[string]int{}, full: make(chan struct{})}
}

func (g *gate) open() { g.once.Do(func() { close(g.full) }) }

func (g *gate) enter(path string) (leave func()) {
	g.mu.Lock()
	dir := filepath.Dir(path)
	g.calls[path]++
	g.running++
	g.inFolder[dir]++
	g.sharedFolder = g.sharedFolder || g.inFolder[dir] > 1
	g.most = max(g.most, g.running)
	if g.running == fsWorkers {
		g.open()
	}
	g.mu.Unlock()
	select {
	case <-g.full:
	case <-time.After(2 * time.Second):
		g.open()
	}
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		g.running--
		g.inFolder[dir]--
	}
}

func hookReadlink(t *testing.T, before func(path string) (after func())) {
	previous := readlinkFile
	t.Cleanup(func() { readlinkFile = previous })
	readlinkFile = func(path string, buffer []byte) (int, error) {
		defer before(path)()
		return previous(path, buffer)
	}
}

func hookSymlink(t *testing.T, before func(path string) (after func())) {
	previous := symlinkFile
	t.Cleanup(func() { symlinkFile = previous })
	symlinkFile = func(target, path string) error {
		defer before(path)()
		return previous(target, path)
	}
}

type library struct {
	t               *testing.T
	root, media     string
	shows, episodes int
	reconciler      *Reconciler
}

// newLibrary makes media for shows of two seasons. The names are long enough
// for a link's target to take more than 128 bytes.
func newLibrary(t *testing.T, shows, episodes int) *library {
	base := t.TempDir()
	l := &library{t: t, root: filepath.Join(base, "vfs"), media: filepath.Join(base, "media"), shows: shows, episodes: episodes}
	for _, entry := range l.plan("").Entries {
		touch(t, entry.TargetPath)
	}
	l.reconciler = newReconciler(t, l.root, l.media)
	return l
}

func (l *library) plan(suffix string) topology.Plan {
	var plan topology.Plan
	for show := range l.shows {
		for episode := range l.episodes {
			season := episode % 2
			plan.Entries = append(plan.Entries, link(
				fmt.Sprintf("file:%d/episode:%d", show, episode),
				fmt.Sprintf("Show %02d%s/Season %02d/%02d.mkv", show, suffix, season, episode),
				filepath.Join(l.media, fmt.Sprintf("Show %02d", show), strings.Repeat("long name ", 12)+fmt.Sprintf("%02d.mkv", episode)),
			))
		}
	}
	return plan
}

func (l *library) reconcile(ctx context.Context, plan topology.Plan) Result {
	l.t.Helper()
	result, err := l.reconciler.Reconcile(ctx, plan, false)
	if err != nil {
		l.t.Fatal(err)
	}
	return result
}

// check compares the manifest with the links on disk, both ways. Links in
// foreign are not the plugin's.
func (l *library) check(foreign ...string) {
	l.t.Helper()
	manifest, err := l.reconciler.readManifest()
	if err != nil {
		l.t.Fatal(err)
	}
	recorded := make(map[string]bool)
	for key, item := range manifest.Entries {
		recorded[item.LogicalPath] = true
		if !slices.Contains(foreign, item.LogicalPath) && !l.reconciler.linkMatches(item.LogicalPath, item.TargetPath) {
			l.t.Errorf("manifest has %s at %s, but the disk does not", key, item.LogicalPath)
		}
	}
	_ = filepath.WalkDir(l.root, func(path string, entry fs.DirEntry, err error) error {
		logical, _ := filepath.Rel(l.root, path)
		if err == nil && entry.Type()&fs.ModeSymlink != 0 && !recorded[logical] && !slices.Contains(foreign, logical) {
			l.t.Errorf("%s is on disk, but not in the manifest", logical)
		}
		return nil
	})
}

func kinds(result Result) map[string]int {
	counts := make(map[string]int)
	for _, action := range result.Actions {
		counts[action.Kind]++
	}
	return counts
}

func failedPaths(result Result) []string {
	var paths []string
	for _, failure := range result.Failures {
		paths = append(paths, failure.LogicalPath)
	}
	return paths
}

func TestFullReconcileReadsEachLinkOnceAndSeveralAtATime(t *testing.T) {
	l := newLibrary(t, 6, 6)
	plan := l.plan("")
	l.reconcile(t.Context(), plan)
	g := newGate()
	hookReadlink(t, g.enter)
	if got := kinds(l.reconcile(t.Context(), plan)); got["unchanged"] != 36 || len(got) != 1 {
		t.Fatalf("actions = %v", got)
	}
	if len(g.calls) != 36 {
		t.Errorf("%d links read, want 36", len(g.calls))
	}
	for path, calls := range g.calls {
		if calls != 1 {
			t.Errorf("%s read %d times", path, calls)
		}
	}
	if g.most != fsWorkers {
		t.Errorf("at most %d links read at once, want %d", g.most, fsWorkers)
	}
}

func TestLinksAreWrittenAtOnceInDifferentFolders(t *testing.T) {
	l := newLibrary(t, 6, 6)
	g := newGate()
	hookSymlink(t, g.enter)
	if got := kinds(l.reconcile(t.Context(), l.plan(""))); got["create"] != 36 || len(got) != 1 {
		t.Fatalf("actions = %v", got)
	}
	if g.most != fsWorkers {
		t.Errorf("at most %d links written at once, want %d", g.most, fsWorkers)
	}
	if g.sharedFolder {
		t.Error("two links of one folder were written at once")
	}
	l.check()
}

func TestRemovalsFinishBeforeWrites(t *testing.T) {
	l := newLibrary(t, 12, 4)
	first := l.plan("")
	for i := range l.shows {
		first.Entries = append(first.Entries, link(fmt.Sprintf("file:%d/folder", i), fmt.Sprintf("Show %02d/Extra", i), first.Entries[i*4].TargetPath))
	}
	l.reconcile(t.Context(), first)

	// Links trade paths within a folder and between shows, and a link's path
	// becomes a folder.
	second := l.plan("")
	old := l.plan("").Entries
	for i := range second.Entries {
		if i%2 == 0 {
			second.Entries[i].LogicalPath = old[i^2].LogicalPath // the other link of the folder
		} else {
			second.Entries[i].LogicalPath = old[(i+4)%len(old)].LogicalPath // the next show's
		}
	}
	for i := range l.shows {
		second.Entries = append(second.Entries, link(fmt.Sprintf("file:%d/folder", i), fmt.Sprintf("Show %02d/Extra/E.mkv", i), second.Entries[i*4].TargetPath))
	}
	result := l.reconcile(t.Context(), second)
	if len(result.Failures) != 0 {
		t.Fatalf("failures = %#v", result.Failures)
	}
	for _, entry := range second.Entries {
		resolvesTo(t, filepath.Join(l.root, entry.LogicalPath), entry.TargetPath)
	}
	l.check()
}

// An old path that could not be removed is recorded under a key of its own.
// When the link has gone back to that path since, removing the old one takes
// the link with it, so it has to be written again.
func TestUnchangedLinkSurvivesRemovalOfItsOwnStaleRecord(t *testing.T) {
	for stale, trust := range map[string]bool{"Show/Season 01/E.mkv": false, "Show//Season 01/E.mkv": false, "./Show/Season 01/E.mkv": true} {
		reconciler, root, media := newMaintenanceReconciler(t)
		plan := entryAt("file:1/episode:1", "Show/Season 01/E.mkv", media)
		if _, err := reconciler.Reconcile(t.Context(), plan, false); err != nil {
			t.Fatal(err)
		}
		manifest, err := reconciler.readManifest()
		if err != nil {
			t.Fatal(err)
		}
		manifest.Entries[staleKeyPrefix+stale] = ManifestItem{LogicalPath: stale, TargetPath: media}
		if err := reconciler.writeManifest(manifest); err != nil {
			t.Fatal(err)
		}
		err = reconciler.WithExclusive(t.Context(), func(locked *Reconciler) error {
			result, err := locked.ReconcileLockedWith(t.Context(), plan, false, ReconcileOptions{TrustUnchanged: trust})
			if len(result.Failures) != 0 {
				t.Errorf("failures = %#v", result.Failures)
			}
			return err
		})
		if err != nil {
			t.Fatal(err)
		}
		resolvesTo(t, filepath.Join(root, "Show/Season 01/E.mkv"), media)
	}
}

func TestFailuresInAConcurrentStageLeaveTheRestAndTheManifestRight(t *testing.T) {
	l := newLibrary(t, 10, 4)
	l.reconcile(t.Context(), l.plan(""))
	before, _, err := l.reconciler.PollChanges(t.Context(), "0")
	if err != nil {
		t.Fatal(err)
	}
	marker := fmt.Sprint(len(before))

	// Someone replaced two old links, and put a file and a link of their own
	// where new ones go.
	var foreign, want []string
	for _, name := range []string{"Show 03/Season 00/00.mkv", "Show 07/Season 01/03.mkv", "Show 02 New/Season 01/01.mkv", "Show 08 New/Season 00/02.mkv"} {
		path := filepath.Join(l.root, name)
		_ = os.Remove(path)
		if strings.HasPrefix(name, "Show 08") {
			if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("/elsewhere", path); err != nil {
				t.Fatal(err)
			}
		} else {
			touch(t, path)
		}
		foreign, want = append(foreign, name), append(want, name)
	}
	unwritable := os.Getuid() != 0
	if unwritable {
		// Links in one folder cannot be removed, and in another not created.
		for _, name := range []string{"Show 05/Season 00", "Show 06 New/Season 01"} {
			path := filepath.Join(l.root, name)
			if err := os.MkdirAll(path, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(path, 0o555); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(path, 0o755) })
		}
		want = []string{
			"Show 03/Season 00/00.mkv", "Show 05/Season 00/00.mkv", "Show 05/Season 00/02.mkv", "Show 07/Season 01/03.mkv",
			"Show 02 New/Season 01/01.mkv", "Show 06 New/Season 01/01.mkv", "Show 06 New/Season 01/03.mkv", "Show 08 New/Season 00/02.mkv",
		}
	}
	renamed := l.plan(" New")
	result := l.reconcile(t.Context(), renamed)
	// Removals come before writes, each in path order.
	if got := failedPaths(result); !reflect.DeepEqual(got, want) {
		t.Fatalf("failures = %q, want %q", got, want)
	}
	if got := kinds(result)["failed"]; got != len(want) {
		t.Errorf("%d failed actions, want %d", got, len(want))
	}
	l.check(foreign...)

	// The journal has every other change, in the order of the actions.
	var changed []string
	for _, action := range result.Actions {
		if action.Kind != "failed" {
			changed = append(changed, filepath.Join(l.root, action.LogicalPath))
		}
	}
	if len(changed) != 80-len(want) || !slices.IsSorted(changed) {
		t.Errorf("%d changes, sorted %v", len(changed), slices.IsSorted(changed))
	}
	if journal, _, err := l.reconciler.PollChanges(t.Context(), marker); err != nil || !reflect.DeepEqual(journal, changed) {
		t.Errorf("journal = %q, %v; want %q", journal, err, changed)
	}

	// Once the obstacles are gone, the next reconcile finishes the job.
	for _, name := range foreign {
		if err := os.Remove(filepath.Join(l.root, name)); err != nil {
			t.Fatal(err)
		}
	}
	if unwritable {
		// The other folder was empty, and is gone.
		if err := os.Chmod(filepath.Join(l.root, "Show 05/Season 00"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	result = l.reconcile(t.Context(), renamed)
	if len(result.Failures) != 0 {
		t.Fatalf("failures of the second run = %#v", result.Failures)
	}
	if manifest, err := l.reconciler.readManifest(); err != nil || len(manifest.Entries) != 40 {
		t.Errorf("manifest has %d links, %v", len(manifest.Entries), err)
	}
	l.check()
	if got := kinds(l.reconcile(t.Context(), renamed)); got["unchanged"] != 40 || len(got) != 1 {
		t.Errorf("third run = %v", got)
	}
}

// A reconcile that has started finishes, so that the manifest never misses a
// link it wrote.
func TestReconcileCancelledWhileWritingStaysComplete(t *testing.T) {
	l := newLibrary(t, 6, 6)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	hookSymlink(t, func(string) func() { cancel(); return func() {} })
	if got := kinds(l.reconcile(ctx, l.plan(""))); got["create"] != 36 {
		t.Fatalf("actions = %v", got)
	}
	if manifest, err := l.reconciler.readManifest(); err != nil || len(manifest.Entries) != 36 {
		t.Errorf("manifest has %d links, %v", len(manifest.Entries), err)
	}
	l.check()
}

// Media that disappears while the links are written, or a share that is down,
// changes no link.
func TestUnreachableMediaKeepsLinks(t *testing.T) {
	l := newLibrary(t, 6, 6)
	plan := l.plan("")
	var once sync.Once
	hookSymlink(t, func(string) func() {
		once.Do(func() {
			if err := os.Rename(l.media, l.media+".offline"); err != nil {
				t.Error(err)
			}
		})
		return func() {}
	})
	if result := l.reconcile(t.Context(), plan); len(result.Failures) != 0 {
		t.Fatalf("failures = %#v", result.Failures)
	}
	l.check()
	if got := kinds(l.reconcile(t.Context(), plan)); got["unchanged"] != 36 || len(got) != 1 {
		t.Fatalf("actions with the share down = %v", got)
	}
}

func (l *library) themePairs() []topology.ThemePair {
	var pairs []topology.ThemePair
	for show := range l.shows {
		name := fmt.Sprintf("Show %02d", show)
		pairs = append(pairs, topology.ThemePair{VFSDir: name, SourceDir: filepath.Join(l.media, name)})
	}
	return pairs
}

func (l *library) syncThemes(ctx context.Context, pairs []topology.ThemePair) (result ThemeResult, err error) {
	err = l.reconciler.WithExclusive(context.Background(), func(locked *Reconciler) error {
		result, err = locked.SyncThemesLockedIn(ctx, &pairs, nil)
		return err
	})
	return result, err
}

func hookLink(t *testing.T, before func(source string)) {
	previous := linkFile
	t.Cleanup(func() { linkFile = previous })
	linkFile = func(source, destination string) error {
		before(source)
		return previous(source, destination)
	}
}

func TestThemesOfDifferentShowsSyncAtOnce(t *testing.T) {
	l := newLibrary(t, 20, 2)
	l.reconcile(t.Context(), l.plan(""))
	pairs := l.themePairs()
	for _, pair := range pairs {
		write(t, filepath.Join(pair.SourceDir, "theme.mp3"), pair.VFSDir)
	}
	// One show's theme vanishes when it is about to be shared.
	g := newGate()
	gone := filepath.Join(pairs[4].SourceDir, "theme.mp3")
	hookLink(t, func(source string) {
		g.enter(source)()
		if source == gone {
			_ = os.Remove(source)
		}
	})
	result, err := l.syncThemes(t.Context(), pairs)
	if err != nil || result.Linked != 19 || len(result.Failures) != 1 || result.Failures[0].LogicalPath != "Show 04/theme.mp3" {
		t.Fatalf("result = %#v, %v", result, err)
	}
	if g.most != fsWorkers {
		t.Errorf("at most %d themes shared at once, want %d", g.most, fsWorkers)
	}
	state, err := l.reconciler.readThemeState()
	if err != nil || len(state.Files) != 19 || len(state.Seen) != 19 {
		t.Fatalf("%d themes and %d folders recorded, %v", len(state.Files), len(state.Seen), err)
	}
	if again, err := l.syncThemes(t.Context(), pairs); err != nil || !reflect.DeepEqual(again, ThemeResult{}) {
		t.Fatalf("second sync = %#v, %v", again, err)
	}
	// Every show is gone from Shoko: the copies go, in order.
	_, marker, err := l.reconciler.PollChanges(t.Context(), "0")
	if err != nil {
		t.Fatal(err)
	}
	if result, err = l.syncThemes(t.Context(), nil); err != nil || result.Removed != 19 {
		t.Fatalf("result = %#v, %v", result, err)
	}
	if journal, _, err := l.reconciler.PollChanges(t.Context(), marker); err != nil || len(journal) != 19 || !slices.IsSorted(journal) {
		t.Errorf("journal = %q, %v", journal, err)
	}
}

// Two pairs can have one VFS folder. The later one goes last, as in a sync of
// one pair at a time.
func TestPairsWithOneVFSFolderSyncInOrder(t *testing.T) {
	l := newLibrary(t, 10, 2)
	l.reconcile(t.Context(), l.plan(""))
	var pairs []topology.ThemePair
	for _, pair := range l.themePairs() {
		for _, folder := range []string{"first", "second"} {
			source := filepath.Join(pair.SourceDir, folder)
			write(t, filepath.Join(source, "theme.mp3"), folder)
			pairs = append(pairs, topology.ThemePair{VFSDir: pair.VFSDir, SourceDir: source})
		}
	}
	result, err := l.syncThemes(t.Context(), pairs)
	if err != nil || result.Linked != 20 || len(result.Failures) != 0 {
		t.Fatalf("result = %#v, %v", result, err)
	}
	for _, pair := range pairs {
		if got := read(t, filepath.Join(l.root, pair.VFSDir, "theme.mp3")); got != "second" {
			t.Errorf("%s has the theme of the %s pair", pair.VFSDir, got)
		}
	}
}

// A cancelled theme sync records nothing, and the next one takes over what it
// had already shared. Each theme is reported to the host once.
func TestCancelledThemeSyncIsTakenOver(t *testing.T) {
	l := newLibrary(t, 20, 2)
	l.reconcile(t.Context(), l.plan(""))
	pairs := l.themePairs()
	for _, pair := range pairs {
		write(t, filepath.Join(pair.SourceDir, "theme.mp3"), pair.VFSDir)
	}
	marker, err := l.reconciler.CurrentMarker(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	hookLink(t, func(string) { cancel() })
	result, err := l.syncThemes(ctx, pairs)
	if !errors.Is(err, context.Canceled) || result.Linked == 0 || result.Linked > fsWorkers {
		t.Fatalf("result = %#v, %v", result, err)
	}
	if _, err := os.Lstat(l.reconciler.themeStatePath()); !os.IsNotExist(err) {
		t.Fatalf("a cancelled sync saved its state: %v", err)
	}
	again, err := l.syncThemes(t.Context(), pairs)
	if err != nil || again.Linked != 20-result.Linked || len(again.Failures) != 0 {
		t.Fatalf("second sync = %#v, %v after %d", again, err, result.Linked)
	}
	if journal, _, err := l.reconciler.PollChanges(t.Context(), marker); err != nil || len(journal) != 20 {
		t.Fatalf("journal has %d themes, %v, want 20", len(journal), err)
	}
}
