package main

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/live"
	"github.com/crowquillx/silo-shoko-plugin/internal/signalr"
)

func init() {
	huntSizes["franchise"] = huntSize{1200, 100, 1}
	huntSizes["show"] = huntSize{12, 1, 1}
}

// siloScan models what Silo (silo-server 893e2b9, internal/autoscan/service.go
// resolveAndClaim and internal/scantrigger/scantrigger.go) scans for source
// paths: each path's parent folder once, the library for its root, and the
// library too for more than 1000 folders. files counts the media links the
// scans walk, once per scan that reaches them. With themeFiles a theme is
// reported with the FILE scope, for which Silo reads one folder's audio.
func siloScan(root string, paths []string, themeFiles bool) (scans, files int, library bool) {
	count := func(dir string) int {
		n := 0
		filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
			if err == nil && entry.Type()&fs.ModeSymlink != 0 {
				n++
			}
			return nil
		})
		return n
	}
	dirs := map[string]bool{}
	themes := 0
	for _, path := range paths {
		if themeFiles && strings.HasSuffix(path, ".mp3") {
			themes++
			continue
		}
		dirs[filepath.Dir(path)] = true
	}
	if dirs[root] || len(dirs)+themes > 1000 {
		return 1, count(root), true
	}
	for dir := range dirs {
		files += count(dir)
	}
	return len(dirs) + themes, files, false
}

// TestHuntDownstream compares the paths a poll reports, and what Silo scans for
// them, with the links that changed.
func TestHuntDownstream(t *testing.T) {
	updates, server, size := huntSetup(t)
	ctx := context.Background()
	root, source := updates.reconciler.Root(), huntSource(updates)
	scans := &scanSourceServer{runtime: updates.runtime}
	updates.runtime.lastThemeSync = time.Now().Add(time.Hour)
	poll := func(marker string) (*pluginv1.PollChangesResponse, string) {
		response, err := scans.PollChanges(ctx, &pluginv1.PollChangesRequest{Marker: marker})
		if err != nil {
			t.Fatal(err)
		}
		return response, response.GetNextMarker()
	}
	report := func(name string, changed int, paths []string) {
		n, files, library := siloScan(root, paths, false)
		m, exact, _ := siloScan(root, paths, true)
		fmt.Printf("%-44s changed %5d | paths %5d | %4d scans over %5d links, whole library %t | themes as files: %4d scans over %5d links\n", name, changed, len(paths), n, files, library, m, exact)
	}
	marker := "0"
	var response *pluginv1.PollChangesResponse
	response, marker = poll(marker)
	report("first build, source already added", size.files, response.GetSourcePaths())
	response, _ = poll("")
	report("first poll, VFS already built", 0, response.GetSourcePaths())
	response, _ = poll("99999999")
	report("journal reset", 0, response.GetSourcePaths())
	response, marker = poll(marker)
	report("nothing changed", 0, response.GetSourcePaths())
	step := func() {
		if _, err := updates.engine.Step(ctx, 0); err != nil {
			t.Fatal(err)
		}
	}
	step()
	response, marker = poll(marker)
	report("full reconcile, nothing changed", 0, response.GetSourcePaths())
	server.control(t, "extra=1")
	updates.Apply(ctx, huntEvent(t, "release:saved", fmt.Sprintf(`{"FileID":%d}`, size.files+1)))
	response, marker = poll(marker)
	report("one new episode", updates.status.lastApplyLinks, response.GetSourcePaths())
	server.control(t, "rename=1")
	updates.Apply(ctx, huntEvent(t, "group:group.updated", `{"Reason":"Updated","GroupID":1}`))
	response, marker = poll(marker)
	report("one group renamed", updates.status.lastApplyLinks, response.GetSourcePaths())
	var dirs []string
	theme := func(s int) string {
		return filepath.Join(source, fmt.Sprintf("Mahou Shoujo no Nagai Bouken %d (2015)", s), "theme.mp3")
	}
	for s := 1; s <= size.series; s++ {
		dir := filepath.Dir(theme(s))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		dirs = append(dirs, dir)
	}
	os.WriteFile(theme(2), []byte("theme"), 0o644)
	step()
	response, marker = poll(marker)
	report("a theme added to one media folder", len(response.GetSourcePaths()), response.GetSourcePaths())
	step()
	response, marker = poll(marker)
	report("theme sync again, nothing changed", 0, response.GetSourcePaths())
	for s := range dirs {
		os.WriteFile(theme(s+1), []byte("theme"), 0o644)
	}
	step()
	response, marker = poll(marker)
	report("a theme in every media folder", len(response.GetSourcePaths()), response.GetSourcePaths())
	if size.groups > 1 {
		server.control(t, "rename=-1")
		if !updates.sweep(ctx) {
			t.Fatal(updates.status.lastSweepError)
		}
		response, _ = poll(marker)
		report("every group renamed", updates.status.lastSweepLinks, response.GetSourcePaths())
	}
}

// TestHuntShowRefresh counts what one refresh of a show asks Shoko for, with
// Silo's calls for a series and for one season (silo-server 893e2b9,
// internal/metadata/service.go processInternal and refreshSeriesChildTarget).
func TestHuntShowRefresh(t *testing.T) {
	updates, server, size := huntSetup(t)
	ctx := context.Background()
	metadata := &metadataServer{runtime: updates.runtime}
	ids := idsStruct(map[string]string{"shoko_group": "1"})
	check := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	common := func() {
		_, err := metadata.Search(ctx, &pluginv1.SearchMetadataRequest{ItemType: "series", ProviderIds: ids})
		check(err)
		_, err = metadata.GetSeasons(ctx, &pluginv1.GetSeasonsRequest{ProviderIds: ids})
		check(err)
	}
	updates.runtime.postersClient, updates.runtime.postersFetched = updates.client, time.Now()
	server.measure(t, fmt.Sprintf("whole show, %d seasons", size.series), 3, func(int) {
		common()
		_, err := metadata.GetMetadata(ctx, &pluginv1.GetMetadataRequest{ItemType: "series", ProviderIds: ids})
		check(err)
		_, err = metadata.GetImages(ctx, &pluginv1.GetImagesRequest{ProviderIds: ids, ItemType: "series"})
		check(err)
		for season := 0; season <= size.series; season++ {
			_, err := metadata.GetEpisodes(ctx, &pluginv1.GetEpisodesRequest{ProviderIds: ids, SeasonNumber: int32(season)})
			check(err)
		}
	})
	server.measure(t, "one season of it", 3, func(int) {
		common()
		_, err := metadata.GetEpisodes(ctx, &pluginv1.GetEpisodesRequest{ProviderIds: ids, SeasonNumber: 1})
		check(err)
	})
}

type eventStream chan signalr.Invocation

func (s eventStream) Next(ctx context.Context) (signalr.Invocation, error) {
	select {
	case event := <-s:
		return event, nil
	case <-ctx.Done():
		return signalr.Invocation{}, ctx.Err()
	}
}
func (eventStream) Close() error { return nil }


// TestHuntWaits times one event with the production quiet period, and lists
// how long after Shoko is back the production backoff connects again.
func TestHuntWaits(t *testing.T) {
	t.Parallel()
	events := make(eventStream, 1)
	applied := make(chan time.Time, 1)
	watcher := live.New(live.Config{Dial: func(context.Context, signalr.Config) (live.Stream, error) { return events, nil }}, applyTimes{applied})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go watcher.Run(ctx)
	started := time.Now()
	events <- signalr.Invocation{Target: "group:recreated"}
	fmt.Printf("one event to Apply: %.2fs\n", (<-applied).Sub(started).Seconds())
	for _, limit := range []time.Duration{2 * time.Minute, 15 * time.Second, 10 * time.Second} {
		for _, down := range []time.Duration{10 * time.Second, 30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute, 30 * time.Minute, 8 * time.Hour} {
			// The backoff loop of live.Watcher.Run, with refused connections.
			var sum, worst time.Duration
			tries, n := 0, 0
			for extra := time.Duration(0); extra < limit; extra += limit / 40 {
				at, backoff := time.Duration(0), 2*time.Second
				for tries = 0; at < down+extra; tries++ {
					at += backoff
					backoff = min(2*backoff, limit)
				}
				sum, worst, n = sum+at-down-extra, max(worst, at-down-extra), n+1
			}
			fmt.Printf("backoff cap %v, down %v: connects %.0fs after Shoko is back on average, %.0fs at worst, %d attempts\n", limit, down, (sum / time.Duration(n)).Seconds(), worst.Seconds(), tries)
		}
	}
}

type applyTimes struct{ at chan time.Time }

func (applyTimes) Connected(context.Context, bool) {}
func (a applyTimes) Apply(context.Context, live.Batch) live.Batch {
	a.at <- time.Now()
	return live.Batch{}
}

