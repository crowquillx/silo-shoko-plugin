package main

import (
	"context"
	"fmt"
	"regexp"
	"strconv"
	"sync"
	"testing"
	"time"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

var perfVersion = regexp.MustCompile(`v(\d+) (?:Running|of series)`)

// oldestVersion is the oldest Shoko version a response was made from.
func oldestVersion(message proto.Message) int64 {
	oldest := int64(1 << 60)
	for _, match := range perfVersion.FindAllStringSubmatch(prototext.Format(message), -1) {
		version, _ := strconv.ParseInt(match[1], 10, 64)
		oldest = min(oldest, version)
	}
	return oldest
}

func showCalls(server *metadataServer) map[string]func(context.Context) (proto.Message, error) {
	ids := stringStruct(map[string]string{"shoko_group": "5"})
	calls := map[string]func(context.Context) (proto.Message, error){
		"search": func(ctx context.Context) (proto.Message, error) {
			return server.Search(ctx, &pluginv1.SearchMetadataRequest{ItemType: "series", ProviderIds: ids})
		},
		"metadata": func(ctx context.Context) (proto.Message, error) {
			return server.GetMetadata(ctx, &pluginv1.GetMetadataRequest{ItemType: "series", ProviderId: "group:5", ProviderIds: ids})
		},
		"images": func(ctx context.Context) (proto.Message, error) {
			return server.GetImages(ctx, &pluginv1.GetImagesRequest{ItemType: "series", ProviderId: "group:5", ProviderIds: ids})
		},
		"seasons": func(ctx context.Context) (proto.Message, error) {
			return server.GetSeasons(ctx, &pluginv1.GetSeasonsRequest{SeriesProviderId: "group:5", ProviderIds: ids})
		},
	}
	for season := range 4 {
		calls[fmt.Sprint("episodes", season)] = func(ctx context.Context) (proto.Message, error) {
			return server.GetEpisodes(ctx, &pluginv1.GetEpisodesRequest{SeriesProviderId: "group:5", ProviderIds: ids, SeasonNumber: int32(season)})
		}
	}
	return calls
}

// A refresh never gets data from before it began, whatever other refreshes of
// the same show, changes in Shoko and dropped events happen meanwhile.
func TestRefreshReadsNothingOlderThanItself(t *testing.T) {
	fake := &perfShoko{groups: perfGroup(3), rtt: time.Millisecond}
	fake.fresh.Store(1)
	server, _ := perfServer(t, fake)
	server.runtime.setShowPosters(nil, nil)
	calls := showCalls(server)
	done := make(chan struct{})
	var background sync.WaitGroup
	background.Go(func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(300 * time.Microsecond):
				if fake.fresh.Add(1)%16 == 0 {
					server.runtime.reads.drop()
				}
			}
		}
	})
	var wg sync.WaitGroup
	for worker := range 6 {
		wg.Go(func() {
			for range 40 {
				began := fake.fresh.Load()
				check := func(name string) {
					message, err := calls[name](t.Context())
					if err != nil {
						t.Error(err)
					} else if oldest := oldestVersion(message); oldest < began {
						t.Errorf("%s has data of version %d in a refresh that began at %d", name, oldest, began)
					}
				}
				check("search")
				if worker%2 == 0 { // a season refresh leaves the show's own data out
					check("metadata")
				}
				var parts sync.WaitGroup
				parts.Go(func() { check("images") })
				check("seasons")
				parts.Wait()
				for season := range 4 {
					parts.Go(func() { check(fmt.Sprint("episodes", season)) })
				}
				parts.Wait()
			}
		})
	}
	wg.Wait()
	close(done)
	background.Wait()
}

// A call that is not part of a refresh, such as an artwork picker's, and a
// repeated one read Shoko again, as does every call after an event.
func TestOnlyOneRefreshSharesReads(t *testing.T) {
	fake := &perfShoko{groups: perfGroup(3)}
	server, _ := perfServer(t, fake)
	server.runtime.setShowPosters(nil, nil)
	calls := showCalls(server)
	requests := func(names ...string) int64 {
		t.Helper()
		fake.reset()
		for _, name := range names {
			if name == "event" {
				server.runtime.reads.drop()
			} else if _, err := calls[name](t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		return fake.requests.Load()
	}
	if got := requests("search", "metadata", "images", "seasons", "episodes0", "episodes1", "episodes2", "episodes3"); got != 2+9+3+1 {
		t.Errorf("a refresh sent %d requests", got) // the last one is Season Posters
	}
	for _, name := range []string{"images", "seasons", "metadata", "episodes1"} {
		if got := requests(name); got == 0 {
			t.Errorf("a second %s read nothing", name)
		}
	}
	for _, name := range []string{"metadata", "seasons"} {
		joined, dropped := requests("search", name), requests("search", "event", name)
		if dropped < joined+2 {
			t.Errorf("%s after an event sent %d requests, and %d without one", name, dropped, joined)
		}
	}
}

// The call that started a read ending does not fail another call's.
func TestSharedReadOutlivesItsCaller(t *testing.T) {
	fake := &perfShoko{groups: perfGroup(1), rtt: 50 * time.Millisecond}
	server, client := perfServer(t, fake)
	run := server.runtime.reads.join(client, 5, "search", "")
	ctx, cancel := context.WithCancel(t.Context())
	failed := make(chan error, 1)
	go func() { _, err := run.Group(ctx); failed <- err }()
	time.Sleep(10 * time.Millisecond)
	cancel()
	if err := <-failed; err != context.Canceled {
		t.Fatalf("canceled call = %v", err)
	}
	if group, err := run.Group(t.Context()); err != nil || group.IDs.ID != 5 {
		t.Fatalf("waiting call = %+v, %v", group, err)
	}
	if got := fake.requests.Load(); got != 1 {
		t.Fatalf("requests = %d", got)
	}
}

// TestPerfEvents refreshes a one-season show while Shoko sends an event every
// so often, as during an import.
func TestPerfEvents(t *testing.T) {
	perfOnly(t)
	for _, every := range []time.Duration{0, time.Second, 200 * time.Millisecond, 50 * time.Millisecond, 10 * time.Millisecond} {
		fake := &perfShoko{groups: perfGroup(1), rtt: 20 * time.Millisecond}
		server, _ := perfServer(t, fake)
		server.runtime.setShowPosters(nil, nil)
		refreshLikeSilo(t, server, 5)
		fake.reset()
		ctx, cancel := context.WithCancel(t.Context())
		if every > 0 {
			go func() {
				for ctx.Err() == nil {
					time.Sleep(every)
					server.runtime.reads.drop()
				}
			}()
		}
		var walls []time.Duration
		for range 60 {
			started := time.Now()
			refreshLikeSilo(t, server, 5)
			walls = append(walls, time.Since(started))
		}
		cancel()
		fmt.Printf("event every %v: requests per refresh=%.1f %s\n", every, float64(fake.requests.Load())/60, perfSpread(walls))
	}
}
