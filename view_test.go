package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
	"github.com/crowquillx/silo-shoko-plugin/internal/topology"
	"github.com/crowquillx/silo-shoko-plugin/internal/vfs"
	"google.golang.org/protobuf/proto"
)

// describedLibrary is Shoko's data for three groups of two series, with all
// the metadata Shoko sends: a TV series and a movie of the same name. The last
// movie has no main title in its list and no AniDB ID of its own.
func describedLibrary() shoko.Snapshot {
	library := shoko.Snapshot{Groups: map[int]shoko.Group{}, GroupSeries: map[int][]int{}, Series: map[int]shoko.Series{}, Episodes: map[int]shoko.Episode{}}
	image := func(kind string, id int) []shoko.Image {
		width, language := 1000+id, "en"
		return []shoko.Image{
			{ID: id, UID: fmt.Sprintf("%08d-0000-4000-8000-000000000001", id), Type: kind, Source: "AniDB", Available: true, Width: &width, LanguageCode: &language},
			{ID: id, UID: fmt.Sprintf("%08d-0000-4000-8000-000000000002", id), Type: kind, Source: "TMDB", Available: true, Preferred: true},
		}
	}
	images := func(id int) shoko.Images {
		return shoko.Images{Posters: image("Poster", id), Backdrops: image("Backdrop", id), Logos: image("Logo", id), Banners: image("Banner", id)}
	}
	for id := 1; id <= 6; id++ {
		group := (id + 1) / 2
		name, kind := fmt.Sprintf("Show %d", group), "TV"
		mainTitle := name
		if id%2 == 0 {
			kind, mainTitle = "Movie", name+": Seiya Kessen Hen"
		}
		library.Series[id] = shoko.Series{
			IDs:  shoko.IDs{ID: id, ParentGroup: group, AniDB: 100 + id, TvDB: []int{id}, TMDB: shoko.TMDBIDs{Show: []int{id}}},
			Name: name, Description: fmt.Sprintf("About series %d", id), Images: images(id),
			AniDB: &shoko.AnimeMetadata{ID: 100 + id, Type: kind, AirDate: fmt.Sprintf("20%02d-02-03", 10+id), EndDate: "2030-01-01", Title: name, EpisodeCount: 2,
				Titles: []shoko.Title{{Name: "Synonym", Type: "Synonym"}, {Name: mainTitle, Type: "Main", Language: "x-jat"}}},
		}
		if id == 6 {
			last := library.Series[id]
			last.IDs.AniDB, last.AniDB.Title, last.AniDB.Titles = 0, mainTitle, last.AniDB.Titles[:1]
			library.Series[id] = last
		}
		library.GroupSeries[group] = append(library.GroupSeries[group], id)
		library.Groups[group] = shoko.Group{IDs: shoko.GroupIDs{ID: group, MainSeries: 2*group - 1}, Name: name, SortName: name, Description: "About the group", Images: images(50 + group)}
		for number, kind := range []string{"Normal", "Normal", "Special", "Credits", "Trailer", "Parody", "Other"} {
			episode := id*10 + number
			library.Episodes[episode] = shoko.Episode{
				IDs:  shoko.IDs{ID: episode, ParentSeries: id, AniDB: 1000 + episode, TvDB: []int{2000 + episode}, TMDB: shoko.TMDBIDs{Episode: []int{3000 + episode}}},
				Name: "Episode", Description: "About the episode", Images: images(episode),
				AniDB: &shoko.AnimeMetadata{ID: 1000 + episode, AnimeID: 100 + id, Type: kind, EpisodeNumber: number + 1, Title: "Episode"},
			}
			library.Files = append(library.Files, shoko.File{
				ID: 500 + episode, Size: int64(7000 + episode),
				Locations: []shoko.Location{{ID: episode, ManagedFolderID: 1, RelativePath: fmt.Sprintf("%s/%d.mkv", name, episode), AbsolutePath: "/x/y", IsAccessible: true}},
				SeriesIDs: []shoko.FileCrossReference{{SeriesID: shoko.SeriesCrossReferenceIDs{ID: &id}, EpisodeIDs: []shoko.EpisodeCrossReferenceIDs{{ID: &episode, ED2K: "0123"}}}},
			})
		}
	}
	return library
}

func serveLibrary(t *testing.T, library shoko.Snapshot) *shoko.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/v3")
		id := 0
		var value any
		switch {
		case path == "/ManagedFolder":
			value = []shoko.ManagedFolder{{ID: 1, Name: "a", Path: "/x"}}
		case path == "/ManagedFolder/1/File":
			value = map[string]any{"total": len(library.Files), "list": library.Files}
		case strings.HasSuffix(path, "/Episode"):
			fmt.Sscanf(path, "/Series/%d", &id)
			list := []shoko.Episode{}
			for _, episode := range library.Episodes {
				if episode.IDs.ParentSeries == id {
					list = append(list, episode)
				}
			}
			value = map[string]any{"total": len(list), "list": list}
		case strings.HasPrefix(path, "/Series/"):
			fmt.Sscanf(path, "/Series/%d", &id)
			value = library.Series[id]
		case strings.HasSuffix(path, "/Series"):
			fmt.Sscanf(path, "/Group/%d", &id)
			value = []shoko.Series{library.Series[library.GroupSeries[id][0]], library.Series[library.GroupSeries[id][1]]}
		case strings.HasPrefix(path, "/Group/"):
			fmt.Sscanf(path, "/Group/%d", &id)
			value = library.Groups[id]
		default:
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(value)
	}))
	t.Cleanup(server.Close)
	client, err := shoko.NewClient(shoko.Config{BaseURL: server.URL, APIKey: "key"})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// Everything the plugin answers from a View is the same as from the whole of
// Shoko's data: right after the crawl, read back from disk, and read from a
// snapshot that 0.9.2 wrote with every field in it.
func TestViewAnswersAsShokosWholeDataDoes(t *testing.T) {
	library := describedLibrary()
	client := serveLibrary(t, library)
	source, root := t.TempDir(), filepath.Join(t.TempDir(), "vfs")
	newEngine := func() *reconcile.Engine {
		reconciler, err := vfs.NewReconciler(vfs.Config{Root: root, AllowedSourceRoots: []string{source}})
		if err != nil {
			t.Fatal(err)
		}
		engine, err := reconcile.New(reconcile.Config{Client: client, Reconciler: reconciler, ManagedFolderMap: map[int]string{1: source}})
		if err != nil {
			t.Fatal(err)
		}
		return engine
	}
	crawled := newEngine()
	if _, err := crawled.Step(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	whole, err := client.Snapshot(context.Background(), []int{1})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := crawled.Plan(whole)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Entries) != len(library.Files) {
		t.Fatalf("the plan has %d entries, want %d", len(plan.Entries), len(library.Files))
	}
	want := &reconcile.View{Snapshot: whole, Plan: plan}

	check := func(name string, engine *reconcile.Engine) {
		view, err := engine.View()
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(view.Plan, want.Plan) {
			t.Errorf("%s: the plan differs", name)
		}
		if got, want := describeShows(root, view.Snapshot, view.Plan), describeShows(root, whole, plan); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: describeShows = %#v, want %#v", name, got, want)
		}
		found := 0
		for _, entry := range plan.Entries {
			ids := whole.Episodes[entry.ShokoEpisodeID].IDs
			numbered := func(req *pluginv1.FetchMarkersRequest) *pluginv1.FetchMarkersRequest {
				req.SeasonNumber, req.EpisodeNumber = int32(entry.SeasonNumber), int32(entry.EpisodeNumber)
				return req
			}
			for _, req := range []*pluginv1.FetchMarkersRequest{
				numbered(&pluginv1.FetchMarkersRequest{FileSize: int64(7000 + entry.ShokoEpisodeID)}),
				numbered(&pluginv1.FetchMarkersRequest{EpisodeExternalIds: &pluginv1.MarkerExternalIDs{TmdbId: fmt.Sprint(ids.TMDB.Episode[0])}}),
				numbered(&pluginv1.FetchMarkersRequest{EpisodeExternalIds: &pluginv1.MarkerExternalIDs{TvdbId: fmt.Sprint(ids.TvDB[0])}}),
			} {
				for _, movie := range []bool{false, true} {
					got, want := aniDBEpisodesIn(view, req, movie), aniDBEpisodesIn(want, req, movie)
					if !reflect.DeepEqual(got, want) {
						t.Errorf("%s: AniDB episodes of %v = %v, want %v", name, req, got, want)
					}
					found += len(want)
				}
			}
		}
		if found < len(plan.Entries)*3 {
			t.Errorf("%s: only %d AniDB episodes found", name, found)
		}
		for groupID, memberIDs := range library.GroupSeries {
			got, ok := engine.GroupMembers(groupID)
			if !ok {
				t.Fatalf("%s: group %d is missing", name, groupID)
			}
			var members []shoko.Series
			episodes := map[int][]shoko.Episode{}
			for _, id := range memberIDs {
				members = append(members, whole.Series[id])
				episodes[id] = []shoko.Episode{whole.Episodes[id*10]}
			}
			for _, short := range []bool{false, true} {
				seasons, want := groupSeasons(whole.Groups[groupID], got, episodes, "", short), groupSeasons(whole.Groups[groupID], members, episodes, "", short)
				if !proto.Equal(seasons, want) {
					t.Errorf("%s: seasons = %v, want %v", name, seasons, want)
				}
				if short && want.Seasons[1].Title != "Seiya Kessen Hen" {
					t.Errorf("%s: season 2 is %q", name, want.Seasons[1].Title)
				}
			}
			for index := range members {
				images, want := seasonImageRecords(imageRecords(got[index].Images), 1), seasonImageRecords(imageRecords(members[index].Images), 1)
				if !proto.Equal(images, want) || len(want.Images) != 4 {
					t.Errorf("%s: images = %v, want %v", name, images, want)
				}
			}
			if !reflect.DeepEqual(topology.NewGroupLayout(got).SeasonBySeries, topology.NewGroupLayout(members).SeasonBySeries) {
				t.Errorf("%s: season numbers differ", name)
			}
		}
	}
	check("after the crawl", crawled)
	check("from disk", newEngine())

	data, err := os.ReadFile(vfs.SnapshotPath(root))
	if err != nil {
		t.Fatal(err)
	}
	var state map[string]any
	if err := json.Unmarshal(data, &state); err != nil {
		t.Fatal(err)
	}
	state["files"], state["series"], state["groups"], state["episodes"] = whole.Files, whole.Series, whole.Groups, whole.Episodes
	old, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if len(old) < 2*len(data) {
		t.Fatalf("the whole snapshot has %d bytes and the stored one %d", len(old), len(data))
	}
	if err := os.WriteFile(vfs.SnapshotPath(root), old, 0o600); err != nil {
		t.Fatal(err)
	}
	check("from 0.9.2", newEngine())
}
