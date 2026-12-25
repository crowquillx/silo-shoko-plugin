package shoko

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func testClient(t *testing.T, apiKey string, handler http.Handler) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := NewClient(Config{BaseURL: server.URL, APIKey: apiKey})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestFilesForManagedFolderUsesAPIKeyAndPaginationShape(t *testing.T) {
	var requests int
	client := testClient(t, "test-key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("apikey") != "test-key" {
			t.Fatalf("apikey header = %q", r.Header.Get("apikey"))
		}
		if r.URL.Path != "/api/v3/ManagedFolder/1/File" {
			t.Fatalf("path = %q", r.URL.Path)
		}
		if r.URL.Query().Get("include") != "XRefs" {
			t.Fatalf("include = %q", r.URL.Query().Get("include"))
		}
		requests++
		if r.URL.Query().Get("page") != "1" {
			t.Fatalf("page = %q", r.URL.Query().Get("page"))
		}
		fmt.Fprint(w, `{"total":1,"list":[{"id":9,"size":123,"locations":[{"id":3,"fileId":9,"managedFolderId":1,"relativePath":"Show/Episode.mkv","isAccessible":true}],"seriesIds":[]}]}`)
	}))
	files, err := client.FilesForManagedFolder(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].ID != 9 || requests != 1 {
		t.Fatalf("files = %#v, requests = %d", files, requests)
	}
}

func TestDecodePageAcceptsArray(t *testing.T) {
	items, total, err := decodePage[ManagedFolder]([]byte(`[{"id":1,"name":"Anime","path":"/media"}]`))
	if err != nil {
		t.Fatal(err)
	}
	if total != 1 || len(items) != 1 || items[0].ID != 1 {
		t.Fatalf("items=%#v total=%d", items, total)
	}
}

func TestNewClientRejectsCredentialURL(t *testing.T) {
	if _, err := NewClient(Config{BaseURL: "http://user:pass@example", APIKey: "secret"}); err == nil {
		t.Fatal("credential URL accepted")
	}
}

func TestSnapshotBuildsReferencedGraph(t *testing.T) {
	client := testClient(t, "secret", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/api/v3/ManagedFolder":
			fmt.Fprint(w, `[{"id":1,"name":"Anime","path":"/media/anime"}]`)
		case r.URL.Path == "/api/v3/ManagedFolder/1/File":
			fmt.Fprint(w, `{"total":1,"list":[{"id":9,"locations":[{"id":3,"fileId":9,"managedFolderId":1,"relativePath":"Show/Episode.mkv","isAccessible":true}],"seriesIds":[{"seriesId":{"id":7},"episodeIds":[{"id":42,"aniDB":9001}]}]}]}`)
		case r.URL.Path == "/api/v3/Series/7":
			fmt.Fprint(w, `{"ids":{"id":7,"aniDB":100},"name":"Show","aniDB":{"id":100,"type":"TV"}}`)
		case r.URL.Path == "/api/v3/Series/7/Episode":
			fmt.Fprint(w, `{"total":1,"list":[{"ids":{"id":42,"parentSeries":7,"aniDB":9001},"name":"Episode one","aniDB":{"id":9001,"animeID":100,"type":"Episode","episodeNumber":1}}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	snapshot, err := client.Snapshot(context.Background(), []int{1})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Files) != 1 || len(snapshot.Series) != 1 || len(snapshot.Episodes) != 1 {
		t.Fatalf("snapshot = %#v", snapshot)
	}
	if snapshot.Groups == nil || snapshot.GroupSeries == nil {
		t.Fatalf("ungrouped snapshot maps are nil: %#v", snapshot)
	}
}

func TestAnimeMetadataAirYear(t *testing.T) {
	tests := []struct {
		name     string
		metadata *AnimeMetadata
		want     int
	}{
		{name: "date", metadata: &AnimeMetadata{AirDate: "2014-07-06"}, want: 2014},
		{name: "invalid", metadata: &AnimeMetadata{AirDate: "2014"}, want: 0},
		{name: "missing", metadata: nil, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.metadata.AirYear(); got != tt.want {
				t.Fatalf("AirYear() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestSnapshotFetchesDirectGroupMembersWithoutTheirEpisodes(t *testing.T) {
	var unrelatedEpisodeRequests int
	client := testClient(t, "secret", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/v3/ManagedFolder":
			fmt.Fprint(w, `[{"id":1,"name":"Anime","path":"/media/anime"}]`)
		case "/api/v3/ManagedFolder/1/File":
			fmt.Fprint(w, `{"total":1,"list":[{"id":9,"seriesIds":[{"seriesId":{"id":7},"episodeIds":[{"id":42}]}]}]}`)
		case "/api/v3/Series/7":
			fmt.Fprint(w, `{"ids":{"id":7,"parentGroup":3},"name":"Show","aniDB":{"id":100,"type":"TV"}}`)
		case "/api/v3/Series/7/Episode":
			fmt.Fprint(w, `{"total":1,"list":[{"ids":{"id":42,"parentSeries":7},"name":"Episode one"}]}`)
		case "/api/v3/Group/3":
			fmt.Fprint(w, `{"ids":{"id":3,"mainSeries":7,"mainAnime":100,"topLevelGroup":3},"name":"Group","images":{"posters":[],"backdrops":[],"banners":[],"logos":[],"discs":[]}}`)
		case "/api/v3/Group/3/Series":
			if r.URL.Query().Get("recursive") != "false" || r.URL.Query().Get("includeDataFrom") != "AniDB" {
				t.Fatalf("group series query = %v", r.URL.Query())
			}
			fmt.Fprint(w, `[{"ids":{"id":11},"name":"Unrelated group member","aniDB":{"id":101,"type":"TV"}},{"ids":{"id":7},"name":"Show"}]`)
		case "/api/v3/Series/11/Episode":
			unrelatedEpisodeRequests++
			http.Error(w, "unrelated group member episode request", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	snapshot, err := client.Snapshot(context.Background(), []int{1})
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Groups) != 1 || len(snapshot.Series) != 2 || len(snapshot.Episodes) != 1 {
		t.Fatalf("snapshot graph = %#v", snapshot)
	}
	gotMembers := snapshot.GroupSeries[3]
	// Members stay in Shoko's order, which decides the group's season numbers.
	if len(gotMembers) != 2 || gotMembers[0] != 11 || gotMembers[1] != 7 {
		t.Fatalf("group members = %v", gotMembers)
	}
	if unrelatedEpisodeRequests != 0 {
		t.Fatalf("unrelated episode requests = %d", unrelatedEpisodeRequests)
	}
}

func TestFolderRouteFallsBackToImportFolderOnStableServers(t *testing.T) {
	var managedRequests int
	client := testClient(t, "key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/ImportFolder":
			fmt.Fprint(w, `[{"ID":3,"Name":"Anime","Path":"/anime/"}]`)
		case "/api/v3/ImportFolder/3/File":
			fmt.Fprint(w, `{"Total":1,"List":[{"ID":1,"Locations":[{"ImportFolderID":3,"RelativePath":"a.mkv","IsAccessible":true}]}]}`)
		default:
			managedRequests++
			http.NotFound(w, r)
		}
	}))

	folders, err := client.ManagedFolders(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(folders) != 1 || folders[0].ID != 3 {
		t.Fatalf("folders = %#v", folders)
	}
	if managedRequests != 1 {
		t.Fatalf("managed requests = %d, want 1", managedRequests)
	}
	files, err := client.FilesForManagedFolder(context.Background(), 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Locations[0].ManagedFolderID != 3 {
		t.Fatalf("files = %#v", files)
	}
	if managedRequests != 1 {
		t.Fatalf("detected route was not remembered: %d managed requests", managedRequests)
	}
}

// A crawl resumed in a new process fetches a file page before listing folders.
func TestFilePageDetectsRouteWithoutListingFolders(t *testing.T) {
	client := testClient(t, "key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/ImportFolder/3/File" {
			http.NotFound(w, r)
			return
		}
		fmt.Fprint(w, `{"Total":0,"List":[]}`)
	}))
	if _, _, err := client.FilesForManagedFolderPage(context.Background(), 3, 1); err != nil {
		t.Fatal(err)
	}
}

func TestFolderRouteFollowsAServerUpgrade(t *testing.T) {
	daily := false
	client := testClient(t, "key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if (daily && r.URL.Path == "/api/v3/ManagedFolder") || (!daily && r.URL.Path == "/api/v3/ImportFolder") {
			fmt.Fprint(w, `[]`)
			return
		}
		http.NotFound(w, r)
	}))
	if _, err := client.ManagedFolders(context.Background()); err != nil {
		t.Fatal(err)
	}
	daily = true
	if _, err := client.ManagedFolders(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestFolderRouteReportsAuthFailureWithoutFallingBack(t *testing.T) {
	var requests int
	client := testClient(t, "key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.WriteHeader(http.StatusUnauthorized)
	}))
	_, err := client.ManagedFolders(context.Background())
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusUnauthorized {
		t.Fatalf("err = %v", err)
	}
	if requests != 1 {
		t.Fatalf("requests = %d, want 1", requests)
	}
}

func TestFolderRouteExplainsAServerThatIsNotShoko(t *testing.T) {
	client := testClient(t, "key", http.NotFoundHandler())
	_, err := client.ManagedFolders(context.Background())
	if err == nil || !strings.Contains(err.Error(), "check that the server URL") {
		t.Fatalf("err = %v", err)
	}
}

func TestImageAvailabilityOnBothServerGenerations(t *testing.T) {
	var images []Image
	if err := json.Unmarshal([]byte(`[
		{"ID":1,"Type":"Poster","Source":"AniDB","RelativeFilepath":"/1"},
		{"ID":2,"Type":"Poster","Source":"AniDB","RelativeFilepath":null},
		{"ID":3,"UID":"x","Available":true},
		{"ID":4,"UID":"y","Available":false,"RelativeFilepath":"/4"}
	]`), &images); err != nil {
		t.Fatal(err)
	}
	for index, want := range []bool{true, false, true, false} {
		if images[index].Available != want {
			t.Errorf("image %d available = %v, want %v", index, images[index].Available, want)
		}
	}
	if images[0].ID != 1 || images[0].Source != "AniDB" || images[0].Type != "Poster" {
		t.Errorf("image = %#v", images[0])
	}
}

// Crawl state is persisted as JSON, so decoded values must survive a round trip.
func TestNormalizedModelsSurviveRoundTrip(t *testing.T) {
	var location Location
	if err := json.Unmarshal([]byte(`{"ImportFolderID":7,"RelativePath":"a.mkv"}`), &location); err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(location)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Location
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.ManagedFolderID != 7 {
		t.Fatalf("decoded = %#v", decoded)
	}
	var image Image
	if err := json.Unmarshal([]byte(`{"ID":1,"RelativeFilepath":"/1"}`), &image); err != nil {
		t.Fatal(err)
	}
	encoded, err = json.Marshal(image)
	if err != nil {
		t.Fatal(err)
	}
	var decodedImage Image
	if err := json.Unmarshal(encoded, &decodedImage); err != nil {
		t.Fatal(err)
	}
	if !decodedImage.Available {
		t.Fatalf("decoded image = %#v", decodedImage)
	}
}

func TestShowPostersReadsTheSeasonPostersList(t *testing.T) {
	client := testClient(t, "test-key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/plugin/season-posters/show-posters" || r.Header.Get("apikey") != "test-key" {
			t.Errorf("request = %s apikey=%q", r.URL.Path, r.Header.Get("apikey"))
		}
		fmt.Fprint(w, `{"shows":[`+
			`{"key":"group:933","groupId":933,"mainSeriesId":102,"imageId":"78141125-0278-55f6-8034-32152fa1a5ed","specialsImageId":"22222222-2222-4222-8222-222222222222"},`+
			`{"key":"group:934","groupId":934,"mainSeriesId":103,"imageId":null,"specialsImageId":"33333333-3333-4333-8333-333333333333"},`+
			`{"key":"group:935","groupId":935,"mainSeriesId":104,"imageId":"44444444-4444-4444-8444-444444444444"},`+
			`{"key":"series:4","groupId":null,"mainSeriesId":4,"imageId":"11111111-1111-4111-8111-111111111111"}]}`)
	}))
	posters, err := client.ShowPosters(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := map[int]ShowPoster{
		933: {Show: "78141125-0278-55f6-8034-32152fa1a5ed", Specials: "22222222-2222-4222-8222-222222222222"},
		934: {Specials: "33333333-3333-4333-8333-333333333333"},
		935: {Show: "44444444-4444-4444-8444-444444444444"},
	}
	if !reflect.DeepEqual(posters, want) {
		t.Fatalf("posters = %#v", posters)
	}
}

func TestShowPostersWithoutThePlugin(t *testing.T) {
	client := testClient(t, "test-key", http.NotFoundHandler())
	posters, err := client.ShowPosters(context.Background())
	if err != nil || len(posters) != 0 {
		t.Fatalf("posters = %#v, err = %v", posters, err)
	}
}

func TestImageDownloadsWithTheAPIKey(t *testing.T) {
	client := testClient(t, "test-key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("apikey") != "test-key" || r.URL.Path != "/api/v3/Image/9f8c7d6e-5b4a-4c3d-8e2f-1a0b9c8d7e6f" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "image/webp")
		fmt.Fprint(w, "image bytes")
	}))

	data, contentType, err := client.Image(context.Background(), "9f8c7d6e-5b4a-4c3d-8e2f-1a0b9c8d7e6f")
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "image bytes" || contentType != "image/webp" {
		t.Fatalf("image = %q as %q", data, contentType)
	}
	var httpErr *HTTPError
	if _, _, err := client.Image(context.Background(), "00000000-0000-4000-8000-000000000000"); !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusNotFound {
		t.Fatalf("missing image err = %v", err)
	}
}

func TestMarkEpisodeWatchedAndCurrentUser(t *testing.T) {
	var marked string
	client := testClient(t, "user-key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("apikey") != "user-key" {
			t.Fatalf("apikey header = %q", r.Header.Get("apikey"))
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/v3/User/Current":
			fmt.Fprint(w, `{"ID":5,"Username":"tan","IsAdmin":false}`)
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/Episode/42/Watched/true":
			marked = r.URL.Path
		case r.Method == http.MethodPost && r.URL.Path == "/api/v3/Episode/43/Watched/true":
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, "no episode, key user-key")
		default:
			t.Fatalf("unexpected %s %s", r.Method, r.URL.Path)
		}
	}))
	user, err := client.CurrentUser(context.Background())
	if err != nil || user.ID != 5 || user.Username != "tan" {
		t.Fatalf("user = %+v, err = %v", user, err)
	}
	if err := client.MarkEpisodeWatched(context.Background(), 42); err != nil || marked == "" {
		t.Fatalf("marked = %q, err = %v", marked, err)
	}
	err = client.MarkEpisodeWatched(context.Background(), 43)
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusNotFound || strings.Contains(err.Error(), "user-key") {
		t.Fatalf("err = %v", err)
	}
	if err := client.MarkEpisodeWatched(context.Background(), 0); err == nil {
		t.Fatal("episode 0 should be rejected")
	}
}

func TestNotFoundTellsAMissingItemFromAMissingRoute(t *testing.T) {
	client := testClient(t, "key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v3/Series/1":
			// How Shoko answers for an item it does not have.
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`"No Series entry for the given seriesID"`))
		case "/api/v3/Series/2":
			// A reverse proxy's page for a path it does not forward.
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("<html><body>404 Not Found</body></html>"))
		default:
			// How Shoko answers for a route it does not serve, such as any
			// APIv3 route while APIv3 is turned off.
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	ctx := context.Background()

	_, err := client.Series(ctx, 1)
	if !IsNotFound(err) || IsRouteMissing(err) {
		t.Fatalf("missing series: IsNotFound = %v, IsRouteMissing = %v", IsNotFound(err), IsRouteMissing(err))
	}
	for _, id := range []int{2, 3} {
		_, err = client.Series(ctx, id)
		if IsNotFound(err) || !IsRouteMissing(err) || !strings.Contains(err.Error(), "APIv3") {
			t.Fatalf("series %d: IsNotFound = %v, IsRouteMissing = %v, error %v", id, IsNotFound(err), IsRouteMissing(err), err)
		}
	}
	if _, found, err := client.TMDBEpisode(ctx, 5); found || !IsRouteMissing(err) {
		t.Fatalf("TMDB episode while APIv3 is off = %v, %v; want a missing-route error, not \"no episode\"", found, err)
	}
	if _, err := client.ManagedFolders(ctx); err == nil || !strings.Contains(err.Error(), "APIv3 is turned on") {
		t.Fatalf("managed folders while APIv3 is off = %v", err)
	}
}

// Daily servers send the entries a file is linked to directly, and a file
// linked only to sources other than AniDB has no SeriesIDs
// (ShokoAnime/ShokoServer@ebb30535).
func TestFileLinkedOnlyToOtherSources(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		sources []string
		only    bool
	}{
		{
			name:    "only TMDB",
			body:    `{"ID":1,"SeriesIDs":[],"MetadataCrossReferences":[{"IDs":["tmdb://episode/12","TMDB://show/3"],"PercentageStart":0,"PercentageEnd":100},{"IDs":["tvdb://episode/9"]}]}`,
			sources: []string{"tmdb", "tvdb"},
			only:    true,
		},
		{
			// Only a file without AniDB links keeps them, so the crawl state
			// does not store them for every file.
			name: "AniDB too",
			body: `{"ID":2,"SeriesIDs":[{"SeriesID":{"ID":7},"EpisodeIDs":[{"ID":42}]}],"MetadataCrossReferences":[{"IDs":["anidb://episode/5"]}]}`,
		},
		{name: "unrecognized", body: `{"ID":3,"SeriesIDs":[],"MetadataCrossReferences":[]}`},
		{name: "stable server", body: `{"ID":4,"SeriesIDs":[]}`},
		{name: "unreadable IDs", body: `{"ID":5,"MetadataCrossReferences":[{"IDs":["","tmdb"]}]}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var file File
			if err := json.Unmarshal([]byte(tt.body), &file); err != nil {
				t.Fatal(err)
			}
			if got := MetadataSources(file.MetadataCrossReferences); !reflect.DeepEqual(got, tt.sources) {
				t.Errorf("MetadataSources = %v, want %v", got, tt.sources)
			}
			if got := file.LinkedOnlyElsewhere(); got != tt.only {
				t.Errorf("LinkedOnlyElsewhere = %v, want %v", got, tt.only)
			}
		})
	}
}

func TestIsUnreachableMeansNoCompleteReply(t *testing.T) {
	for name, test := range map[string]struct {
		handler http.HandlerFunc
		want    bool
	}{
		"no answer": {func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }, true},
		"body never ends": {func(w http.ResponseWriter, r *http.Request) {
			fmt.Fprint(w, `{"watched":`)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}, true},
		"dropped before the reply": {func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }, true},
		"dropped during the reply": {func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "100")
			fmt.Fprint(w, `{"watched":`)
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		}, true},
		"HTTP 500":        {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }, false},
		"HTTP 408":        {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusRequestTimeout) }, false},
		"HTTP 504":        {func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusGatewayTimeout) }, false},
		"unreadable JSON": {func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, `{"watched":`) }, false},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(test.handler)
			defer server.Close()
			client, err := NewClient(Config{BaseURL: server.URL, APIKey: "test-key", HTTPClient: &http.Client{Timeout: 500 * time.Millisecond}})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.EpisodeWatched(context.Background(), 1)
			if err == nil || IsUnreachable(err) != test.want {
				t.Fatalf("IsUnreachable(%v) = %t, want %t", err, IsUnreachable(err), test.want)
			}
		})
	}
	if IsUnreachable(nil) {
		t.Fatal("a request that worked counts as unreachable")
	}
}

func TestImageReportsShokosMessage(t *testing.T) {
	client := testClient(t, "secret", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "The requested image is not available, secret", http.StatusNotFound)
	}))
	_, _, err := client.Image(context.Background(), "gone")
	if !IsNotFound(err) || !strings.Contains(err.Error(), "not available, [redacted]") {
		t.Fatalf("err = %v", err)
	}
}

func TestFolderRouteKeepsTheMessageAboutAMissingFolder(t *testing.T) {
	for _, served := range []string{managedFolderRoute, importFolderRoute} {
		client := testClient(t, "key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, "/api/v3"+served+"/") {
				http.Error(w, "No Folder entry for the given folderID", http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		for _, last := range []string{managedFolderRoute, importFolderRoute} {
			client.setFolderRoute(last)
			_, err := client.FilesForManagedFolder(context.Background(), 3)
			if !IsNotFound(err) || !strings.Contains(err.Error(), "No Folder entry") {
				t.Errorf("%s served, %s tried first: err = %v", served, last, err)
			}
		}
	}
}

func TestFetchGraphLeavesOutWhatIsGone(t *testing.T) {
	ref := func(series, episode int) FileCrossReference {
		return FileCrossReference{SeriesID: SeriesCrossReferenceIDs{ID: &series}, EpisodeIDs: []EpisodeCrossReferenceIDs{{ID: &episode}}}
	}
	files := []File{{ID: 1, SeriesIDs: []FileCrossReference{ref(1, 101), ref(2, 102), ref(3, 103)}}}
	status, message := 0, ""
	refused := ""
	client := testClient(t, "key", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, apiPrefix)
		if path == refused {
			http.Error(w, message, status)
			return
		}
		var id int
		switch {
		case strings.HasPrefix(path, "/Episode/"):
			fmt.Sscanf(path, "/Episode/%d", &id)
			fmt.Fprintf(w, `{"ids":{"id":%d,"parentSeries":%d}}`, id, id-100)
		case strings.HasSuffix(path, "/Episode"):
			fmt.Fprint(w, `{"total":0,"list":[]}`)
		case strings.HasPrefix(path, "/Series/"):
			fmt.Sscanf(path, "/Series/%d", &id)
			fmt.Fprintf(w, `{"ids":{"id":%d,"parentGroup":%d}}`, id, id)
		case strings.HasSuffix(path, "/Series"):
			fmt.Sscanf(path, "/Group/%d", &id)
			fmt.Fprintf(w, `[{"ids":{"id":%d,"parentGroup":%d}}]`, id, id)
		default:
			fmt.Sscanf(path, "/Group/%d", &id)
			fmt.Fprintf(w, `{"ids":{"id":%d}}`, id)
		}
	}))
	for _, refused = range []string{"/Series/2", "/Episode/102", "/Group/2", "/Group/2/Series"} {
		status, message = http.StatusNotFound, "No entry"
		if _, _, _, _, err := client.FetchGraph(context.Background(), files); err == nil {
			t.Errorf("%s: a refusal that is not Shoko's was accepted", refused)
		}
		for status, message = range map[int]string{
			http.StatusNotFound:  "No Series entry for the given seriesID",
			http.StatusForbidden: "Accessing Series is not allowed for the current user",
		} {
			groups, _, series, episodes, err := client.FetchGraph(context.Background(), files)
			if err != nil {
				t.Errorf("%d %s: %v", status, refused, err)
				continue
			}
			if got := len(groups) + len(series) + len(episodes); got >= 9 || got < 7 {
				t.Errorf("%d %s: %d groups, %d series, %d episodes", status, refused, len(groups), len(series), len(episodes))
			}
		}
	}
}
