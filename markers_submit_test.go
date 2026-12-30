package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pluginv1 "github.com/Silo-Server/silo-plugin-sdk/pkg/pluginproto/silo/plugin/v1"
	"github.com/crowquillx/silo-shoko-plugin/internal/animap"
	"github.com/crowquillx/silo-shoko-plugin/internal/reconcile"
	"github.com/crowquillx/silo-shoko-plugin/internal/shoko"
)

// shareFixture is a TheIntroDB that takes submissions, in front of the VFS of
// animapView, and a Shoko that links every file to one whole episode.
type shareFixture struct {
	server *markerServer
	view   *reconcile.View
	calls  []string // path and body of each request
	agent  string
	mapped string
	parts  []shoko.CrossReferencePercentage // how Shoko links each file
	code   int
	answer string
}

func newShareFixture(t *testing.T) *shareFixture {
	t.Helper()
	f := &shareFixture{code: http.StatusOK, answer: `{"ok":true,"submissions":[{"id":"abc","status":"pending","weight":1.5}]}`,
		mapped: `{"tvdb_id":5000,"type":"tv","mapping":"default","season":1,"episode":1,"tvdb_episode_id":4001}`}
	intro := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if id, ok := strings.CutPrefix(r.URL.Path, "/api/v3/File/"); ok {
			number, _ := strconv.Atoi(id)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(shoko.File{ID: number, Size: int64(1000 + number), SeriesIDs: episodeLinks(f.parts...)})
			return
		}
		body, _ := io.ReadAll(r.Body)
		f.calls = append(f.calls, strings.TrimSpace(r.URL.Path+" "+string(body)))
		if r.Header.Get("Authorization") != "Bearer key" {
			t.Errorf("authorization = %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/map" {
			_, _ = io.WriteString(w, f.mapped)
			return
		}
		f.agent = r.Header.Get("User-Agent")
		w.WriteHeader(f.code)
		_, _ = io.WriteString(w, f.answer)
	}))
	t.Cleanup(intro.Close)
	runtime := serverFor(t, intro.URL).runtime
	runtime.introBaseURL = intro.URL
	runtime.cfg.IntroDBAPIKey = "key"
	runtime.animap = &animap.Syncer{}
	runtime.animap.Install(animapFixtureIndex(t), "test")
	f.view = animapView()
	f.parts = []shoko.CrossReferencePercentage{{Start: 0, End: 100, Size: 100, Group: 1}}
	f.server = &markerServer{runtime: runtime, view: func() (*reconcile.View, error) { return f.view, nil }}
	return f
}

func episodeLinks(parts ...shoko.CrossReferencePercentage) []shoko.FileCrossReference {
	var link shoko.FileCrossReference
	for _, part := range parts {
		link.EpisodeIDs = append(link.EpisodeIDs, shoko.EpisodeCrossReferenceIDs{Percentage: part})
	}
	return []shoko.FileCrossReference{link}
}

func shareRequest(season, number int, size int64) *pluginv1.SubmitMarkerRequest {
	return &pluginv1.SubmitMarkerRequest{
		ItemType: "episode", SeasonNumber: int32(season), EpisodeNumber: int32(number), FileSize: size,
		ExternalIds: &pluginv1.MarkerExternalIDs{TmdbId: "45790", TvdbId: "262954"},
		Segment:     "intro", StartSeconds: proto.Float64(30), EndSeconds: proto.Float64(120),
		DurationSeconds: 1420, Source: "scanner", Algorithm: "chapter:v1", Confidence: 0.99,
	}
}

func TestSubmitMarkerSharesWhereAnimapPlacesIt(t *testing.T) {
	for _, test := range []struct {
		name    string
		request *pluginv1.SubmitMarkerRequest
		mapped  string
		want    []string
	}{
		{"a regular episode by AniDB ID", shareRequest(1, 1, 1001), "", []string{
			`/map {"anidb_id":100,"episode":1,"type":"tv"}`,
			`/submit {"anidb_id":100,"end_ms":120000,"episode":1,"segment":"intro","start_ms":30000,"type":"tv","video_duration_ms":1420000}`,
		}},
		{"a special by its TheTVDB number", shareRequest(0, 1, 1008), `{"tvdb_id":5000,"type":"tv","season":0,"episode":3,"tvdb_episode_id":90003}`, []string{
			`/map {"episode":3,"season":0,"tvdb_id":5000,"type":"tv"}`,
			`/submit {"end_ms":120000,"episode":3,"season":0,"segment":"intro","start_ms":30000,"tvdb_id":5000,"type":"tv","video_duration_ms":1420000}`,
		}},
		{"a film in a group", shareRequest(2, 1, 1007), `{"tvdb_id":276,"type":"movie","season":null}`, []string{
			`/map {"tmdb_id":777,"type":"movie"}`,
			`/submit {"end_ms":120000,"segment":"intro","start_ms":30000,"tmdb_id":777,"type":"movie","video_duration_ms":1420000}`,
		}},
		{"a movie", &pluginv1.SubmitMarkerRequest{ItemType: "movie", FileSize: 1007, Segment: "credits", StartSeconds: proto.Float64(1300), EndSeconds: proto.Float64(1420), DurationSeconds: 1420, Algorithm: "chapter:v1"},
			`{"tvdb_id":276,"type":"movie"}`, []string{
				`/map {"tmdb_id":777,"type":"movie"}`,
				`/submit {"end_ms":null,"segment":"credits","start_ms":1300000,"tmdb_id":777,"type":"movie","video_duration_ms":1420000}`,
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newShareFixture(t)
			if test.mapped != "" {
				f.mapped = test.mapped
			}
			response, err := f.server.SubmitMarker(context.Background(), test.request)
			if err != nil {
				t.Fatal(err)
			}
			if response.GetSubmissionId() != "abc" || response.GetStatus() != "pending" || response.GetWeight() != 1.5 {
				t.Fatalf("response = %v", response)
			}
			if strings.Join(f.calls, "\n") != strings.Join(test.want, "\n") {
				t.Fatalf("calls =\n%s\nwant\n%s", strings.Join(f.calls, "\n"), strings.Join(test.want, "\n"))
			}
			if !strings.HasSuffix(f.agent, "; detection=chapter:v1)") {
				t.Fatalf("user agent = %q", f.agent)
			}
		})
	}
}

// Nothing that is not certain reaches /submit.
func TestSubmitMarkerRefusesDoubt(t *testing.T) {
	whole := shoko.CrossReferencePercentage{Start: 0, End: 100, Size: 100, Group: 1}
	for _, test := range []struct {
		name    string
		request *pluginv1.SubmitMarkerRequest
		change  func(*shareFixture, *pluginv1.SubmitMarkerRequest)
		code    codes.Code
	}{
		{"several TheTVDB episodes", shareRequest(1, 3, 1003), nil, codes.InvalidArgument},
		{"a default placement", shareRequest(1, 4, 1006), nil, codes.InvalidArgument},
		{"a default placement with a TMDB link", shareRequest(1, 5, 1009), nil, codes.InvalidArgument},
		{"nowhere on TheTVDB", shareRequest(0, 401, 1005), nil, codes.InvalidArgument},
		{"an anime animap does not know", shareRequest(1, 1, 1004), nil, codes.InvalidArgument},
		{"a special without a TheTVDB ID", shareRequest(0, 2, 1002), nil, codes.InvalidArgument},
		{"a file outside the VFS", shareRequest(1, 1, 999), nil, codes.InvalidArgument},
		{"no file size", shareRequest(1, 1, 0), nil, codes.InvalidArgument},
		{"a file of two episodes", shareRequest(1, 1, 1001), func(f *shareFixture, _ *pluginv1.SubmitMarkerRequest) {
			f.parts = []shoko.CrossReferencePercentage{whole, whole}
		}, codes.InvalidArgument},
		{"part of an episode", shareRequest(1, 1, 1001), func(f *shareFixture, _ *pluginv1.SubmitMarkerRequest) {
			f.parts = []shoko.CrossReferencePercentage{{Start: 0, End: 50, Size: 50, Group: 2}}
		}, codes.InvalidArgument},
		{"an unknown share of an episode", shareRequest(1, 1, 1001), func(f *shareFixture, _ *pluginv1.SubmitMarkerRequest) {
			f.parts = []shoko.CrossReferencePercentage{{}}
		}, codes.InvalidArgument},
		{"a place on another series", shareRequest(1, 1, 1001), func(f *shareFixture, _ *pluginv1.SubmitMarkerRequest) {
			f.mapped = `{"tvdb_id":5001,"type":"tv","season":1,"episode":1}`
		}, codes.InvalidArgument},
		{"a special on another TheTVDB episode", shareRequest(0, 1, 1008), func(f *shareFixture, _ *pluginv1.SubmitMarkerRequest) {
			f.mapped = `{"tvdb_id":5000,"type":"tv","season":0,"episode":3,"tvdb_episode_id":90004}`
		}, codes.InvalidArgument},
		{"no such segment", shareRequest(1, 1, 1001), func(_ *shareFixture, r *pluginv1.SubmitMarkerRequest) {
			r.Absent, r.StartSeconds, r.EndSeconds = true, nil, nil
		}, codes.InvalidArgument},
		{"what reads as no intro", shareRequest(1, 1, 1001), func(_ *shareFixture, r *pluginv1.SubmitMarkerRequest) {
			r.StartSeconds, r.EndSeconds = proto.Float64(0), proto.Float64(0)
		}, codes.InvalidArgument},
		{"animap off", shareRequest(1, 1, 1001), func(f *shareFixture, _ *pluginv1.SubmitMarkerRequest) {
			f.server.runtime.animap.Configure(false, "", "")
		}, codes.FailedPrecondition},
		{"no key", shareRequest(1, 1, 1001), func(f *shareFixture, _ *pluginv1.SubmitMarkerRequest) {
			f.server.runtime.cfg.IntroDBAPIKey = ""
		}, codes.FailedPrecondition},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newShareFixture(t)
			if test.change != nil {
				test.change(f, test.request)
			}
			_, err := f.server.SubmitMarker(context.Background(), test.request)
			if status.Code(err) != test.code {
				t.Fatalf("err = %v, want %s", err, test.code)
			}
			for _, call := range f.calls {
				if strings.HasPrefix(call, "/submit") {
					t.Fatalf("submitted: %s", call)
				}
			}
		})
	}
}

func TestSubmitMarkerTellsSiloWhatToDo(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		answer string
		code   codes.Code
	}{
		{"a duplicate", 409, `{"error":"You have already submitted this exact segment"}`, codes.AlreadyExists},
		{"an ambiguous anime", 409, `{"error":"x","code":"anime_id_ambiguous"}`, codes.InvalidArgument},
		{"a refusal", 400, `{"error":"intro duration must not exceed"}`, codes.InvalidArgument},
		{"a spent budget", 429, `{"code":"usage_limit_exceeded"}`, codes.ResourceExhausted},
		{"an account that cannot be checked", 503, `{"error":"try later"}`, codes.ResourceExhausted},
		{"a bad key", 401, `{"error":"Invalid or expired token"}`, codes.FailedPrecondition},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newShareFixture(t)
			f.code, f.answer = test.status, test.answer
			_, err := f.server.SubmitMarker(context.Background(), shareRequest(1, 1, 1001))
			if status.Code(err) != test.code {
				t.Fatalf("err = %v, want %s", err, test.code)
			}
		})
	}
}

// The host reads sharing support from the manifest, and must not turn it on.
func TestManifestOffersSharingOffByDefault(t *testing.T) {
	var manifest struct {
		Capabilities []struct {
			Type     string         `json:"type"`
			Metadata map[string]any `json:"metadata"`
		} `json:"capabilities"`
	}
	if err := json.Unmarshal(manifestJSON, &manifest); err != nil {
		t.Fatal(err)
	}
	for _, capability := range manifest.Capabilities {
		if capability.Type == "marker_provider.v1" {
			if capability.Metadata["supports_contribution"] != true || capability.Metadata["default_contribute_enabled"] != false {
				t.Fatalf("metadata = %v", capability.Metadata)
			}
			return
		}
	}
	t.Fatal("no marker provider")
}
