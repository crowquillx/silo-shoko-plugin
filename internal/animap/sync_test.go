package animap

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// releaseServer serves animap releases the way GitHub does: the latest
// release redirects to its tag, and each tag has the file and its checksum.
type releaseServer struct {
	mu        sync.Mutex
	tag       string
	data      []byte
	sum       string
	downloads int
	server    *httptest.Server
}

func newReleaseServer(t *testing.T, tag string, data []byte) *releaseServer {
	t.Helper()
	r := &releaseServer{}
	r.publish(tag, data)
	r.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		r.mu.Lock()
		defer r.mu.Unlock()
		switch req.URL.Path {
		case "/cplieger/animap/releases/latest":
			http.Redirect(w, req, "/cplieger/animap/releases/tag/"+r.tag, http.StatusFound)
		case "/cplieger/animap/releases/download/" + r.tag + "/animap.json":
			r.downloads++
			_, _ = w.Write(r.data)
		case "/cplieger/animap/releases/download/" + r.tag + "/animap.json.sha256":
			_, _ = w.Write([]byte(r.sum + "  animap.json\n"))
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(r.server.Close)
	return r
}

func (r *releaseServer) publish(tag string, data []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sum := sha256.Sum256(data)
	r.tag, r.data, r.sum = tag, data, hex.EncodeToString(sum[:])
}

func (r *releaseServer) downloaded() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.downloads
}

func fixtureBytes(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/animap.json")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func testSyncer(baseURL, dir string) *Syncer {
	s := NewSyncer()
	s.BaseURL = baseURL
	s.MinAnime = 1
	s.status.Enabled = true
	s.dataPath, s.statePath = filepath.Join(dir, "animap.json"), filepath.Join(dir, "animap-state.json")
	return s
}

func TestSyncDownloadsChecksAndSaves(t *testing.T) {
	data := fixtureBytes(t)
	releases := newReleaseServer(t, "v2026.12.07", data)
	dir := t.TempDir()
	s := testSyncer(releases.server.URL, dir)
	ctx := context.Background()

	if err := s.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if s.Index().Anime() != 5 || s.Status().Tag != "v2026.12.07" || s.Status().LastError != "" || s.Status().CheckedAt.IsZero() {
		t.Fatalf("status = %+v", s.Status())
	}
	saved, err := os.ReadFile(filepath.Join(dir, "animap.json"))
	if err != nil || string(saved) != string(data) {
		t.Fatalf("saved copy = %d bytes, %v", len(saved), err)
	}

	// An unchanged release is not downloaded again.
	if err := s.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if releases.downloaded() != 1 {
		t.Fatalf("downloads = %d", releases.downloaded())
	}

	// A release that does not match its checksum is refused, and the mapping
	// in use is kept.
	releases.publish("v2026.12.14", data)
	releases.mu.Lock()
	releases.sum = strings.Repeat("0", 64)
	releases.mu.Unlock()
	if err := s.Check(ctx); err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("err = %v", err)
	}
	if s.Index() == nil || s.Status().Tag != "v2026.12.07" || !strings.Contains(s.Status().LastError, "SHA-256") {
		t.Fatalf("status after a bad release = %+v", s.Status())
	}

	// So is one that is not a valid file.
	releases.publish("v2026.12.15", []byte(`{"version":3}`))
	if err := s.Check(ctx); err == nil {
		t.Fatal("an invalid release was accepted")
	}
	if s.Status().Tag != "v2026.12.07" {
		t.Fatalf("status = %+v", s.Status())
	}

	// A restart uses the saved copy, with the error it saved.
	restarted := testSyncer("http://127.0.0.1:1", dir)
	if err := restarted.load(); err != nil {
		t.Fatal(err)
	}
	if restarted.Index().Anime() != 5 || restarted.Status().Tag != "v2026.12.07" || restarted.Status().LastError == "" {
		t.Fatalf("restarted status = %+v", restarted.Status())
	}

	// A good new release replaces it.
	releases.publish("v2026.12.21", data)
	if err := s.Check(ctx); err != nil {
		t.Fatal(err)
	}
	if s.Status().Tag != "v2026.12.21" || s.Status().LastError != "" {
		t.Fatalf("status = %+v", s.Status())
	}
}

func TestSyncRefusesTooFewAnime(t *testing.T) {
	releases := newReleaseServer(t, "v1", fixtureBytes(t))
	s := testSyncer(releases.server.URL, t.TempDir())
	s.MinAnime = 100
	if err := s.Check(context.Background()); err == nil || s.Index() != nil {
		t.Fatalf("err = %v, index = %v", err, s.Index())
	}
}

func TestSyncSavedCopyMustMatchItsChecksum(t *testing.T) {
	releases := newReleaseServer(t, "v1", fixtureBytes(t))
	dir := t.TempDir()
	if err := testSyncer(releases.server.URL, dir).Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "animap.json"), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	restarted := testSyncer(releases.server.URL, dir)
	if err := restarted.load(); err == nil || restarted.Index() != nil {
		t.Fatalf("a damaged copy was used: %v", err)
	}
	// The next check downloads the release again.
	if err := restarted.Check(context.Background()); err != nil || restarted.Index() == nil {
		t.Fatalf("err = %v", err)
	}
}

func TestSyncerOffOffersNoMapping(t *testing.T) {
	s := &Syncer{}
	s.Install(loadFixture(t), "test")
	if s.Index() == nil {
		t.Fatal("installed mapping not offered")
	}
	s.Configure(false, "", "")
	if s.Index() != nil || s.Status().Enabled {
		t.Fatal("a turned-off syncer offered its mapping")
	}
	var nilSyncer *Syncer
	nilSyncer.Configure(true, "", "")
	if nilSyncer.Index() != nil {
		t.Fatal("nil syncer offered a mapping")
	}
}

func TestParseChecksum(t *testing.T) {
	sum := strings.Repeat("ab", 32)
	for _, test := range []struct {
		line string
		ok   bool
	}{
		{sum + "  animap.json\n", true},
		{sum + " *animap.json", true},
		{sum, true},
		{sum + "  other.json", false},
		{"nothex  animap.json", false},
		{"", false},
	} {
		got, err := parseChecksum([]byte(test.line))
		if (err == nil) != test.ok || (test.ok && got != sum) {
			t.Errorf("%q: %q, %v", test.line, got, err)
		}
	}
}

// When a new release cannot be saved, the saved state keeps describing the
// older copy, so that a restart can use it and the next check saves again.
func TestSyncKeepsTheOlderCopyWhenANewReleaseCannotBeSaved(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can write to a read-only directory")
	}
	data := fixtureBytes(t)
	releases := newReleaseServer(t, "v1", data)
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	if err := os.Mkdir(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	newSyncer := func(baseURL string) *Syncer {
		s := testSyncer(baseURL, dir)
		s.dataPath = filepath.Join(dataDir, "animap.json")
		return s
	}
	s := newSyncer(releases.server.URL)
	ctx := context.Background()
	if err := s.Check(ctx); err != nil {
		t.Fatal(err)
	}

	releases.publish("v2", append(data, '\n'))
	if err := os.Chmod(dataDir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dataDir, 0o700) })
	for range 2 {
		if err := s.Check(ctx); err == nil || s.Status().LastError == "" || s.Status().Tag != "v2" {
			t.Fatalf("err = %v, status = %+v", err, s.Status())
		}
	}
	restarted := newSyncer("http://127.0.0.1:1")
	if err := restarted.load(); err != nil || restarted.Status().Tag != "v1" || restarted.Index() == nil {
		t.Fatalf("restart: err = %v, status = %+v", err, restarted.Status())
	}

	if err := os.Chmod(dataDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := s.Check(ctx); err != nil {
		t.Fatal(err)
	}
	restarted = newSyncer("http://127.0.0.1:1")
	if err := restarted.load(); err != nil || restarted.Status().Tag != "v2" {
		t.Fatalf("restart after saving: err = %v, status = %+v", err, restarted.Status())
	}
}

func TestSyncBeforeTheVFSRootExists(t *testing.T) {
	releases := newReleaseServer(t, "v1", fixtureBytes(t))
	dir := filepath.Join(t.TempDir(), "vfs")
	s := testSyncer(releases.server.URL, dir)
	for range 2 {
		if err := s.Check(context.Background()); err != nil || s.Status().LastError != "" || s.Index() == nil {
			t.Fatalf("err = %v, status = %+v", err, s.Status())
		}
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := s.Check(context.Background()); err != nil {
		t.Fatal(err)
	}
	restarted := testSyncer("http://127.0.0.1:1", dir)
	if err := restarted.load(); err != nil || restarted.Status().Tag != "v1" {
		t.Fatalf("restart: err = %v, status = %+v", err, restarted.Status())
	}
}
