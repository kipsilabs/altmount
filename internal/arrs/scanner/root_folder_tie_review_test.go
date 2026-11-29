package scanner

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/kipsilabs/altmount/internal/arrs/model"
	"github.com/kipsilabs/altmount/internal/config"
)

// switchableArr serves one root folder and a library that the test can swap
// while the instance stays up. It records every command it receives.
type switchableArr struct {
	mu       sync.Mutex
	lib      fakeLibrary
	commands chan string
	URL      string
}

func newSwitchableArr(t *testing.T, root string, lib fakeLibrary) *switchableArr {
	t.Helper()
	a := &switchableArr{lib: lib, commands: make(chan string, 16)}
	writeJSON := func(w http.ResponseWriter, body string) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
	orEmpty := func(s string) string {
		if s == "" {
			return "[]"
		}
		return s
	}
	current := func() fakeLibrary {
		a.mu.Lock()
		defer a.mu.Unlock()
		return a.lib
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/api/v3/system/status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, `{"version":"4.0.0"}`)
	})
	mux.HandleFunc("/api/v3/rootFolder", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, `[{"id":1,"path":"`+root+`","accessible":true}]`)
	})
	mux.HandleFunc("/api/v3/movie", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, orEmpty(current().movies))
	})
	mux.HandleFunc("/api/v3/series", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, orEmpty(current().series))
	})
	mux.HandleFunc("/api/v3/episodeFile", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, orEmpty(current().episodeFiles[r.URL.Query().Get("seriesId")]))
	})
	mux.HandleFunc("/api/v3/command", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			select {
			case a.commands <- r.URL.Path:
			default:
			}
		}
		writeJSON(w, `{"id":1,"name":"RefreshMonitoredDownloads","status":"queued"}`)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, "[]")
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	a.URL = srv.URL
	return a
}

func (a *switchableArr) set(lib fakeLibrary) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.lib = lib
}

// waitForCommand reports whether the arr received a command within d.
func (a *switchableArr) waitForCommand(d time.Duration) bool {
	select {
	case <-a.commands:
		return true
	case <-time.After(d):
		return false
	}
}

func names(instances []*model.ConfigInstance) []string {
	var out []string
	for _, inst := range instances {
		out = append(out, inst.Name)
	}
	return out
}

// A new import in a root folder shared by two Radarr instances is in neither
// library yet. The repair lookup stays strict and refuses, but the import's
// category picks the instance to notify.
func TestImportTargets_UnindexedImportInSharedRootUsesTheCategory(t *testing.T) {
	enabled := true
	cfg := &config.Config{Arrs: config.ArrsConfig{RadarrInstances: []config.ArrsInstanceConfig{
		{Name: "radarr-a", Enabled: &enabled, APIKey: "k", Category: "movies-a", URL: fakeArrWith(t, tieMovieRoot, fakeLibrary{})},
		{Name: "radarr-b", Enabled: &enabled, APIKey: "k", Category: "movies-b", URL: fakeArrWith(t, tieMovieRoot, fakeLibrary{})},
	}}}
	m := tieManager(cfg)

	if _, _, err := m.findInstanceForFilePath(context.Background(), tieMovieFile, ""); !errors.Is(err, errAmbiguousInstance) {
		t.Fatalf("strict lookup: err = %v, want errAmbiguousInstance", err)
	}
	candidates := m.sharedRootCandidates(context.Background(), tieMovieFile)
	if len(candidates) != 2 {
		t.Fatalf("candidates: got %v, want both instances", names(candidates))
	}
	if got := names(filterByCategory(candidates, "movies-b")); len(got) != 1 || got[0] != "radarr-b" {
		t.Fatalf("category movies-b: got %v, want [radarr-b]", got)
	}
	if got := filterByCategory(candidates, ""); len(got) != 0 {
		t.Fatalf("no category: got %v, want none", names(got))
	}
}

// With one instance per root folder nothing is shared and the category is
// not consulted.
func TestSharedRootCandidates_SingleOwnerIsNotShared(t *testing.T) {
	enabled := true
	cfg := &config.Config{Arrs: config.ArrsConfig{RadarrInstances: []config.ArrsInstanceConfig{
		{Name: "radarr-a", Enabled: &enabled, APIKey: "k", Category: "movies-a", URL: fakeArrWith(t, tieMovieRoot, fakeLibrary{})},
		{Name: "radarr-b", Enabled: &enabled, APIKey: "k", Category: "movies-b", URL: fakeArrWith(t, "/media/other", fakeLibrary{})},
	}}}
	if got := tieManager(cfg).sharedRootCandidates(context.Background(), tieMovieFile); got != nil {
		t.Fatalf("got %v, want nil", names(got))
	}
}

// End to end: the scan for an unindexed forced-target import reaches the
// instance named by the category, while the strict lookup sends nothing.
func TestTriggerScanForImport_UnindexedImportInSharedRootIsScanned(t *testing.T) {
	enabled := true
	a := newSwitchableArr(t, tieMovieRoot, fakeLibrary{})
	b := newSwitchableArr(t, tieMovieRoot, fakeLibrary{})
	cfg := &config.Config{Arrs: config.ArrsConfig{RadarrInstances: []config.ArrsInstanceConfig{
		{Name: "radarr-a", Enabled: &enabled, APIKey: "k", Category: "movies-a", URL: a.URL},
		{Name: "radarr-b", Enabled: &enabled, APIKey: "k", Category: "movies-b", URL: b.URL},
	}}}
	m := tieManager(cfg)

	if err := m.TriggerScanForFile(context.Background(), tieMovieFile); !errors.Is(err, errAmbiguousInstance) {
		t.Fatalf("TriggerScanForFile: err = %v, want errAmbiguousInstance", err)
	}
	if err := m.TriggerScanForImport(context.Background(), tieMovieFile, "movies-b"); err != nil {
		t.Fatalf("TriggerScanForImport: %v", err)
	}
	if !b.waitForCommand(5 * time.Second) {
		t.Fatal("radarr-b received no scan")
	}
}

// A file moved from one Radarr to another while both libraries are cached.
// The tie must follow the library as it is now, not the cached copy.
func TestFindInstanceForFilePath_TieUsesFreshRadarrLibrary(t *testing.T) {
	enabled := true
	a := newSwitchableArr(t, tieMovieRoot, fakeLibrary{movies: tieMovieWithFile})
	b := newSwitchableArr(t, tieMovieRoot, fakeLibrary{movies: tieMovieNoFile})
	cfg := &config.Config{Arrs: config.ArrsConfig{RadarrInstances: []config.ArrsInstanceConfig{
		{Name: "radarr-a", Enabled: &enabled, APIKey: "k", URL: a.URL},
		{Name: "radarr-b", Enabled: &enabled, APIKey: "k", URL: b.URL},
	}}}
	m := tieManager(cfg)

	if _, name, err := m.findInstanceForFilePath(context.Background(), tieMovieFile, ""); err != nil || name != "radarr-a" {
		t.Fatalf("before the move: got %q, err = %v, want radarr-a", name, err)
	}
	// Fill the cache the way other lookups do, then move the file.
	for _, arr := range []struct {
		name string
		url  string
	}{{"radarr-a", a.URL}, {"radarr-b", b.URL}} {
		client, err := m.clients.GetOrCreateRadarrClient(arr.name, arr.url, "k")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := m.data.GetMovies(context.Background(), client, arr.name); err != nil {
			t.Fatal(err)
		}
	}
	a.set(fakeLibrary{movies: tieMovieNoFile})
	b.set(fakeLibrary{movies: tieMovieWithFile})

	if _, name, err := m.findInstanceForFilePath(context.Background(), tieMovieFile, ""); err != nil || name != "radarr-b" {
		t.Fatalf("after the move: got %q, err = %v, want radarr-b", name, err)
	}
}

// The same for Sonarr, where the episode files have their own cache per
// series.
func TestFindInstanceForFilePath_TieUsesFreshSonarrLibrary(t *testing.T) {
	enabled := true
	a := newSwitchableArr(t, tieTVRoot, fakeLibrary{series: tieShowSeries, episodeFiles: tieShowEpisode})
	b := newSwitchableArr(t, tieTVRoot, fakeLibrary{series: tieShowSeries})
	cfg := &config.Config{Arrs: config.ArrsConfig{SonarrInstances: []config.ArrsInstanceConfig{
		{Name: "sonarr-a", Enabled: &enabled, APIKey: "k", URL: a.URL},
		{Name: "sonarr-b", Enabled: &enabled, APIKey: "k", URL: b.URL},
	}}}
	m := tieManager(cfg)

	// The first lookup reads both libraries and leaves them in the cache.
	if _, name, err := m.findInstanceForFilePath(context.Background(), tieTVFile, ""); err != nil || name != "sonarr-a" {
		t.Fatalf("before the move: got %q, err = %v, want sonarr-a", name, err)
	}
	a.set(fakeLibrary{series: tieShowSeries})
	b.set(fakeLibrary{series: tieShowSeries, episodeFiles: tieShowEpisode})

	if _, name, err := m.findInstanceForFilePath(context.Background(), tieTVFile, ""); err != nil || name != "sonarr-b" {
		t.Fatalf("after the move: got %q, err = %v, want sonarr-b", name, err)
	}
}

// In the relative-path fallback a series folder must match a whole path
// component: "Show" does not claim "Show Two/Season 01/...".
func TestFindInstanceForFilePath_RelativePathMatchesWholeFolderNames(t *testing.T) {
	enabled := true
	file := "/elsewhere/Show Two/Season 01/Show.Two.S01E01.mkv"
	show := `[{"id":5,"title":"Show","path":"` + tieTVRoot + `/Show"}]`
	showTwo := `[{"id":6,"title":"Show Two","path":"` + tieTVRoot + `/Show Two"}]`
	cfg := &config.Config{Arrs: config.ArrsConfig{SonarrInstances: []config.ArrsInstanceConfig{
		{Name: "sonarr-a", Enabled: &enabled, APIKey: "k", URL: fakeArrWith(t, tieTVRoot, fakeLibrary{series: show})},
		{Name: "sonarr-b", Enabled: &enabled, APIKey: "k", URL: fakeArrWith(t, tieTVRoot, fakeLibrary{series: showTwo})},
	}}}

	_, name, err := tieManager(cfg).findInstanceForFilePath(context.Background(), file, "Show Two/Season 01/Show.Two.S01E01.mkv")
	if err != nil || name != "sonarr-b" {
		t.Fatalf("got %q, err = %v, want sonarr-b", name, err)
	}
}

// The Radarr relative-path check matches on a path-component boundary too:
// "Film.mkv" is not a suffix of "OtherFilm.mkv".
func TestHasPathSuffix(t *testing.T) {
	cases := []struct {
		p, suffix string
		want      bool
	}{
		{"/movies/Film (2001)/Film.mkv", "Film (2001)/Film.mkv", true},
		{"/movies/Film (2001)/Film.mkv", "Film.mkv", true},
		{"/movies/Other (2001)/OtherFilm.mkv", "Film.mkv", false},
		{"Film.mkv", "Film.mkv", true},
		{"/movies/Film.mkv", "", false},
	}
	for _, c := range cases {
		if got := hasPathSuffix(c.p, c.suffix); got != c.want {
			t.Errorf("hasPathSuffix(%q, %q) = %v, want %v", c.p, c.suffix, got, c.want)
		}
	}
}

// A new import replaces a file that the other instance still lists at the same
// path, as after a transfer. The category of the import decides, so the new
// owner is scanned rather than the former one.
func TestTriggerScanForImport_CategoryWinsOverAFormerHolder(t *testing.T) {
	enabled := true
	a := newSwitchableArr(t, tieMovieRoot, fakeLibrary{movies: tieMovieWithFile})
	b := newSwitchableArr(t, tieMovieRoot, fakeLibrary{})
	cfg := &config.Config{Arrs: config.ArrsConfig{RadarrInstances: []config.ArrsInstanceConfig{
		{Name: "radarr-a", Enabled: &enabled, APIKey: "k", Category: "movies-a", URL: a.URL},
		{Name: "radarr-b", Enabled: &enabled, APIKey: "k", Category: "movies-b", URL: b.URL},
	}}}
	if err := tieManager(cfg).TriggerScanForImport(context.Background(), tieMovieFile, "movies-b"); err != nil {
		t.Fatalf("TriggerScanForImport: %v", err)
	}
	if !b.waitForCommand(5 * time.Second) {
		t.Fatal("radarr-b received no scan")
	}
}

// Without a category that names one of them, an unindexed import in a shared
// root is scanned on every candidate.
func TestTriggerScanForImport_NoCategoryScansEveryCandidate(t *testing.T) {
	enabled := true
	a := newSwitchableArr(t, tieMovieRoot, fakeLibrary{})
	b := newSwitchableArr(t, tieMovieRoot, fakeLibrary{})
	cfg := &config.Config{Arrs: config.ArrsConfig{RadarrInstances: []config.ArrsInstanceConfig{
		{Name: "radarr-a", Enabled: &enabled, APIKey: "k", URL: a.URL},
		{Name: "radarr-b", Enabled: &enabled, APIKey: "k", URL: b.URL},
	}}}
	if err := tieManager(cfg).TriggerScanForImport(context.Background(), tieMovieFile, ""); err != nil {
		t.Fatalf("TriggerScanForImport: %v", err)
	}
	if !a.waitForCommand(5*time.Second) || !b.waitForCommand(5*time.Second) {
		t.Fatal("not every candidate received a scan")
	}
}
