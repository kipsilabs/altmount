package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kipsilabs/altmount/internal/arrs"
	"github.com/kipsilabs/altmount/internal/config"
	"github.com/kipsilabs/altmount/internal/database"
	"github.com/stretchr/testify/require"
)

func TestStremioSearchValidatesCachedAndFreshReleases(t *testing.T) {
	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/lookup/shows" {
			_, _ = w.Write([]byte(`{"id":1,"name":"Black Clover","externals":{"thetvdb":331753}}`))
		} else {
			_, _ = w.Write([]byte(`[]`))
		}
	}))
	t.Cleanup(metadata.Close)
	t.Cleanup(overrideTVmazeBaseURL(metadata.URL))
	resetSeriesMetadataCaches()
	t.Cleanup(resetSeriesMetadataCaches)

	db, err := database.NewDB(database.Config{DatabasePath: filepath.Join(t.TempDir(), "test.db")})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	titles := []string{
		"Black.Clover.S02E01.720p",
		"Other.Show.S02E01.1080p",
		"Black.Clover.S02E02.1080p",
		"Black.Clover.S03E01.1080p",
		"Black.Clover.S02E01.1080p",
	}
	for _, title := range titles[1:] {
		_, err := db.Connection().ExecContext(ctx, `INSERT INTO import_queue (nzb_path, download_id, status, storage_path, completed_at) VALUES (?, 'stremio:test', 'completed', ?, ?)`, title+".nzb", "complete/"+title+".mkv", time.Now())
		require.NoError(t, err)
	}
	indexer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		results := make([]map[string]string, 0, len(titles))
		for _, title := range titles {
			results = append(results, map[string]string{"title": title, "downloadUrl": "https://indexer.example/" + title, "protocol": "usenet"})
		}
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(results))
	}))
	t.Cleanup(indexer.Close)
	cfg := &config.Config{}
	cfg.Stremio.Prowlarr.Enabled = boolPtr(true)
	cfg.Stremio.Prowlarr.Host = indexer.URL
	cfg.Stremio.Prowlarr.APIKey = "test-key"
	cfg.Stremio.NzbTTLHours = 24
	server := &Server{queueRepo: database.NewRepository(db.Connection(), database.DialectSQLite), stremioFailures: newStremioFailureCache()}
	results, cached, err := server.searchStremioReleases(ctx, cfg, "series", "tvsearch", "tt7441658", 2, 1)
	require.NoError(t, err)
	require.Len(t, results, 2, "cached imports must pass the same content gate as fresh releases")
	require.Equal(t, "Black.Clover.S02E01.1080p", results[0].Title)
	require.Equal(t, "Black.Clover.S02E01.720p", results[1].Title)
	entries := buildStremioStreamEntries(results, cached, 24, time.Now(), "https://alt.example", "key", "series", 2, 1, "tt7441658", resolveStreamDisplay(cfg.Stremio), server.storeStremioReleaseRef)
	require.Len(t, entries, 2)
	require.True(t, entries[0].Cached)
	require.False(t, entries[1].Cached)
}

// A movie the indexer matched by IMDb ID must survive the content gate even
// when its release name uses an alternative title to Cinemeta's (e.g. a
// localized or renamed title). The search layer already trusts identifier
// matches; the addon gate must not undo that.
func TestStremioSearchKeepsMovieReleasesMatchedByIMDbID(t *testing.T) {
	testStremioMovieMatching(t, false)
}

func TestStremioSearchKeepsKeywordMovieAliases(t *testing.T) {
	testStremioMovieMatching(t, true)
}

func testStremioMovieMatching(t *testing.T, keywordOnly bool) {
	t.Helper()
	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"meta":{"name":"The Original Title","year":"2026"}}`))
	}))
	t.Cleanup(metadata.Close)
	metadataURL, err := url.Parse(metadata.URL)
	require.NoError(t, err)
	previousClient := tvMetadataLookupClient
	tvMetadataLookupClient = &http.Client{Transport: cachedSearchMetadataTransport{target: metadataURL}}
	t.Cleanup(func() { tvMetadataLookupClient = previousClient })

	db, err := database.NewDB(database.Config{DatabasePath: filepath.Join(t.TempDir(), "test.db")})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	titles := []string{
		"Alternative.Title.2026.2160p.WEB-DL.H.265-GRP",
		"Alternative.Title.2026.Sample.1080p.WEB-DL-GRP",
	}
	if keywordOnly {
		titles = append(titles, "Alternative.Title.2019.2160p.WEB-DL-GRP", "Unrelated.Title.2026.2160p.WEB-DL-GRP")
	}
	indexer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if keywordOnly && strings.Contains(r.URL.Query().Get("query"), "{ImdbId:") {
			_, _ = w.Write([]byte("[]"))
			return
		}
		results := make([]map[string]string, 0, len(titles))
		for _, title := range titles {
			results = append(results, map[string]string{"title": title, "downloadUrl": "https://indexer.example/" + title, "protocol": "usenet"})
		}
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(results))
	}))
	t.Cleanup(indexer.Close)
	cfg := &config.Config{}
	cfg.Stremio.Prowlarr.Enabled = boolPtr(true)
	cfg.Stremio.Prowlarr.Host = indexer.URL
	cfg.Stremio.Prowlarr.APIKey = "test-key"
	cfg.Stremio.NzbTTLHours = 24
	if keywordOnly {
		cfg.Stremio.MovieTitleAliases = map[string][]string{"tt1234567": {"Alternative Title"}}
	}
	server := &Server{queueRepo: database.NewRepository(db.Connection(), database.DialectSQLite), stremioFailures: newStremioFailureCache()}

	results, _, err := server.searchStremioReleases(context.Background(), cfg, "movie", "movie", "tt1234567", 0, 0)
	require.NoError(t, err)
	require.Len(t, results, 1, "only the right movie is kept")
	require.Equal(t, titles[0], results[0].Title)
}

func TestMovieTitleAliasesRequireExactRadarrIMDbID(t *testing.T) {
	radarr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/api/v3/movie/lookup/imdb" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write([]byte(`{"imdbId":"tt1234567","title":"Original","alternateTitles":[{"title":"Local Title"}]}`))
	}))
	t.Cleanup(radarr.Close)

	cfg := &config.Config{}
	cfg.Arrs.RadarrInstances = []config.ArrsInstanceConfig{{Name: "Movies", URL: radarr.URL, APIKey: "test-key", Enabled: boolPtr(true)}}
	getConfig := func() *config.Config { return cfg }
	server := &Server{arrsService: arrs.NewService(getConfig, nil, nil, nil)}
	require.Equal(t, []string{"Original", "Local Title"}, server.movieTitleAliases(context.Background(), cfg, "tt1234567"))
	require.Empty(t, server.movieTitleAliases(context.Background(), cfg, "tt7654321"))
}
