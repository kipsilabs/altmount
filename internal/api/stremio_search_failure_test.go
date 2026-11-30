package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/recover"
	"github.com/kipsilabs/altmount/internal/auth"
	"github.com/kipsilabs/altmount/internal/config"
	"github.com/kipsilabs/altmount/internal/database"
	"github.com/kipsilabs/altmount/internal/stremio"
	"github.com/stretchr/testify/require"
)

// newStremioAddonTestApp wires the real handler against a fake Prowlarr and an
// empty library, so the test sees exactly what Stremio would receive.
func newStremioAddonTestApp(t *testing.T, indexerURL string, listings *stremio.ListingCache) (*fiber.App, string) {
	t.Helper()
	return newStremioAddonTestAppWithConfig(t, func(cfg *config.Config) {
		cfg.Stremio.Prowlarr.Enabled = boolPtr(true)
		cfg.Stremio.Prowlarr.Host = indexerURL
		cfg.Stremio.Prowlarr.APIKey = "indexer-key"
	}, listings)
}

// newStremioAddonTestAppWithConfig is newStremioAddonTestApp with the provider
// configuration supplied by the caller.
func newStremioAddonTestAppWithConfig(t *testing.T, configure func(*config.Config), listings *stremio.ListingCache) (*fiber.App, string) {
	t.Helper()

	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/lookup/shows" {
			_, _ = w.Write([]byte(`{"id":1,"name":"Black Clover","type":"Animation","externals":{"thetvdb":331753}}`))
			return
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	t.Cleanup(metadata.Close)
	t.Cleanup(overrideTVmazeBaseURL(metadata.URL))
	resetSeriesMetadataCaches()
	t.Cleanup(resetSeriesMetadataCaches)

	db, err := database.NewDB(database.Config{DatabasePath: filepath.Join(t.TempDir(), "test.db")})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })

	users := database.NewUserRepository(db.Connection(), database.DialectSQLite)
	apiKey := "test-api-key"
	require.NoError(t, users.CreateUser(context.Background(), &database.User{UserID: "admin", Provider: "local", APIKey: &apiKey}))

	cfg := &config.Config{}
	cfg.Stremio.Enabled = boolPtr(true)
	configure(cfg)
	cfg.Stremio.SearchCacheTTLSeconds = 120

	server := &Server{
		configManager:   &mockConfigManager{cfg: cfg},
		userRepo:        users,
		healthRepo:      database.NewHealthRepository(db.Connection(), database.DialectSQLite),
		stremioFailures: newStremioFailureCache(),
		stremioListings: listings,
	}
	app := fiber.New()
	app.Use(recover.New())
	app.Get("/stremio/:key/stream/:type/:id.json", server.handleStremioAddonStream)
	return app, auth.HashAPIKey(apiKey)
}

func TestStremioAddonStreamReportsIndexerFailure(t *testing.T) {
	indexer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "indexer down", http.StatusInternalServerError)
	}))
	t.Cleanup(indexer.Close)

	app, key := newStremioAddonTestApp(t, indexer.URL, stremio.NewListingCache())

	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/stremio/"+key+"/stream/series/tt7441658:2:1.json", nil), -1)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.NotEmpty(t, resp.Header.Get("Retry-After"))

	var body map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Equal(t, "indexer search failed", body["error"])
	streams, ok := body["streams"].([]any)
	require.True(t, ok, "the failure body must carry the streams array a Stremio client expects")
	require.Empty(t, streams)
}

func TestStremioAddonStreamServesCachedListing(t *testing.T) {
	var hits atomic.Int64
	indexer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"title":"Black.Clover.S02E01.1080p","downloadUrl":"https://indexer.example/release.nzb","protocol":"usenet"}]`))
	}))
	t.Cleanup(indexer.Close)

	app, key := newStremioAddonTestApp(t, indexer.URL, stremio.NewListingCache())
	path := "/stremio/" + key + "/stream/series/tt7441658:2:1.json"

	firstResp, err := app.Test(httptest.NewRequest(http.MethodGet, path, nil), -1)
	require.NoError(t, err)
	defer firstResp.Body.Close()
	require.Equal(t, http.StatusOK, firstResp.StatusCode)
	var firstBody struct {
		Streams []any `json:"streams"`
	}
	require.NoError(t, json.NewDecoder(firstResp.Body).Decode(&firstBody))
	require.Len(t, firstBody.Streams, 1)
	afterFirst := hits.Load()
	require.Positive(t, afterFirst)

	secondResp, err := app.Test(httptest.NewRequest(http.MethodGet, path, nil), -1)
	require.NoError(t, err)
	defer secondResp.Body.Close()
	require.Equal(t, http.StatusOK, secondResp.StatusCode)
	var secondBody struct {
		Streams []any `json:"streams"`
	}
	require.NoError(t, json.NewDecoder(secondResp.Body).Decode(&secondBody))
	require.Len(t, secondBody.Streams, 1)
	require.Equal(t, afterFirst, hits.Load(), "the second request must be served from the listing cache")
}

// emptyNewsnabIndexer starts a healthy indexer that answers every query with
// an empty feed.
func emptyNewsnabIndexer(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		_, _ = w.Write([]byte(`<?xml version="1.0"?><rss version="2.0"><channel><title>empty</title></channel></rss>`))
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// failingNewsnabIndexer starts an indexer whose caps and searches all fail.
func failingNewsnabIndexer(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "indexer down", http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func newsnabIndexers(urls ...string) []config.NewsnabIndexerConfig {
	indexers := make([]config.NewsnabIndexerConfig, 0, len(urls))
	for i, url := range urls {
		indexers = append(indexers, config.NewsnabIndexerConfig{
			ID:      "indexer-" + strconv.Itoa(i),
			Name:    "indexer-" + strconv.Itoa(i),
			URL:     url,
			APIKey:  "indexer-key",
			Enabled: true,
		})
	}
	return indexers
}

func TestStremioAddonStreamReturnsEmptyWhenOneProviderFails(t *testing.T) {
	app, key := newStremioAddonTestAppWithConfig(t, func(cfg *config.Config) {
		cfg.Stremio.Indexers.Provider = "newsnab"
		cfg.Stremio.Indexers.Newsnab = newsnabIndexers(
			failingNewsnabIndexer(t),
			emptyNewsnabIndexer(t),
			emptyNewsnabIndexer(t),
		)
	}, stremio.NewListingCache())

	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/stremio/"+key+"/stream/series/tt7441658:2:1.json", nil), -1)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusOK, resp.StatusCode,
		"one failed indexer out of three must not turn an empty listing into a 503")

	var body struct {
		Streams []any `json:"streams"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
	require.Empty(t, body.Streams)
}

func TestStremioAddonStreamReportsFailureWhenEveryProviderFails(t *testing.T) {
	app, key := newStremioAddonTestAppWithConfig(t, func(cfg *config.Config) {
		cfg.Stremio.Indexers.Provider = "newsnab"
		cfg.Stremio.Indexers.Newsnab = newsnabIndexers(
			failingNewsnabIndexer(t),
			failingNewsnabIndexer(t),
		)
	}, stremio.NewListingCache())

	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/stremio/"+key+"/stream/series/tt7441658:2:1.json", nil), -1)
	require.NoError(t, err)
	defer resp.Body.Close()

	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.NotEmpty(t, resp.Header.Get("Retry-After"))
}
