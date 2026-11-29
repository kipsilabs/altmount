package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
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
	cfg.Stremio.Prowlarr.Enabled = boolPtr(true)
	cfg.Stremio.Prowlarr.Host = indexerURL
	cfg.Stremio.Prowlarr.APIKey = "indexer-key"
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
	require.NotContains(t, body, "streams", "a failed search must not masquerade as an empty stream list")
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
