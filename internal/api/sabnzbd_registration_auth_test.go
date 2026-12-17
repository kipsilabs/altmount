package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/kipsilabs/altmount/internal/arrs"
	"github.com/kipsilabs/altmount/internal/config"
	"github.com/kipsilabs/altmount/internal/database"
	"github.com/stretchr/testify/require"
)

func TestSABnzbdRegistrationRequiresAdminAPIKey(t *testing.T) {
	cfg := config.DefaultConfig()
	enabled := true
	cfg.SABnzbd.Enabled = &enabled
	cfg.API.KeyOverride = "0123456789abcdef0123456789abcdef"
	const registeredURL = "http://sonarr.invalid"
	const arrKey = "test-arr-key"
	cfg.Arrs.SonarrInstances = []config.ArrsInstanceConfig{{Name: "tv", URL: registeredURL, APIKey: arrKey, Enabled: &enabled}}
	manager := &mockConfigManager{cfg: cfg}
	db, err := database.NewDB(database.Config{Type: "sqlite", DatabasePath: filepath.Join(t.TempDir(), "auth.db")})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	users := database.NewUserRepository(db.Connection(), db.Dialect())
	adminKey, userKey := "test-admin-key", "test-user-key"
	require.NoError(t, users.CreateUser(context.Background(), &database.User{UserID: "admin", Provider: "local", APIKey: &adminKey, IsAdmin: true}))
	require.NoError(t, users.CreateUser(context.Background(), &database.User{UserID: "user", Provider: "local", APIKey: &userKey}))
	server := &Server{configManager: manager, arrsService: arrs.NewService(manager.GetConfig, manager, users, nil), userRepo: users}
	app := fiber.New()
	app.All("/sabnzbd/api", server.handleSABnzbd)

	// This endpoint rejects every request. Its counter checks whether AltMount
	// attempted to contact an unregistered instance at all.
	var requests atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(endpoint.Close)

	for _, tc := range []struct {
		name, apiKey, arrURL, arrPassword string
		allowed, wantProbe                bool
	}{
		{"missing key", "", endpoint.URL, arrKey, false, false},
		{"invalid key", "invalid", endpoint.URL, arrKey, false, false},
		{"configured integration", "", registeredURL + "/", arrKey, true, false},
		{"wrong integration key", "", registeredURL, "wrong", false, false},
		{"global override", cfg.API.KeyOverride, endpoint.URL, arrKey, true, false},
		{"non-admin key", userKey, endpoint.URL, arrKey, true, false},
		{"admin key", adminKey, endpoint.URL, arrKey, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := requests.Load()
			query := url.Values{"mode": {"get_cats"}, "apikey": {tc.apiKey}, "ma_username": {tc.arrURL}, "ma_password": {tc.arrPassword}}
			resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/sabnzbd/api?"+query.Encode(), nil))
			require.NoError(t, err)
			defer resp.Body.Close()
			var body SABnzbdCategoriesResponse
			require.NoError(t, json.NewDecoder(resp.Body).Decode(&body))
			require.Equal(t, tc.allowed, len(body.Categories) > 0)
			require.Equal(t, tc.wantProbe, requests.Load() > before, "unexpected registration probe behavior")
			require.Len(t, server.arrsService.GetAllInstances(), 1)
		})
	}
}
