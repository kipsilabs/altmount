package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/kipsilabs/altmount/internal/arrs"
	"github.com/kipsilabs/altmount/internal/arrs/model"
	"github.com/kipsilabs/altmount/internal/config"
	"github.com/kipsilabs/altmount/internal/database"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockConfigManager struct {
	cfg *config.Config
}

func (m *mockConfigManager) GetConfig() *config.Config {
	return m.cfg
}

func (m *mockConfigManager) GetConfigGetter() config.ConfigGetter {
	return m.GetConfig
}

func (m *mockConfigManager) UpdateConfig(cfg *config.Config) error {
	m.cfg = cfg
	return nil
}

func (m *mockConfigManager) ReloadConfig() error {
	return nil
}

func (m *mockConfigManager) ValidateConfig(cfg *config.Config) error {
	return nil
}

func (m *mockConfigManager) ValidateConfigUpdate(cfg *config.Config) error {
	return nil
}

func (m *mockConfigManager) OnConfigChange(callback config.ChangeCallback) {
}

func (m *mockConfigManager) SaveConfig() error {
	return nil
}

func (m *mockConfigManager) NeedsLibrarySync() bool {
	return false
}

func (m *mockConfigManager) GetPreviousMountPath() string {
	return ""
}

func (m *mockConfigManager) ClearLibrarySyncFlag() {
}

func TestHandleArrsWebhook_EpisodeFileDelete(t *testing.T) {
	app := fiber.New()

	keyOverride := "12345678901234567890123456789012" // 32 chars
	cfg := &config.Config{
		API: config.APIConfig{
			KeyOverride: keyOverride,
		},
	}

	server := &Server{
		configManager: &mockConfigManager{cfg: cfg},
		arrsService:   &arrs.Service{}, // non-nil
	}

	app.Post("/api/arrs/webhook", server.handleArrsWebhook)

	payload := map[string]any{
		"eventType": "EpisodeFileDelete",
		"episodeFile": map[string]string{
			"path": "/some/path/episode.mkv",
		},
	}
	body, _ := json.Marshal(payload)

	req := httptest.NewRequest("POST", "/api/arrs/webhook?apikey="+keyOverride, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := app.Test(req)
	assert.NoError(t, err)
	assert.Equal(t, 200, resp.StatusCode)

	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("Failed to decode response: %v", err)
	}

	assert.Equal(t, true, result["success"])
	assert.Equal(t, "Ignored", result["message"])
}
func TestHandleArrsWebhook_MovieFileDelete(t *testing.T) {
	app := fiber.New()

	keyOverride := "12345678901234567890123456789012" // 32 chars
	cfg := &config.Config{
		API: config.APIConfig{
			KeyOverride: keyOverride,
		},
	}

	server := &Server{
		configManager: &mockConfigManager{cfg: cfg},
		arrsService:   &arrs.Service{}, // non-nil
	}

	app.Post("/api/arrs/webhook", server.handleArrsWebhook)

	payload := map[string]any{
		"eventType": "MovieFileDelete",
		"movie": map[string]string{
			"folderPath": "/some/path/movie",
		},
	}
	body, _ := json.Marshal(payload)

	req := httptest.NewRequest("POST", "/api/arrs/webhook?apikey="+keyOverride, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := app.Test(req)
	assert.NoError(t, err)
	assert.Equal(t, 200, resp.StatusCode)

	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatalf("Failed to decode response: %v", err)
	}

	assert.Equal(t, true, result["success"])
	assert.Equal(t, "Ignored", result["message"])
}

func TestArrsWebhookRequest_Unmarshal(t *testing.T) {
	t.Run("deletedFiles is false", func(t *testing.T) {
		jsonData := `{
			"eventType": "Grab",
			"deletedFiles": false
		}`

		var req ArrsWebhookRequest
		err := json.Unmarshal([]byte(jsonData), &req)
		assert.NoError(t, err)
		assert.Nil(t, req.DeletedFiles)
	})

	t.Run("deletedFiles is true", func(t *testing.T) {
		jsonData := `{
			"eventType": "Grab",
			"deletedFiles": true
		}`

		var req ArrsWebhookRequest
		err := json.Unmarshal([]byte(jsonData), &req)
		assert.NoError(t, err)
		assert.Nil(t, req.DeletedFiles)
	})

	t.Run("deletedFiles is array", func(t *testing.T) {
		jsonData := `{
			"eventType": "Upgrade",
			"deletedFiles": [
				{"path": "/path/to/file1.mkv"},
				{"path": "/path/to/file2.mkv"}
			]
		}`

		var req ArrsWebhookRequest
		err := json.Unmarshal([]byte(jsonData), &req)
		assert.NoError(t, err)
		assert.Len(t, req.DeletedFiles, 2)
		assert.Equal(t, "/path/to/file1.mkv", req.DeletedFiles[0].Path)
	})

	t.Run("movieFile path is present", func(t *testing.T) {
		jsonData := `{
			"eventType": "Download",
			"movieFile": {
				"path": "/path/to/movie/file.mkv"
			}
		}`

		var req ArrsWebhookRequest
		err := json.Unmarshal([]byte(jsonData), &req)
		assert.NoError(t, err)
		assert.Equal(t, "/path/to/movie/file.mkv", req.MovieFile.Path)
	})

	t.Run("movie delete has folderPath", func(t *testing.T) {
		jsonData := `{
			"eventType": "MovieDelete",
			"movie": {
				"folderPath": "/path/to/movie/folder"
			}
		}`

		var req ArrsWebhookRequest
		err := json.Unmarshal([]byte(jsonData), &req)
		assert.NoError(t, err)
		assert.Equal(t, "/path/to/movie/folder", req.Movie.FolderPath)
	})
}

func TestHandleArrsWebhook_WithInstanceName(t *testing.T) {
	app := fiber.New()

	keyOverride := "12345678901234567890123456789012"
	cfg := &config.Config{
		API: config.APIConfig{
			KeyOverride: keyOverride,
		},
	}

	server := &Server{
		configManager: &mockConfigManager{cfg: cfg},
		arrsService:   &arrs.Service{}, // non-nil, empty s.data which validates the safe-check path
	}

	app.Post("/api/arrs/webhook", server.handleArrsWebhook)

	payload := map[string]any{
		"eventType":    "Test",
		"instanceName": "Radarr-Test-Instance",
	}
	body, _ := json.Marshal(payload)

	req := httptest.NewRequest("POST", "/api/arrs/webhook?apikey="+keyOverride, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := app.Test(req)
	assert.NoError(t, err)
	assert.Equal(t, 200, resp.StatusCode)

	var result map[string]any
	err = json.NewDecoder(resp.Body).Decode(&result)
	assert.NoError(t, err)
	assert.Equal(t, true, result["success"])
}

func TestLidarrImportKeepsEachTrackMetadata(t *testing.T) {
	ctx := context.Background()
	db, err := database.NewDB(database.Config{DatabasePath: filepath.Join(t.TempDir(), "test.db")})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	health := database.NewHealthRepository(db.Connection(), database.DialectSQLite)
	const unrelated = "complete/another-album/a.flac"
	require.NoError(t, health.AddFileToHealthCheck(ctx, unrelated, nil, 2, 2, nil, database.HealthPriorityNext))
	key := "12345678901234567890123456789012"
	cfg := &config.Config{MountPath: "/media", API: config.APIConfig{KeyOverride: key}}
	server := &Server{configManager: &mockConfigManager{cfg: cfg}, arrsService: &arrs.Service{}, healthRepo: health}
	app := fiber.New()
	app.Post("/api/arrs/webhook", server.handleArrsWebhook)

	for _, event := range []string{"Download", "Upgrade"} {
		body := fmt.Sprintf(`{"eventType":%q,"instanceName":"Lidarr","album":{"id":7},"downloadId":"the-grab","trackFiles":[{"id":11,"path":"/media/a.flac"},{"id":12,"path":"/media/b.flac"}]}`, event)
		req := httptest.NewRequest("POST", "/api/arrs/webhook?apikey="+key, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := app.Test(req)
		require.NoError(t, err)
		require.Equal(t, 200, resp.StatusCode)
		require.NoError(t, resp.Body.Close())

		unrelatedTrack, err := health.GetFileHealth(ctx, unrelated)
		require.NoError(t, err)
		require.NotNil(t, unrelatedTrack, "an unrelated album sharing a basename must stay linked to itself")
		require.Nil(t, unrelatedTrack.Metadata)
		for path, wantID := range map[string]int64{"a.flac": 11, "b.flac": 12} {
			info, err := health.GetFileHealth(ctx, path)
			require.NoError(t, err)
			require.NotNil(t, info)
			require.NotNil(t, info.Metadata)
			var got model.WebhookMetadata
			require.NoError(t, json.Unmarshal([]byte(*info.Metadata), &got))
			require.NotNil(t, got.TrackFile)
			require.Equal(t, wantID, got.TrackFile.Id)
			require.EqualValues(t, 7, got.Album.Id)
			require.Equal(t, "the-grab", got.DownloadID)
		}
	}

	for _, tracks := range []string{
		`[{"id":13,"path":"/media/ambiguous.flac"},{"id":14,"path":"/media/ambiguous.flac"}]`,
		`[{"id":13,"path":"/media/ambiguous.flac"},{"id":13,"path":"/media/other.flac"}]`,
	} {
		body := `{"eventType":"Download","instanceName":"Lidarr","album":{"id":7},"downloadId":"the-grab","trackFiles":` + tracks + `}`
		req := httptest.NewRequest("POST", "/api/arrs/webhook?apikey="+key, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := app.Test(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
		require.NoError(t, resp.Body.Close())
		info, err := health.GetFileHealth(ctx, "ambiguous.flac")
		require.NoError(t, err)
		require.Nil(t, info)
	}
}
