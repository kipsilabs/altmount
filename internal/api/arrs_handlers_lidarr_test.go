package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/kipsilabs/altmount/internal/arrs"
	"github.com/kipsilabs/altmount/internal/arrs/model"
	"github.com/kipsilabs/altmount/internal/config"
	"github.com/kipsilabs/altmount/internal/database"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Lidarr's OnReleaseImport payload is a "Download" event with a list of track files.
func TestHandleArrsWebhook_LidarrAlbumImport(t *testing.T) {
	ctx := context.Background()
	cfg := config.DefaultConfig()
	cfg.API.KeyOverride = "0123456789abcdef0123456789abcdef"
	cfg.MountPath = "/mnt/altmount"

	db, err := database.NewDB(database.Config{DatabasePath: filepath.Join(t.TempDir(), "test.db")})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	repo := database.NewHealthRepository(db.Connection(), db.Dialect())

	// Another track of the same album that is waiting for repair must stay as it is.
	other := "music/Artist/Album/Artist - Album - 03 - Three.flac"
	otherLibrary := cfg.MountPath + "/" + other
	otherMeta := `{"album":{"id":5},"trackFile":{"id":30}}`
	require.NoError(t, repo.AddFileToHealthCheckWithMetadata(ctx, other, &otherLibrary, 3, 3, nil,
		database.HealthPriorityNext, nil, &otherMeta, nil, nil))

	server := &Server{
		configManager: &mockConfigManager{cfg: cfg},
		arrsService:   &arrs.Service{},
		healthRepo:    repo,
	}
	app := fiber.New()
	app.Post("/webhook", server.handleArrsWebhook)

	body := `{"eventType":"Download","artist":{"id":2},"album":{"id":5},"trackFiles":[
		{"id":11,"path":"/mnt/altmount/music/Artist/Album/Artist - Album - 01 - One.flac"},
		{"id":12,"path":"/mnt/altmount/music/Artist/Album/Artist - Album - 02 - Two.flac"}]}`
	req := httptest.NewRequest("POST", "/webhook?apikey="+cfg.API.KeyOverride, bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req, -1)
	require.NoError(t, err)
	require.Equal(t, 200, resp.StatusCode)

	for path, trackFileID := range map[string]int64{
		"music/Artist/Album/Artist - Album - 01 - One.flac": 11,
		"music/Artist/Album/Artist - Album - 02 - Two.flac": 12,
		other: 30,
	} {
		record, err := repo.GetFileHealth(ctx, path)
		require.NoError(t, err)
		require.NotNil(t, record, path)
		require.NotNil(t, record.Metadata, path)
		var meta model.WebhookMetadata
		require.NoError(t, json.Unmarshal([]byte(*record.Metadata), &meta))
		if assert.NotNil(t, meta.Album, path) && assert.NotNil(t, meta.TrackFile, path) {
			assert.Equal(t, int64(5), meta.Album.Id, path)
			assert.Equal(t, trackFileID, meta.TrackFile.Id, path)
		}
	}
}
