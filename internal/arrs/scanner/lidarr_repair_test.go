package scanner

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kipsilabs/altmount/internal/arrs/model"
	"github.com/stretchr/testify/require"
	"golift.io/starr"
	"golift.io/starr/lidarr"
)

func TestLidarrRepairBlocklistsExactGrab(t *testing.T) {
	for _, id := range []string{"actual-grab", "unknown", "duplicate-grab", ""} {
		t.Run(fmt.Sprintf("download=%q", id), func(t *testing.T) {
			actions := make(chan string, 8)
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.Method + " " + r.URL.Path {
				case "GET /api/v1/history":
					_, _ = io.WriteString(w, `{"totalRecords":5,"records":[
						{"id":91,"albumId":7,"downloadId":"other-grab","eventType":"trackFileImported"},
						{"id":92,"albumId":7,"downloadId":"other-grab","eventType":"grabbed"},
						{"id":93,"albumId":7,"downloadId":"ACTUAL-GRAB","eventType":"grabbed"},
						{"id":94,"albumId":7,"downloadId":"duplicate-grab","eventType":"grabbed"},
						{"id":95,"albumId":7,"downloadId":"duplicate-grab","eventType":"grabbed"}]}`)
				default:
					body, err := io.ReadAll(r.Body)
					if err != nil {
						t.Error(err)
					}
					actions <- r.Method + " " + r.URL.Path + " " + string(body)
					if r.URL.Path == "/api/v1/history/failed/93" {
						w.WriteHeader(http.StatusNoContent)
						return
					}
					_, _ = io.WriteString(w, "{}")
				}
			}))
			t.Cleanup(api.Close)
			client := lidarr.New(&starr.Config{URL: api.URL, APIKey: "test-key", Client: api.Client()})
			metadata := &model.WebhookMetadata{
				Album: &model.AlbumMetadata{Id: 7}, TrackFile: &model.TrackFileMetadata{Id: 11}, DownloadID: id, InstanceName: "test",
			}
			err := (&Manager{}).triggerLidarrRescanByPath(context.Background(), client, "track.flac", "track.flac", "test", metadata)
			if id != "actual-grab" {
				require.Error(t, err)
				require.Empty(t, actions)
				return
			}
			require.NoError(t, err)
			require.Len(t, actions, 3)
			require.Equal(t, "POST /api/v1/history/failed/93 ", <-actions)
			require.Equal(t, "DELETE /api/v1/trackfile/11 ", <-actions)
			require.Contains(t, <-actions, `"name":"AlbumSearch"`)
		})
	}
}
