package scanner

import (
	"context"
	"testing"

	"github.com/kipsilabs/altmount/internal/arrs/failures"
	"github.com/kipsilabs/altmount/internal/arrs/model"
	"github.com/stretchr/testify/require"
	"golift.io/starr/sonarr"
)

// staleRepairFixture is the stale-file-id situation: the repair holds episode file id
// 500 from the import webhook, while Sonarr links episode 10 to currentID.
func staleRepairFixture(currentID int64) (*arrStub, *model.WebhookMetadata) {
	stub := newArrStub()
	stub.episodeStates = []*sonarr.Episode{{ID: 10, Monitored: true, HasFile: true, EpisodeFileID: currentID}}
	metadata := &model.WebhookMetadata{
		DownloadID:  "one-pack",
		Series:      &model.SeriesMetadata{Id: 7},
		EpisodeFile: &model.EpisodeFileMetadata{Id: 500, SceneName: "broken"},
		Episodes:    []model.EpisodeMetadata{{Id: 10}},
	}
	return stub, metadata
}

func newStaleRepairManager() *Manager {
	mgr := testManager(0, 0)
	mgr.failures = failures.NewTracker()
	return mgr
}

func requireUntouched(t *testing.T, stub *arrStub) {
	t.Helper()
	stub.mu.Lock()
	defer stub.mu.Unlock()
	require.Zero(t, stub.deletes, "nothing deleted")
	require.Zero(t, stub.failedHistory, "nothing marked failed")
	require.Empty(t, stub.postedSonarr, "nothing searched")
	require.Empty(t, stub.unmonitored, "nothing unmonitored")
}

// Sonarr links the episode to another file id (re-keyed or replaced). The old
// code counted the episode healthy and returned nil, and the health worker
// then moved the altmount file away: a dead library link with no search.
// Now the repair stops with ErrRepairTargetChanged and touches nothing.
func TestScannerRepair_StaleFileIDStopsWithoutTouchingSonarr(t *testing.T) {
	stub, metadata := staleRepairFixture(501)
	srv := stub.serve()
	defer srv.Close()

	err := newStaleRepairManager().triggerSonarrRescanByPath(context.Background(), sonarrClient(t, srv), "/tv/file.mkv", "file.mkv", "sonarr", metadata)
	require.ErrorIs(t, err, model.ErrRepairTargetChanged)
	require.NotErrorIs(t, err, model.ErrEpisodeAlreadySatisfied, "must never lead to zombie cleanup")
	requireUntouched(t, stub)
}

// A pack: one target re-linked, a sibling without a file. Still a changed
// target, so the repair stops.
func TestScannerRepair_StaleFileIDInPackStops(t *testing.T) {
	stub, metadata := staleRepairFixture(501)
	stub.episodeStates = append(stub.episodeStates, &sonarr.Episode{ID: 11, Monitored: true, HasFile: false})
	metadata.Episodes = append(metadata.Episodes, model.EpisodeMetadata{Id: 11})
	srv := stub.serve()
	defer srv.Close()

	err := newStaleRepairManager().triggerSonarrRescanByPath(context.Background(), sonarrClient(t, srv), "/tv/file.mkv", "file.mkv", "sonarr", metadata)
	require.ErrorIs(t, err, model.ErrRepairTargetChanged)
	requireUntouched(t, stub)
}

// Sonarr re-links the episode between the repair's first read and its
// eligibility refresh. The repair must still stop, not return nil.
func TestScannerRepair_FileIDChangedDuringRepairStops(t *testing.T) {
	stub, metadata := staleRepairFixture(500)
	stub.flipAfterReads = 1
	stub.flipToFileID = 501
	srv := stub.serve()
	defer srv.Close()

	err := newStaleRepairManager().triggerSonarrRescanByPath(context.Background(), sonarrClient(t, srv), "/tv/file.mkv", "file.mkv", "sonarr", metadata)
	require.ErrorIs(t, err, model.ErrRepairTargetChanged)
	requireUntouched(t, stub)
}

// Control: the held id is still linked, so the repair runs as before.
func TestScannerRepair_CurrentFileIDStillRepairs(t *testing.T) {
	stub, metadata := staleRepairFixture(500)
	srv := stub.serve()
	defer srv.Close()

	err := newStaleRepairManager().triggerSonarrRescanByPath(context.Background(), sonarrClient(t, srv), "/tv/file.mkv", "file.mkv", "sonarr", metadata)
	require.NoError(t, err)
	require.Equal(t, []int64{500}, stub.deletedFileIDs)
	require.Equal(t, 1, stub.failedHistory)
	require.Len(t, stub.postedSonarr, 1)
}

// Control: an episode without any file is not a changed target; the repair
// searches it as before.
func TestScannerRepair_StaleFileIDWithoutCurrentFileSearches(t *testing.T) {
	stub, metadata := staleRepairFixture(0)
	stub.episodeStates[0].HasFile = false
	srv := stub.serve()
	defer srv.Close()

	err := newStaleRepairManager().triggerSonarrRescanByPath(context.Background(), sonarrClient(t, srv), "/tv/file.mkv", "file.mkv", "sonarr", metadata)
	require.NoError(t, err)
	require.Zero(t, stub.deletes)
	require.Len(t, stub.postedSonarr, 1)
	require.Equal(t, []int64{10}, stub.postedSonarr[0].EpisodeIDs)
}

// Control: a repair that already deleted the file itself and then finds a new
// import is a real replacement. The check must not stop it.
func TestScannerRepair_ReplacementAfterOwnDeleteIsNotStopped(t *testing.T) {
	stub := newArrStub()
	stub.episodeStates = []*sonarr.Episode{{ID: 10, Monitored: true, HasFile: true, EpisodeFileID: 500}}
	stub.failQueueAfterDelete = true
	srv := stub.serve()
	defer srv.Close()
	mgr := newStaleRepairManager()
	metadata := &model.WebhookMetadata{DownloadID: "one-pack", Series: &model.SeriesMetadata{Id: 7}, EpisodeFile: &model.EpisodeFileMetadata{Id: 500, SceneName: "broken"}}
	client := sonarrClient(t, srv)

	require.Error(t, mgr.triggerSonarrRescanByPath(context.Background(), client, "/tv/file.mkv", "file.mkv", "sonarr", metadata))
	require.Equal(t, []int64{500}, stub.deletedFileIDs)

	stub.mu.Lock()
	stub.episodeStates[0].EpisodeFileID = 777
	stub.mu.Unlock()

	err := mgr.triggerSonarrRescanByPath(context.Background(), client, "/tv/file.mkv", "file.mkv", "sonarr", metadata)
	require.NoError(t, err)
	require.Equal(t, []int64{500}, stub.deletedFileIDs, "the replacement is never deleted")
}
