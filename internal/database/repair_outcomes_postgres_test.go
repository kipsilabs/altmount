package database

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestRepairOutcomes_Postgres(t *testing.T) {
	ctx := context.Background()
	db := openPostgresLatest(t)
	queue := NewQueueRepository(db, DialectPostgres)
	jobs := NewPar2RepairRepository(db, DialectPostgres)
	item := &ImportQueueItem{NzbPath: "fixture.nzb", Priority: QueuePriorityNormal, Status: QueueStatusPending}
	require.NoError(t, queue.AddToQueue(ctx, item))
	require.NoError(t, queue.UpdateQueueItemStatus(ctx, item.ID, QueueStatusProcessing, nil))
	parked, err := queue.ParkArchiveRepair(ctx, item.ID, item.NzbPath, "synthetic analysis failure", "waiting", false)
	require.NoError(t, err)
	require.True(t, parked)
	queued, err := jobs.List(ctx, 10)
	require.NoError(t, err)
	require.Len(t, queued, 1)
	require.NoError(t, queue.ResumeAfterPar2Repair(ctx, item.NzbPath, queued[0].ID))
	require.NoError(t, queue.UpdateQueueItemStatus(ctx, item.ID, QueueStatusProcessing, nil))
	parked, err = queue.ParkArchiveRepair(ctx, item.ID, item.NzbPath, "synthetic analysis failure", "waiting", false)
	require.ErrorIs(t, err, ErrArchiveRepairRepeated)
	require.False(t, parked)

	health := NewHealthRepository(db, DialectPostgres)
	path := "fixture.mkv"
	next := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
	reason := "missing 1 of 10 checked segments"
	_, err = db.ExecContext(ctx, `
		INSERT INTO file_health (file_path, status, last_error, scheduled_check_at)
		VALUES ($1, $2, $3, $4)
	`, path, HealthStatusDegraded, reason, next)
	require.NoError(t, err)
	preserved, err := health.RecordDegradedPar2Noop(ctx, path, "no mapped slices", false)
	require.NoError(t, err)
	require.True(t, preserved)
	var scheduled time.Time
	require.NoError(t, db.QueryRowContext(ctx, `SELECT scheduled_check_at FROM file_health WHERE file_path = $1`, path).Scan(&scheduled))
	require.True(t, scheduled.Equal(next))
	record, err := health.GetFileHealth(ctx, path)
	require.NoError(t, err)
	require.Equal(t, HealthStatusDegraded, record.Status)
	require.NotNil(t, record.LastError)
	require.Contains(t, *record.LastError, reason)
	require.Contains(t, *record.LastError, "no mapped slices")
}
