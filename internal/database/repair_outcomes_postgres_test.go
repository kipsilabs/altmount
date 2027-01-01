package database

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/stretchr/testify/require"
)

func TestMigration067ArchiveRepair(t *testing.T) {
	t.Run("SQLite", func(t *testing.T) {
		testArchiveRepairMigration(t, openMigratedTo(t, 66), DialectSQLite, "migrations/sqlite")
	})
	t.Run("Postgres", func(t *testing.T) {
		testArchiveRepairMigration(t, openPostgresMigratedTo(t, 66), DialectPostgres, "migrations/postgres")
	})
}

func testArchiveRepairMigration(t *testing.T, db *sql.DB, dialect Dialect, migrations string) {
	t.Helper()
	ctx := context.Background()
	queue := NewQueueRepository(db, dialect)
	jobs := NewPar2RepairRepository(db, dialect)
	item := &ImportQueueItem{NzbPath: "fixture.nzb", Priority: QueuePriorityNormal, Status: QueueStatusPending}
	require.NoError(t, queue.AddToQueue(ctx, item))
	require.NoError(t, queue.UpdateQueueItemStatus(ctx, item.ID, QueueStatusProcessing, nil))
	require.NoError(t, goose.UpTo(db, migrations, 67))
	parked, err := queue.ParkArchiveRepair(ctx, item.ID, item.NzbPath, "synthetic analysis failure", "waiting", false)
	require.NoError(t, err)
	require.True(t, parked)
	queued, err := jobs.List(ctx, 10)
	require.NoError(t, err)
	require.Len(t, queued, 1)
	require.NoError(t, queue.ResumeAfterPar2Repair(ctx, item.NzbPath, queued[0].ID))
	queue = NewQueueRepository(db, dialect)
	require.NoError(t, queue.UpdateQueueItemStatus(ctx, item.ID, QueueStatusProcessing, nil))
	parked, err = queue.ParkArchiveRepair(ctx, item.ID, item.NzbPath, "synthetic analysis failure", "waiting", false)
	require.ErrorIs(t, err, ErrArchiveRepairRepeated)
	require.False(t, parked)
	queued, err = jobs.List(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, queued)
}

func TestRepairOutcomes_Postgres(t *testing.T) {
	ctx := context.Background()
	db := openPostgresLatest(t)
	health := NewHealthRepository(db, DialectPostgres)
	path := "fixture.mkv"
	next := time.Now().UTC().Truncate(time.Second).Add(time.Hour)
	reason := "missing 1 of 10 checked segments"
	libraryPath := "/music/fixture.mkv"
	metadata := `{"album":{"id":7},"trackFile":{"id":11}}`
	require.NoError(t, health.AddFileToHealthCheckWithMetadata(ctx, path, &libraryPath, 2, 2, nil, HealthPriorityNormal, nil, &metadata, nil, nil))
	require.NoError(t, health.BatchAddFileToHealthCheck(ctx, []HealthCheckUpsert{{FilePath: path, MaxRetries: 2, MaxRepairRetries: 2}}))
	require.NoError(t, health.UpdateFileHealth(ctx, path, HealthStatusDegraded, &reason, nil, nil, false))
	require.NoError(t, health.UpdateFileHealthScheduled(ctx, path, HealthStatusDegraded, &reason, nil, nil, false, next))
	applied, err := health.UpdateHealthStatusBulkApplied(ctx, []HealthStatusUpdate{{
		FilePath: path, Type: UpdateTypeDegraded, Status: HealthStatusDegraded,
		ErrorMessage: &reason, ScheduledCheckAt: next,
	}})
	require.NoError(t, err)
	require.True(t, applied[0])
	preserved, err := health.RecordDegradedPar2Noop(ctx, path, "no mapped slices", false)
	require.NoError(t, err)
	require.True(t, preserved)
	var scheduled time.Time
	require.NoError(t, db.QueryRowContext(ctx, `SELECT scheduled_check_at FROM file_health WHERE file_path = $1`, path).Scan(&scheduled))
	require.True(t, scheduled.Equal(next))
	record, err := health.GetFileHealth(ctx, path)
	require.NoError(t, err)
	require.Equal(t, HealthStatusDegraded, record.Status)
	require.Equal(t, &libraryPath, record.LibraryPath)
	require.NotNil(t, record.Metadata)
	require.NotNil(t, record.LastError)
	require.Contains(t, *record.LastError, reason)
	require.Contains(t, *record.LastError, "no mapped slices")
}
