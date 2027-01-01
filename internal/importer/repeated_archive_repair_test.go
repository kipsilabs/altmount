package importer

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kipsilabs/altmount/internal/database"
	"github.com/kipsilabs/altmount/internal/importer/postprocessor"
)

func TestRepeatedArchiveAnalysisAfterRepair(t *testing.T) {
	for _, newDamage := range []bool{false, true} {
		name := "same failure"
		if newDamage {
			name = "newly missing article"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			svc, dir := newDedupTestService(t)
			svc.postProcessor = postprocessor.NewCoordinator(postprocessor.Config{ConfigGetter: svc.configGetter})
			id := &database.ImportQueueItem{NzbPath: filepath.Join(dir, "test.nzb"), Status: database.QueueStatusProcessing, Priority: database.QueuePriorityNormal}
			if err := svc.database.Repository.AddToQueue(ctx, id); err != nil {
				t.Fatal(err)
			}
			if err := svc.database.Repository.UpdateQueueItemStatus(ctx, id.ID, database.QueueStatusProcessing, nil); err != nil {
				t.Fatal(err)
			}
			archiveErr := errors.New("synthetic archive analysis failure")
			svc.handleProcessingFailure(ctx, id, &DeferredRepairError{ArchiveError: archiveErr})
			jobs := database.NewPar2RepairRepository(svc.database.Connection(), database.DialectSQLite)
			before, err := jobs.List(ctx, 10)
			if err != nil || len(before) != 1 {
				t.Fatalf("first deferral needs one job: %v, %v", before, err)
			}
			if err := svc.ResumeWaitingRepair(ctx, id.NzbPath, before[0].ID); err != nil {
				t.Fatal(err)
			}

			// A fresh DB handle and service verify that the decision uses
			// persisted queue state, without retaining any import memory.
			db, err := database.NewDB(database.Config{DatabasePath: filepath.Join(dir, "altmount.db")})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			restarted := &Service{database: db, configGetter: svc.configGetter, postProcessor: svc.postProcessor, log: svc.log}
			if err := db.Repository.UpdateQueueItemStatus(ctx, id.ID, database.QueueStatusProcessing, nil); err != nil {
				t.Fatal(err)
			}
			restarted.handleProcessingFailure(ctx, id, &DeferredRepairError{ArchiveError: archiveErr, KnownMissing: newDamage})
			got, err := db.Repository.GetQueueItem(ctx, id.ID)
			if err != nil || got == nil {
				t.Fatalf("read queue item: %v, %v", got, err)
			}
			after, err := jobs.List(ctx, 10)
			if err != nil {
				t.Fatal(err)
			}
			if newDamage {
				if got.Status != database.QueueStatusWaitingRepair || len(after) != 1 {
					t.Fatalf("new damage: status %s, jobs %d", got.Status, len(after))
				}
			} else if got.Status != database.QueueStatusFailed || len(after) != 0 ||
				got.ErrorMessage == nil || !strings.Contains(*got.ErrorMessage, archiveErr.Error()) {
				t.Fatalf("unchanged failure: status %s, jobs %d, error %v", got.Status, len(after), got.ErrorMessage)
			}
		})
	}
}
