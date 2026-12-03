package importer

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/javi11/nntppool/v5"
	"github.com/javi11/nzbparser"
	"github.com/kipsilabs/altmount/internal/config"
	"github.com/kipsilabs/altmount/internal/importer/multifile"
	"github.com/kipsilabs/altmount/internal/importer/validation"
	"github.com/kipsilabs/altmount/internal/pool"
	"github.com/kipsilabs/altmount/internal/testsupport/fakepool"
)

// failFastConfig is a config with import.fail_fast_on_missing_articles on, a
// 100 % sample, and no damage acceptable.
func failFastConfig() *config.Config {
	cfg := config.DefaultConfig()
	on := true
	cfg.Import.FailFastOnMissingArticles = &on
	cfg.Import.SegmentSamplePercentage = 100
	cfg.Health.AcceptableMissingSegmentsPercentage = 0
	return cfg
}

func failFastProc(client *fakepool.Client) *Processor {
	return &Processor{
		poolManager:       processorTestPoolManager{client: client},
		validationTimeout: 100 * time.Millisecond,
	}
}

func TestImportFailFastRejectsReleaseWithMissingMedia(t *testing.T) {
	client := fakepool.New()
	client.SetBehavior("movie-missing", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	n := buildTestNzb([]testNzbFile{
		{name: "Movie.2010.mkv", segID: "movie-missing"},
		{name: "Movie.2010.par2", segID: "par2-segment"},
	})
	cfg := failFastConfig()

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	if !errors.Is(err, multifile.ErrNoFilesProcessed) {
		t.Fatalf("err = %v, want ErrNoFilesProcessed straight from the probe", err)
	}
}

// A damaged episode fails the whole pack (no partial import) with fail-fast on.
func TestImportFailFastRejectsPackWithOneMissingEpisode(t *testing.T) {
	client := fakepool.New()
	client.SetBehavior("missing-segment", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	n := buildTestNzb([]testNzbFile{
		{name: "Show.S01E01.mkv", segID: "healthy-segment"},
		{name: "Show.S01E02.mkv", segID: "missing-segment"},
	})
	cfg := failFastConfig()

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	if !errors.Is(err, multifile.ErrNoFilesProcessed) {
		t.Fatalf("err = %v, want ErrNoFilesProcessed", err)
	}
}

// Only a sidecar missed: the media is re-checked and imports, minus the sidecar.
func TestImportFailFastDropsOnlyMissingSidecar(t *testing.T) {
	client := fakepool.New()
	client.SetBehavior("nfo-missing", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	n := buildTestNzb([]testNzbFile{
		{name: "Movie.2010.nfo", segID: "nfo-missing"},
		{name: "Movie.2010.mkv", segID: "movie-ok"},
	})
	cfg := failFastConfig()

	brokenIdx, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	if err != nil {
		t.Fatalf("err = %v, want the media to import", err)
	}
	if _, ok := brokenIdx[0]; !ok || len(brokenIdx) != 1 {
		t.Fatalf("brokenIdx = %v, want only the .nfo (index 0)", brokenIdx)
	}
}

// Sidecar and media both missing: the re-check of the media fails the release.
func TestImportFailFastSidecarRecheckStillCatchesMedia(t *testing.T) {
	client := fakepool.New()
	client.SetBehavior("nfo-missing", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	client.SetBehavior("movie-missing", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	n := buildTestNzb([]testNzbFile{
		{name: "Movie.2010.nfo", segID: "nfo-missing"},
		{name: "Movie.2010.mkv", segID: "movie-missing"},
	})
	cfg := failFastConfig()

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	if !errors.Is(err, multifile.ErrNoFilesProcessed) {
		t.Fatalf("err = %v, want ErrNoFilesProcessed", err)
	}
}

func TestImportFailFastHealthyReleasePasses(t *testing.T) {
	client := fakepool.New()
	n := buildTestNzb([]testNzbFile{
		{name: "Movie.2010.mkv", segID: "movie-ok"},
		{name: "Movie.2010.nfo", segID: "nfo-ok"},
	})
	cfg := failFastConfig()

	brokenIdx, missing, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	if err != nil || len(brokenIdx) != 0 || len(missing) != 0 {
		t.Fatalf("got (%v, %v, %v), want a clean pass", brokenIdx, missing, err)
	}
}

// With some damage tolerated, fail-fast stays out of the way (upstream path).
func TestImportFailFastOffWhenDamageIsTolerated(t *testing.T) {
	client := fakepool.New()
	client.SetBehavior("missing-segment", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	n := buildTestNzb([]testNzbFile{
		{name: "Show.S01E01.mkv", segID: "healthy-segment"},
		{name: "Show.S01E02.mkv", segID: "missing-segment"},
	})
	cfg := failFastConfig()
	cfg.Health.AcceptableMissingSegmentsPercentage = 2

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	if err != nil {
		t.Fatalf("err = %v, want the upstream partial import", err)
	}
}

// Off by default: a damaged pack keeps the partial import of its healthy files.
func TestImportFailFastIsOffByDefault(t *testing.T) {
	client := fakepool.New()
	client.SetBehavior("missing-segment", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	n := buildTestNzb([]testNzbFile{
		{name: "Show.S01E01.mkv", segID: "healthy-segment"},
		{name: "Show.S01E02.mkv", segID: "missing-segment"},
	})
	cfg := config.DefaultConfig()
	cfg.Import.SegmentSamplePercentage = 100
	cfg.Health.AcceptableMissingSegmentsPercentage = 0

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	if errors.Is(err, multifile.ErrNoFilesProcessed) {
		t.Fatalf("err = %v with fail_fast_on_missing_articles unset, want the partial-import path", err)
	}
}

// firstProbeReturns makes the release probe's first call answer verdict and
// later calls (the sidecar re-check) run for real.
func firstProbeReturns(t *testing.T, verdict validation.ProbeVerdict) {
	t.Helper()
	prev := releaseProbeVerdict
	calls := 0
	releaseProbeVerdict = func(ctx context.Context, files []validation.FastFailFile, pm pool.Manager, pct, conc int,
		timeout time.Duration, patchIdx validation.PatchIndex, date time.Time, budget time.Duration,
	) (validation.ProbeVerdict, error) {
		calls++
		if calls == 1 {
			return verdict, nil
		}
		return prev(ctx, files, pm, pct, conc, timeout, patchIdx, date, budget)
	}
	t.Cleanup(func() { releaseProbeVerdict = prev })
}

// sidecarFirstNzb lists eight .nfo articles ahead of the movie, so a probe
// whose first wave covers only them sees eight misses and judges the release
// dead.
func sidecarFirstNzb(movieSeg string) (*nzbparser.Nzb, []string) {
	files := make([]testNzbFile, 0, 9)
	ids := make([]string, 0, 8)
	for i := range 8 {
		id := fmt.Sprintf("nfo-missing-%d", i)
		files = append(files, testNzbFile{name: fmt.Sprintf("Movie.2010.part%d.nfo", i), segID: id})
		ids = append(ids, id)
	}
	files = append(files, testNzbFile{name: "Movie.2010.mkv", segID: movieSeg})
	return buildTestNzb(files), ids
}

// A first probe wave that hit only missing sidecars is judged dead; with
// fail-fast on, the sidecar re-check must run before that verdict condemns the
// movie.
func TestImportFailFastSidecarOnlyDeadWaveImportsHealthyMedia(t *testing.T) {
	client := fakepool.New()
	n, nfoIDs := sidecarFirstNzb("movie-ok")
	for _, id := range nfoIDs {
		client.SetBehavior(id, fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	}
	firstProbeReturns(t, validation.ProbeVerdict{Missing: true, Dead: true, MissingIDs: nfoIDs})

	brokenIdx, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, failFastConfig(), 1, nil, nil)
	if err != nil {
		t.Fatalf("err = %v, want the healthy movie to import", err)
	}
	if len(brokenIdx) != len(nfoIDs) {
		t.Fatalf("brokenIdx = %v, want exactly the %d .nfo files", brokenIdx, len(nfoIDs))
	}
	if _, movieBroken := brokenIdx[len(nfoIDs)]; movieBroken {
		t.Fatalf("brokenIdx = %v: the healthy movie was marked broken", brokenIdx)
	}
}

// The same dead wave with the movie missing too still fails the release.
func TestImportFailFastSidecarOnlyDeadWaveStillCatchesMedia(t *testing.T) {
	client := fakepool.New()
	n, nfoIDs := sidecarFirstNzb("movie-missing")
	for _, id := range append(nfoIDs, "movie-missing") {
		client.SetBehavior(id, fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	}
	firstProbeReturns(t, validation.ProbeVerdict{Missing: true, Dead: true, MissingIDs: nfoIDs})

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, failFastConfig(), 1, nil, nil)
	if !errors.Is(err, multifile.ErrNoFilesProcessed) {
		t.Fatalf("err = %v, want ErrNoFilesProcessed from the re-check of the media", err)
	}
}

// repairableArchiveNzb is a two-volume RAR set plus PAR2 whose second volume
// misses an article.
func repairableArchiveNzb(client *fakepool.Client) *nzbparser.Nzb {
	client.SetBehavior("rar2-missing", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	return buildTestNzb([]testNzbFile{
		{name: "Movie.2010.part01.rar", segID: "rar1-ok"},
		{name: "Movie.2010.part02.rar", segID: "rar2-missing"},
		{name: "Movie.2010.par2", segID: "par2-segment"},
	})
}

// A miss in an archive set that PAR2 can rebuild still defers for repair with
// fail-fast on, as it does with fail-fast off.
func TestImportFailFastDefersRepairableArchiveForPar2(t *testing.T) {
	client := fakepool.New()
	n := repairableArchiveNzb(client)
	cfg := failFastConfig()
	on := true
	cfg.Par2Repair.Enabled = &on
	cfg.Par2Repair.RepairOnImport = &on

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	var deferred *DeferredRepairError
	if !errors.As(err, &deferred) {
		t.Fatalf("err = %v, want DeferredRepairError: PAR2 can repair the set", err)
	}
}

// With repair on import off there is nothing to wait for: fail-fast fails the
// damaged archive at once.
func TestImportFailFastFailsArchiveWhenRepairIsOff(t *testing.T) {
	client := fakepool.New()
	n := repairableArchiveNzb(client)
	cfg := failFastConfig()
	off := false
	cfg.Par2Repair.RepairOnImport = &off

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	if !errors.Is(err, multifile.ErrNoFilesProcessed) {
		t.Fatalf("err = %v, want ErrNoFilesProcessed", err)
	}
}

// A sidecar missed and the volumes list dead articles past their end: the
// re-check without the sidecar must hand those to the past-end trim, as the
// normal path does, rather than fail the release.
func TestImportFailFastSidecarRecheckTrimsPastEnd(t *testing.T) {
	client := fakepool.New()
	n := pastEndRelease(client)
	n.Files = append(n.Files, nzbparser.NzbFile{
		Filename: "Show.S01E01.nfo",
		Segments: nzbparser.NzbSegments{{ID: "nfo-missing", Number: 1, Bytes: 100}},
	})
	client.SetBehavior("nfo-missing", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	cfg := pastEndConfig()
	on := true
	cfg.Import.FailFastOnMissingArticles = &on
	cfg.Health.AcceptableMissingSegmentsPercentage = 0
	proc := pastEndProcessor(client, cfg)
	firstProbeReturns(t, validation.ProbeVerdict{Missing: true, MissingIDs: []string{"nfo-missing"}})

	_, _, _, err := proc.preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	var pastEnd *articlesPastEndError
	if !errors.As(err, &pastEnd) {
		t.Fatalf("err = %v, want articlesPastEndError from the re-check", err)
	}
	proc.parser.TrimArticles(context.Background(), n.Files, pastEnd.keep)

	brokenIdx, _, _, err := proc.preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	if err != nil {
		t.Fatalf("after trimming: %v, want the release to import without the .nfo", err)
	}
	nfo := len(n.Files) - 1
	if _, ok := brokenIdx[nfo]; !ok || len(brokenIdx) != 1 {
		t.Fatalf("brokenIdx = %v, want only the .nfo (index %d)", brokenIdx, nfo)
	}
}

// The sidecar re-check spends what is left of the check's budget, never less
// than the smallest budget the setting accepts.
func TestRecheckBudgetUsesWhatIsLeft(t *testing.T) {
	def := validation.EffectiveReleaseProbeBudget(0)
	for _, tt := range []struct {
		configured, elapsed, want time.Duration
	}{
		{60 * time.Second, 20 * time.Second, 40 * time.Second},
		{60 * time.Second, 58 * time.Second, minRecheckBudget},
		{60 * time.Second, 90 * time.Second, minRecheckBudget},
		{0, 10 * time.Second, def - 10*time.Second},
	} {
		if got := recheckBudget(tt.configured, tt.elapsed); got != tt.want {
			t.Errorf("recheckBudget(%s, %s) = %s, want %s", tt.configured, tt.elapsed, got, tt.want)
		}
	}
}

// par2RepairConfig is failFastConfig with PAR2 repair on import enabled.
func par2RepairConfig() *config.Config {
	cfg := failFastConfig()
	on := true
	cfg.Par2Repair.Enabled = &on
	cfg.Par2Repair.RepairOnImport = &on
	return cfg
}

// At a low sample the per-file sweep checks only a volume's first and last
// articles. When the release probe confirmed a miss in between, the sweep must
// still see it, so the damaged set defers for PAR2 repair instead of importing
// as if whole.
func TestImportFailFastKeepsProbeMissThroughLowSampleSweep(t *testing.T) {
	client := fakepool.New()
	const segCount = 50
	segs := make(nzbparser.NzbSegments, segCount)
	for i := range segs {
		segs[i] = nzbparser.NzbSegment{Bytes: 100, Number: i + 1, ID: fmt.Sprintf("rar1-seg-%d", i)}
	}
	missingID := segs[1].ID
	client.SetBehavior(missingID, fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	n := &nzbparser.Nzb{Files: nzbparser.NzbFiles{
		{Filename: "Movie.2010.part01.rar", Subject: "Movie.2010.part01.rar", Segments: segs},
		{Filename: "Movie.2010.part02.rar", Subject: "Movie.2010.part02.rar",
			Segments: nzbparser.NzbSegments{{Bytes: 100, Number: 1, ID: "rar2-ok"}}},
		{Filename: "Movie.2010.par2", Subject: "Movie.2010.par2",
			Segments: nzbparser.NzbSegments{{Bytes: 100, Number: 1, ID: "par2-segment"}}},
	}}
	cfg := par2RepairConfig()
	cfg.Import.SegmentSamplePercentage = 1
	firstProbeReturns(t, validation.ProbeVerdict{Missing: true, MissingIDs: []string{missingID}})

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, cfg, 1, nil, nil)
	var deferred *DeferredRepairError
	if !errors.As(err, &deferred) {
		t.Fatalf("err = %v, want DeferredRepairError: the probe confirmed a miss the sweep did not sample", err)
	}
	if deferred.FirstMissingSegmentID != missingID {
		t.Fatalf("FirstMissingSegmentID = %q, want %q", deferred.FirstMissingSegmentID, missingID)
	}
}

// One probe finds a miss in a RAR volume and one in a standalone episode. PAR2
// can rebuild only the archive, so the episode's miss still fails the release
// at once instead of waiting for repair.
func TestImportFailFastFailsWhenAMissIsOutsideTheArchive(t *testing.T) {
	client := fakepool.New()
	n := repairableArchiveNzb(client)
	client.SetBehavior("episode-missing", fakepool.SegmentBehavior{Err: nntppool.ErrArticleNotFound})
	n.Files = append(n.Files, nzbparser.NzbFile{
		Filename: "Show.S01E02.mkv",
		Subject:  "Show.S01E02.mkv",
		Segments: nzbparser.NzbSegments{{Bytes: 100, Number: 1, ID: "episode-missing"}},
	})
	firstProbeReturns(t, validation.ProbeVerdict{Missing: true, MissingIDs: []string{"rar2-missing", "episode-missing"}})

	_, _, _, err := failFastProc(client).preParseFastFail(context.Background(), n, par2RepairConfig(), 1, nil, nil)
	if !errors.Is(err, multifile.ErrNoFilesProcessed) {
		t.Fatalf("err = %v, want ErrNoFilesProcessed: the episode's miss is not repairable by PAR2", err)
	}
}
