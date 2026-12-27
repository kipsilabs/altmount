package health

import (
	"context"
	"fmt"
	"log/slog"
	"path"
	"strings"
	"sync/atomic"
	"time"

	"github.com/javi11/nntppool/v5"
	"github.com/kipsilabs/altmount/internal/config"
	"github.com/kipsilabs/altmount/internal/contentverify"
	"github.com/kipsilabs/altmount/internal/database"
	"github.com/kipsilabs/altmount/internal/holes"
	"github.com/kipsilabs/altmount/internal/metadata"
	metapb "github.com/kipsilabs/altmount/internal/metadata/proto"
	"github.com/kipsilabs/altmount/internal/pool"
	"github.com/kipsilabs/altmount/internal/usenet"
	"github.com/kipsilabs/altmount/pkg/rclonecli"
	concpool "github.com/sourcegraph/conc/pool"
)

// EventType represents the type of health event
type EventType string

const (
	EventTypeFileHealthy   EventType = "file_healthy"
	EventTypeFileCorrupted EventType = "file_corrupted"
	EventTypeCheckFailed   EventType = "check_failed"
	EventTypeFileRemoved   EventType = "file_removed"
	// EventTypeCheckInconclusive means the check reached the network but the
	// providers could not answer for at least one segment (outage, timeout,
	// quota, auth, truncated sweep). It carries no verdict: the file keeps the
	// status it had and is simply re-checked later.
	EventTypeCheckInconclusive EventType = "check_inconclusive"
	// EventTypeCheckDeferred means no check ran: peer evidence allowed one due
	// check of a healthy file to be postponed (HealthEvent.DeferUntil). It is
	// not a verdict and never a status.
	EventTypeCheckDeferred EventType = "check_deferred"
)

// HealthEvent represents a health check event
type HealthEvent struct {
	Type      EventType
	FilePath  string
	Status    database.HealthStatus
	Error     error
	Details   *string
	Timestamp time.Time
	SourceNzb *string
	// Classification is the playback-impact verdict for video files with
	// missing segments (nil when not applicable).
	Classification *holes.Impact
	// Stats describes the sweep behind a verdict. It is nil for events that
	// never reached the segment stage (metadata missing or corrupt, file
	// removed, no segments, infrastructure failure of the whole check).
	Stats *CheckStats
	// DeferUntil is when a deferred check becomes due again
	// (EventTypeCheckDeferred only).
	DeferUntil time.Time
	// ReducedByPeerAdvice is set when peer advice lowered the sample of this
	// check. Such a result must not be attested to the peer network, and the
	// next scheduled check of the file is a normal one.
	ReducedByPeerAdvice bool
}

// CheckProgress reports article-check work for one file. ArticlesChecked includes
// completed attempts (including unresolved responses).
// ArticlesToCheck is the selected sample; TotalArticles is the full file count.
type CheckProgress struct {
	TotalArticles   int `json:"total_articles"`
	ArticlesToCheck int `json:"articles_to_check"`
	ArticlesChecked int `json:"articles_checked"`
}

// CheckOptions defines options for health checking
type CheckOptions struct {
	ForceFullCheck bool
	// OnProgress is called serially during the article sweep, including its initial state.
	OnProgress func(filePath string, progress CheckProgress)
	// CurrentStatus is the file's HealthStatus before this check started,
	// used to gate content verification to first-time (Pending) checks.
	// Set by the caller (HealthWorker), which already has the row loaded.
	CurrentStatus database.HealthStatus
	// VerifyContentOverride, when non-nil, forces (true) or disables
	// (false) content verification for this check regardless of the
	// file's current status or the configured default. Used by the
	// manual recheck API to let a user force a re-probe.
	VerifyContentOverride *bool
	// PeerFiles marks the check as the scheduled cycle's and carries what it
	// knows about each due file, keyed by path. Peer advice is considered only
	// for files listed here; nil (every other caller) means never.
	PeerFiles map[string]PeerFileInfo
	// FullCheckFiles lists files that owe a full check of every segment (peer
	// bundle imports). They are sampled at 100 percent whatever the configured
	// sample, and never get peer advice.
	FullCheckFiles map[string]struct{}
}

// owesFullCheck reports whether the file is a peer-bundle import that must be
// checked in full.
func owesFullCheck(o CheckOptions, filePath string) bool {
	_, ok := o.FullCheckFiles[filePath]
	return ok
}

// PatchIndex reports articles restored locally by PAR2 repair.
type PatchIndex interface {
	Has(messageID string) bool
}

// HealthChecker manages file health checking logic
type HealthChecker struct {
	patchIndex      PatchIndex
	healthRepo      *database.HealthRepository
	metadataService *metadata.MetadataService
	poolManager     pool.Manager
	configGetter    config.ConfigGetter
	rcloneClient    rclonecli.RcloneRcClient // Optional rclone client for VFS notifications
	contentVerifyFS contentverify.Opener     // Optional: real NzbFilesystem for content probing
	// peerAdviser supplies peer-network advice for scheduled re-checks (see
	// peer_advice.go). Nil by default: no behaviour change and no overhead.
	peerAdviser atomic.Pointer[peerAdviserHolder]
	// peerHeaders is the optional header sample of a peer import's full check.
	peerHeaders atomic.Pointer[peerHeaderHolder]
	// patchStats is set while a healthy observer is installed: only then is
	// CheckStats.PatchedByPAR2 computed (see patch_summary.go).
	patchStats atomic.Bool
}

// NewHealthChecker creates a new health checker
func NewHealthChecker(
	healthRepo *database.HealthRepository,
	metadataService *metadata.MetadataService,
	poolManager pool.Manager,
	configGetter config.ConfigGetter,
	rcloneClient rclonecli.RcloneRcClient,
	contentVerifyFS contentverify.Opener,
) *HealthChecker {
	return &HealthChecker{
		healthRepo:      healthRepo,
		metadataService: metadataService,
		poolManager:     poolManager,
		configGetter:    configGetter,
		rcloneClient:    rcloneClient,
		contentVerifyFS: contentVerifyFS,
	}
}

// SetPatchIndex wires the shared repair store before health workers start.
func (hc *HealthChecker) SetPatchIndex(idx PatchIndex) {
	hc.patchIndex = idx
}

func (hc *HealthChecker) hasPatch(messageID string) bool {
	return hc.patchIndex != nil && hc.patchIndex.Has(strings.Trim(messageID, "<>"))
}

// healthCheckInput holds the fields extracted from FileMetadata that the
// health check path actually needs. Passing this lean struct — instead of the
// full *metapb.FileMetadata — lets the proto wrapper be GC'd while the NNTP
// stat sweep performs long-running round-trips. Only SegmentData must remain
// referenced until sampling copies the message IDs; everything else is scalar.
type healthCheckInput struct {
	fileSize      int64
	sourceNzbPath string
	segments      []*metapb.SegmentData
	encryption    metapb.Encryption
	// knownHoles is the file's persisted hole map (segments confirmed
	// missing by earlier sweeps or playback padding).
	knownHoles []*metapb.HoleRun
	// hasNestedOrRemuxedSources marks files whose bytes are not a plain
	// segment concatenation (nested RAR sources, BD clip remux) — those are
	// never zero-filled, so hole classification does not apply.
	hasNestedOrRemuxedSources bool
	// releaseDate is the Unix timestamp of the original Usenet post, carried
	// through to the stat sweep as nntppool.Req.ArticleDate. 0 = unknown.
	releaseDate int64
}

// preparedCheck is the outcome of the per-file preparation stage shared by the
// single-file and batch check paths: either an early terminal event (metadata
// missing/corrupt, no segments) or the sampled segment IDs to Stat. Only the
// ID strings survive past preparation, so the proto segment slice is
// collectible before the network sweep begins.
type preparedCheck struct {
	filePath string
	// fullCheck marks a file that owes a forced full check (a peer import).
	fullCheck     bool
	sourceNzbPath string
	sampledIDs    []string
	earlyEvent    *HealthEvent
	// totalSegments is the full (unsampled) segment count, kept as a scalar so
	// it survives past preparation for error reporting without holding onto
	// the segment slice itself during the network sweep.
	totalSegments int
	// realSegments is totalSegments without gap placeholders; patched and
	// knownHoles are scalar summaries of the file's metadata for CheckStats.
	realSegments int
	knownHoles   bool
	// patched is only meaningful when patchedKnown: preparation never scans
	// the patch store per segment (that is a hash plus a stat each), it is
	// resolved on demand by the consumers that need it.
	patched      bool
	patchedKnown bool
	// reducedByPeer is set when peer advice lowered this check's sample.
	reducedByPeer bool
	// currentStatus is the file's HealthStatus before this check started,
	// used to gate content verification to first-time (Pending) checks
	// unless verifyContentOverride forces it either way.
	currentStatus         database.HealthStatus
	verifyContentOverride *bool
	// releaseDate is the file's Usenet post date, forwarded to the pool so a
	// provider whose retention does not reach back that far is not swept with
	// ids it cannot hold. Zero (metadata written before the field existed)
	// means unknown, which applies no policy.
	releaseDate time.Time
}

// baseResultEvent builds the shared HealthEvent skeleton. SourceNzbPath is
// copied to an independent string so the event does not retain a pointer into
// the original proto (which would keep the whole message alive through any
// downstream consumer of the event).
func baseResultEvent(filePath, sourceNzbPath string) HealthEvent {
	sourceNzb := sourceNzbPath
	return HealthEvent{
		FilePath:  filePath,
		Timestamp: time.Now(),
		SourceNzb: &sourceNzb,
	}
}

// prepareCheck runs the local (non-network) stages of a health check: metadata
// read, integrity verification, and segment sampling. It returns either an
// early terminal event or the sampled segment IDs for the network sweep.
func (hc *HealthChecker) prepareCheck(ctx context.Context, filePath string, opts ...CheckOptions) preparedCheck {
	prep := preparedCheck{filePath: filePath}
	if len(opts) > 0 {
		prep.currentStatus = opts[0].CurrentStatus
		prep.verifyContentOverride = opts[0].VerifyContentOverride
	}

	// Get file metadata
	fileMeta, err := hc.metadataService.ReadFileMetadata(filePath)
	if err != nil {
		event := HealthEvent{
			Type:      EventTypeFileCorrupted,
			FilePath:  filePath,
			Status:    database.HealthStatusCorrupted,
			Error:     fmt.Errorf("failed to read file metadata: %w", err),
			Timestamp: time.Now(),
		}
		details := fmt.Sprintf(`{"error": "metadata_read_failed", "message": %q}`, err.Error())
		event.Details = &details
		prep.earlyEvent = &event
		return prep
	}
	if fileMeta == nil {
		// File not found - remove from health database
		if err := hc.healthRepo.DeleteHealthRecord(ctx, filePath); err != nil {
			slog.ErrorContext(ctx, "Failed to delete health record for removed file", "file_path", filePath, "error", err)
		}

		event := HealthEvent{
			Type:      EventTypeFileRemoved,
			FilePath:  filePath,
			Status:    database.HealthStatusCorrupted,
			Error:     fmt.Errorf("file not found: %s", filePath),
			Timestamp: time.Now(),
		}
		prep.earlyEvent = &event
		return prep
	}

	// Extract only the fields needed for validation. The local fileMeta pointer
	// then falls out of scope and becomes eligible for GC — its proto wrapper
	// (MessageState, unknownFields, sizeCache, Par2Files, NestedSources, etc.)
	// is freed before NNTP stat round-trips begin.
	input := healthCheckInput{
		fileSize:      fileMeta.FileSize,
		sourceNzbPath: fileMeta.SourceNzbPath,
		segments:      fileMeta.SegmentData,
		encryption:    fileMeta.Encryption,
		knownHoles:    fileMeta.KnownHoles,
		releaseDate:   fileMeta.ReleaseDate,
		hasNestedOrRemuxedSources: len(fileMeta.NestedSources) > 0 ||
			len(fileMeta.SharedOuterSources) > 0 ||
			len(fileMeta.ClipBoundaries) > 0,
	}
	fileMeta = nil //nolint:ineffassign // explicit drop so the proto can be collected

	prep.sourceNzbPath = input.sourceNzbPath

	if len(input.segments) == 0 {
		event := baseResultEvent(filePath, input.sourceNzbPath)
		event.Type = EventTypeCheckFailed
		event.Status = database.HealthStatusCorrupted
		event.Error = fmt.Errorf("no segment data available")
		prep.earlyEvent = &event
		return prep
	}

	cfg := hc.configGetter()
	samplePercentage := cfg.GetSegmentSamplePercentage()

	if cfg.GetCheckAllSegments() {
		samplePercentage = 100
	}

	// Override sample percentage if forced full check is requested
	if len(opts) > 0 && (opts[0].ForceFullCheck || owesFullCheck(opts[0], filePath)) {
		prep.fullCheck = len(opts) > 0 && owesFullCheck(opts[0], filePath)
		samplePercentage = 100
		slog.InfoContext(ctx, "Forcing full health check (100% sampling)", "file_path", filePath)
	}

	slog.InfoContext(ctx, "Checking segment availability",
		"file_path", filePath,
		"total_segments", len(input.segments),
		"sample_percentage", samplePercentage,
	)

	prep.totalSegments = len(input.segments)
	prep.realSegments = countRealSegments(input.segments)
	prep.knownHoles = len(input.knownHoles) > 0
	if input.releaseDate > 0 {
		prep.releaseDate = time.Unix(input.releaseDate, 0)
	}

	// 1. Metadata integrity check - Verify the entire file map is complete
	loader := &metadataSegmentLoader{segments: input.segments}
	if err := usenet.CheckMetadataIntegrity(input.fileSize, loader); err != nil {
		event := baseResultEvent(filePath, input.sourceNzbPath)
		event.Type = EventTypeFileCorrupted
		event.Status = database.HealthStatusCorrupted
		event.Error = fmt.Errorf("metadata corruption: %w", err)
		details := database.HealthErrorDetails{ErrorType: "metadata_gap", Message: err.Error()}
		event.Details = details.Marshal()
		prep.earlyEvent = &event
		return prep
	}

	// Peer-network advice (nil adviser: nothing happens). It may defer this
	// check once or lower its sample; it is consulted once, after the local
	// integrity check so corruption is never hidden.
	var deferred *HealthEvent
	samplePercentage, deferred = hc.applyPeerAdvice(ctx, &prep, input.segments, opts, cfg, samplePercentage)
	if deferred != nil {
		prep.earlyEvent = deferred
		return prep
	}

	// Sample and copy the message IDs so the proto segment slice becomes
	// collectible before the network sweep begins.
	selected := usenet.SelectSegmentsForValidation(input.segments, samplePercentage)
	prep.sampledIDs = make([]string, len(selected))
	for i, seg := range selected {
		prep.sampledIDs[i] = seg.Id
	}

	return prep
}

// judgeValidation turns a prepared check's segment-sweep outcome into the
// terminal HealthEvent, mirroring the pre-batch per-file semantics exactly.
// It is a method (not a free function) because a missing-segment outcome
// classifies playback impact via the hole model, which re-reads metadata
// through hc.metadataService.
func (hc *HealthChecker) judgeValidation(ctx context.Context, prep preparedCheck, result usenet.ValidationResult, valErr error) HealthEvent {
	event := baseResultEvent(prep.filePath, prep.sourceNzbPath)
	event.Stats = statsFor(prep, result)
	event.ReducedByPeerAdvice = prep.reducedByPeer

	// An inconclusive sweep proves nothing. Reading a transient provider
	// failure — whether the whole pool was unreachable or just a handful of
	// segments hit a connection blip mid-sweep — as a missing article marked
	// files degraded and wrote their segment ids into the permanent hole map,
	// which no later clean check clears; treating it as a failed attempt
	// instead still burned the retry budget and could escalate a perfectly
	// good file into repair (#861). So this check must come before the
	// missing-count verdict, even when the sweep also found genuine misses,
	// and it must not consume a retry.
	if valErr != nil || result.Inconclusive() {
		event.Type = EventTypeCheckInconclusive
		event.Status = database.HealthStatusPending
		if valErr != nil {
			event.Error = fmt.Errorf("segment check inconclusive: %w", valErr)
		} else {
			// TotalChecked counts only resolved segments, so the sampled total
			// is the two buckets summed — otherwise a sweep where nothing
			// resolved reports "1 of 0".
			event.Error = fmt.Errorf("segment check inconclusive: %d of %d sampled segments could not be verified: %w",
				result.UnresolvedCount, result.TotalChecked+result.UnresolvedCount, result.Err)
		}
		details := database.HealthErrorDetails{
			ErrorType:          "check_inconclusive",
			Message:            event.Error.Error(),
			TotalArticles:      prep.totalSegments,
			Sampled:            result.TotalChecked,
			UnresolvedSegments: result.UnresolvedCount,
		}
		event.Details = details.Marshal()
		return event
	}

	if result.MissingCount > 0 {
		event.Type = EventTypeFileCorrupted
		event.Status = database.HealthStatusCorrupted
		event.Error = fmt.Errorf("%d of %d checked segments are missing from your Usenet provider",
			result.MissingCount, result.TotalChecked)
		event.Classification = hc.classifyHoles(ctx, prep.filePath, result)
		details := database.HealthErrorDetails{
			ErrorType:          "missing_segments",
			MissingArticles:    result.MissingCount,
			TotalArticles:      prep.totalSegments,
			Sampled:            result.TotalChecked,
			UnresolvedSegments: result.UnresolvedCount,
			PlaybackImpact:     event.Classification,
			TerminatedEarly:    result.TerminatedEarly,
		}
		if result.TerminatedEarly {
			details.TerminationReason = fmt.Sprintf(
				"missing-segment threshold exceeded after %d of %d segments",
				result.TotalChecked, prep.totalSegments)
		}
		event.Details = details.Marshal()
		return event
	}

	if hc.shouldVerifyContent(prep) {
		corrupted, healthyDetails, passed := hc.runContentVerification(ctx, prep)
		if corrupted != nil {
			corrupted.Stats = event.Stats
			return *corrupted
		}
		event.Stats.MediaHeaderVerified = passed
		// A healthy record's details would otherwise be wiped, leaving no
		// record that the probe ran (or that it could not).
		event.Details = healthyDetails
	}

	// A peer import also gets a header sample (optional hook): the STAT sweep
	// cannot see a size or offset lie. It runs before the known-holes verdict,
	// so a bundle with bad headers fails instead of ending as degraded.
	if bad := hc.verifyPeerHeaders(ctx, prep, event); bad != nil {
		bad.Stats = event.Stats
		return *bad
	}

	// A clean STAT sample never overrides observed misses: persisted known
	// holes (from playback padding) that no patch covers keep the file
	// degraded instead of letting this sweep mark it healthy. The hole map is
	// read now, not at prepare time, since playback may record a hole while
	// the sweep runs. If it cannot be read, the check proves nothing.
	impact, err := hc.classifyKnownHoles(prep.filePath, result)
	if err != nil {
		event.Type = EventTypeCheckInconclusive
		event.Status = database.HealthStatusPending
		event.Error = fmt.Errorf("segment check inconclusive: %w", err)
		details := database.HealthErrorDetails{
			ErrorType:     "check_inconclusive",
			Message:       event.Error.Error(),
			TotalArticles: prep.totalSegments,
			Sampled:       result.TotalChecked,
		}
		event.Details = details.Marshal()
		return event
	}
	if impact != nil {
		event.Type = EventTypeFileCorrupted
		event.Status = database.HealthStatusCorrupted
		event.Classification = impact
		event.Error = fmt.Errorf("%d segments are known missing from earlier reads and have not been repaired",
			impact.TotalMissing)
		details := database.HealthErrorDetails{
			ErrorType:       "known_holes",
			MissingArticles: impact.TotalMissing,
			TotalArticles:   prep.totalSegments,
			Sampled:         result.TotalChecked,
			PlaybackImpact:  impact,
		}
		event.Details = details.Marshal()
		return event
	}

	// Only a consumer of the notice needs the patch summary, and only for a
	// healthy result, so the store is scanned here and nowhere else.
	if hc.patchStats.Load() {
		event.Stats.PatchedByPAR2 = hc.patchedFor(ctx, &prep)
		event.Stats.PatchKnown = true
	}

	// All checked segments are available - record will be deleted.
	event.Type = EventTypeFileHealthy
	// Status not needed as the record will be deleted from database

	return event
}

// CheckFile checks the health of a specific file
func (hc *HealthChecker) CheckFile(ctx context.Context, filePath string, opts ...CheckOptions) HealthEvent {
	prep := hc.prepareCheck(ctx, filePath, opts...)
	if prep.earlyEvent != nil {
		return *prep.earlyEvent
	}

	results, err := usenet.ValidateSegmentAvailabilityBatch(
		ctx,
		[][]string{prep.sampledIDs},
		hc.poolManager,
		hc.batchOptions([]preparedCheck{prep}, opts...),
	)

	var result usenet.ValidationResult
	if err == nil {
		result = results[0]
	}
	return hc.judgeValidation(ctx, prep, result, err)
}

// statSweepConcurrency picks the sweep's in-flight STAT bound. An explicit
// max_concurrent_segment_checks setting is the operator's hard cap and always
// wins; otherwise the pool manager adapts between the conservative
// single-connection depth (while streams are active) and the pool's aggregate
// STAT pipeline capacity (when idle).
//
// The adaptive path used to be unreachable: the legacy knob defaulted to 100 and
// validation rejected <= 0, so the operator branch always won and health sweeps
// neither narrowed for playback nor widened on an idle pool. 0 now means adapt.
func (hc *HealthChecker) statSweepConcurrency(cfg *config.Config) int {
	if n := cfg.GetMaxConcurrentSegmentChecks(); n > 0 {
		return n
	}
	return hc.poolManager.StatSweepConcurrency(cfg.StatConcurrency())
}

// batchOptions builds the sweep configuration for a set of prepared checks,
// including the fast-fail policy. A file stops consuming stats as soon as its
// confirmed missing segments irreversibly exceed the configured
// acceptable-missing threshold: that predicate is monotonic in the miss count,
// so no amount of further checking could bring the file back under it, and the
// segments it would have checked cannot change the repair decision.
//
// Only confirmed article-not-found responses feed the count (the sweep never
// classifies a transport failure as missing), and the file's full segment
// count is the denominator, so the policy matches the one health.classifyHoles
// applies to the final verdict.
func (hc *HealthChecker) batchOptions(preps []preparedCheck, opts ...CheckOptions) usenet.BatchOptions {
	cfg := hc.configGetter()
	acceptable := cfg.GetAcceptableMissingSegmentsPercentage()
	var onProgress func(int, usenet.ValidationResult)
	if len(opts) > 0 && opts[0].OnProgress != nil {
		onProgress = func(i int, result usenet.ValidationResult) {
			prep := preps[i]
			if prep.earlyEvent != nil {
				return
			}
			opts[0].OnProgress(prep.filePath, CheckProgress{
				TotalArticles:   prep.totalSegments,
				ArticlesToCheck: len(prep.sampledIDs),
				ArticlesChecked: result.TotalChecked + result.UnresolvedCount,
			})
		}
		for i := range preps {
			onProgress(i, usenet.ValidationResult{})
		}
	}

	return usenet.BatchOptions{
		Lane:           nntppool.LaneBackground,
		BeforeChunk:    hc.poolManager.WaitForIdle,
		HasPatch:       hc.hasPatch,
		MaxConnections: hc.statSweepConcurrency(cfg),
		Timeout:        cfg.GetHealthReadTimeout(),
		ArticleDate:    oldestReleaseDate(preps),
		OnProgress:     onProgress,
		ShouldStop: func(fileIdx int, result usenet.ValidationResult) bool {
			if fileIdx >= len(preps) {
				return false
			}
			return holes.ExceedsAcceptableMissing(
				result.MissingCount, preps[fileIdx].totalSegments, acceptable)
		},
	}
}

// prepareConcurrency bounds the parallel metadata-read phase of a batch check.
// Preparation is local disk I/O, so a small constant keeps seek pressure sane
// regardless of batch size.
const prepareConcurrency = 8

// judgeConcurrency bounds the parallel judge phase of a batch check. Judging
// a segment-availability result is cheap CPU-only work, but when content
// verification is enabled judgeValidation also runs a real network probe per
// file (see judgeContentVerification) bounded by the configured content-probe
// timeout. Running that loop sequentially would serialize the whole batch
// behind file_count * timeout of wall-clock time, so it is bounded-parallel
// like the prepare stage instead.
const judgeConcurrency = 8

// CheckFilesBatch checks many files in one cycle: per-file preparation runs in
// a small parallel pool, then every prepared file's sampled segments are
// verified in a single cross-file StatMany sweep, and each file receives its
// own HealthEvent (index-aligned with filePaths). A sweep infrastructure
// failure (pool unavailable) yields a CheckFailed event for every file that
// reached the network stage; per-file early events are unaffected.
// CheckFilesBatch checks the health of multiple files in a single sweep.
// statuses, when non-nil, must be index-aligned with filePaths and carries
// each file's current HealthStatus so content verification (when enabled)
// only probes first-time (Pending) checks; a nil or short statuses slice
// simply leaves those files' currentStatus at its zero value, disabling
// content verification for them.
func (hc *HealthChecker) CheckFilesBatch(ctx context.Context, filePaths []string, statuses []database.HealthStatus, opts ...CheckOptions) []HealthEvent {
	if len(filePaths) == 0 {
		return nil
	}

	preps := make([]preparedCheck, len(filePaths))
	pl := concpool.New().WithMaxGoroutines(min(len(filePaths), prepareConcurrency))
	for i, filePath := range filePaths {
		pl.Go(func() {
			preps[i] = hc.prepareCheck(ctx, filePath, opts...)
			if i < len(statuses) {
				preps[i].currentStatus = statuses[i]
			}
		})
	}
	pl.Wait()

	perFileIDs := make([][]string, len(preps))
	for i := range preps {
		if preps[i].earlyEvent == nil {
			perFileIDs[i] = preps[i].sampledIDs
		}
	}

	results, valErr := usenet.ValidateSegmentAvailabilityBatch(
		ctx,
		perFileIDs,
		hc.poolManager,
		hc.batchOptions(preps, opts...),
	)

	events := make([]HealthEvent, len(preps))
	jl := concpool.New().WithMaxGoroutines(min(len(preps), judgeConcurrency))
	for i := range preps {
		jl.Go(func() {
			if preps[i].earlyEvent != nil {
				events[i] = *preps[i].earlyEvent
				return
			}
			var result usenet.ValidationResult
			if valErr == nil {
				result = results[i]
			}
			events[i] = hc.judgeValidation(ctx, preps[i], result, valErr)
		})
	}
	jl.Wait()
	return events
}

// NotifyRcloneVFS notifies rclone VFS to forget and refresh the directory containing filePath (async, non-blocking).
func (hc *HealthChecker) NotifyRcloneVFS(filePath string) {
	if hc == nil || hc.rcloneClient == nil {
		return
	}

	// Virtual path, not an OS path: rclone's VFS is forward-slash on every
	// platform. An OS-aware Dir would emit "\" separators on Windows, which never
	// match a VFS node, and vfs/forget reports success regardless - so the
	// invalidation silently does nothing. ToSlash also normalizes legacy rows
	// that still carry backslashes. On POSIX both calls are no-ops.
	virtualDir := path.Dir(rclonecli.ToVFSPath(filePath))
	hc.NotifyRcloneVFSDirs([]string{virtualDir})
}

// NotifyRcloneVFSForget notifies rclone VFS to forget the directory containing
// filePath after the file has been deleted or moved away (async, non-blocking).
// Unlike NotifyRcloneVFS it skips the eager vfs/refresh: the next client access
// re-lists lazily, which avoids forcing a re-enumeration of large directories
// that nothing asked for.
func (hc *HealthChecker) NotifyRcloneVFSForget(filePath string) {
	if hc == nil || hc.rcloneClient == nil {
		return
	}

	virtualDir := path.Dir(rclonecli.ToVFSPath(filePath))
	hc.NotifyRcloneVFSDirsForget([]string{virtualDir})
}

// NotifyRcloneVFSDirs notifies rclone VFS to forget and refresh the specified directories (async, non-blocking).
func (hc *HealthChecker) NotifyRcloneVFSDirs(dirs []string) {
	hc.notifyVFSDirs(dirs, false)
}

// NotifyRcloneVFSDirsForget drops the specified directories from the rclone VFS
// cache without a following refresh (async, non-blocking). Use for deletions
// and moves; see NotifyRcloneVFSForget.
func (hc *HealthChecker) NotifyRcloneVFSDirsForget(dirs []string) {
	hc.notifyVFSDirs(dirs, true)
}

func (hc *HealthChecker) notifyVFSDirs(dirs []string, forgetOnly bool) {
	if hc == nil || hc.rcloneClient == nil || len(dirs) == 0 {
		return
	}
	cfg := hc.configGetter()
	switch cfg.MountType {
	case config.MountTypeRClone, config.MountTypeRCloneExternal:
		// continue
	default:
		return
	}

	// Filter and deduplicate directories
	uniqueDirs := make([]string, 0, len(dirs))
	seen := make(map[string]bool)
	for _, d := range dirs {
		if d == "" {
			d = "/"
		}
		if !seen[d] {
			seen[d] = true
			uniqueDirs = append(uniqueDirs, d)
		}
	}
	if len(uniqueDirs) == 0 {
		return
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()

		vfsName := cfg.RClone.VFSName
		if vfsName == "" {
			vfsName = config.MountProvider
		}

		var err error
		if forgetOnly {
			err = hc.rcloneClient.ForgetDir(ctx, vfsName, uniqueDirs)
			if err != nil {
				slog.ErrorContext(ctx, "Failed to notify rclone VFS to forget directories", "dirs", uniqueDirs, "err", err)
			}
			return
		}

		err = hc.rcloneClient.RefreshDir(ctx, vfsName, uniqueDirs)
		if err != nil {
			slog.ErrorContext(ctx, "Failed to notify rclone VFS to forget/refresh directories", "dirs", uniqueDirs, "err", err)
		}
	}()
}

// notifyRcloneVFS notifies rclone VFS about a file status change (async, non-blocking)
func (hc *HealthChecker) notifyRcloneVFS(filePath string, event HealthEvent) {
	switch event.Type {
	case EventTypeFileHealthy:
		hc.NotifyRcloneVFS(filePath)
	case EventTypeFileCorrupted:
		// Corrupted files may have just been moved to corrupted_metadata/ or deleted
		// (and their now-empty release directory cleaned up), so an eager vfs/refresh
		// fails with "file does not exist" and unnecessarily re-lists the parent
		// directory. Forget drops stale VFS entries lazily without touching ancestors.
		hc.NotifyRcloneVFSForget(filePath)
	default:
		return
	}
}

type metadataSegmentLoader struct {
	segments []*metapb.SegmentData
}

func (l *metadataSegmentLoader) GetSegment(index int) (usenet.Segment, []string, bool) {
	if index < 0 || index >= len(l.segments) {
		return usenet.Segment{}, nil, false
	}

	s := l.segments[index]
	return usenet.Segment{
		Id:    s.Id,
		Start: s.StartOffset,
		End:   s.EndOffset,
		Size:  s.SegmentSize,
	}, []string{}, true
}

// oldestReleaseDate returns one article date for a batch that spans several
// files: the oldest post date among them, or the zero time when none is
// known. A batch mixes releases, and the pool takes one date per sweep, so the
// oldest is the conservative choice — a provider whose retention stops short
// of it is swept last rather than handed ids it may no longer hold.
func oldestReleaseDate(preps []preparedCheck) time.Time {
	var oldest time.Time
	for _, p := range preps {
		if p.releaseDate.IsZero() {
			continue
		}
		if oldest.IsZero() || p.releaseDate.Before(oldest) {
			oldest = p.releaseDate
		}
	}
	return oldest
}
