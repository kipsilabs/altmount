package importer

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"log/slog"
	"os"
	"regexp"
	"sort"
	"strings"

	"github.com/javi11/nzbparser"
	"github.com/kipsilabs/altmount/internal/database"
	"github.com/kipsilabs/altmount/internal/holes"
	"github.com/kipsilabs/altmount/internal/importer/parser"
	"github.com/kipsilabs/altmount/internal/importer/utils/nzbtrim"
	metapb "github.com/kipsilabs/altmount/internal/metadata/proto"
	"github.com/kipsilabs/altmount/internal/nzbfile"
)

// contentIdentityVersion namespaces the hash input so a future identity scheme
// cannot collide with values already stored in import_queue.content_identity.
// v2 fingerprints every payload file; v1 fingerprinted only the largest one, so
// its values stop matching after this change. That is safe: an unmatched row
// only means the admission takes the normal import path.
const contentIdentityVersion = "altmount/content-identity/v2"

// contentIdentityPrefix marks a stored identity produced by the current
// whole-payload scheme. Earlier builds stored a bare 64-hex digest, which is
// indistinguishable from a v2 digest without this marker; a row that still
// carries a bare value is recomputed at completion or by the bounded backfill.
const contentIdentityPrefix = "v2:"

// isCurrentContentIdentity reports whether identity was written by the current
// scheme. An empty value is not current: such rows have no identity at all.
func isCurrentContentIdentity(identity string) bool {
	return strings.HasPrefix(identity, contentIdentityPrefix)
}

// nzbPar2Pattern matches PAR2 recovery files, which do not carry release
// payload and must not influence the admission identity.
var nzbPar2Pattern = regexp.MustCompile(`(?i)\.par2$|\.p\d+$|\.vol\d+\+\d+\.par2$`)

// payloadFileIdentity is the per-file admission fingerprint of one NZB payload
// file. size is the sum of the file's segment bytes.
type payloadFileIdentity struct {
	size     int64
	identity string
}

// analyzeNzbForQueue calculates the payload size and the admission identity for
// an NZB or STRM file. The identity is the fingerprint of the whole payload: a
// canonical, order-independent list of every payload file's size and ordered
// message-IDs. An import_queue row represents a release whose storage_path is the
// release folder, so every file that folder will contain identifies it. PAR2
// recovery files are ignored so a re-packed NZB carrying the same payload under
// a different name still matches.
//
// Fingerprinting one file (the largest, say) is not enough: two season packs can
// share their largest episode and their total size while carrying different
// smaller episodes, and only the whole list tells them apart.
//
// The identity never uses the NZB path, file name, download URL, GUID, or
// title. Re-uploads with new Usenet message-IDs are a different article set and
// deliberately do not match.
func (s *Service) analyzeNzbForQueue(filePath string) (int64, string, error) {
	if strings.HasSuffix(strings.ToLower(filePath), ".strm") {
		file, err := os.Open(filePath)
		if err != nil {
			return 0, "", NewNonRetryableError("failed to open file for size calculation", err)
		}
		defer file.Close()
		size, err := s.calculateStrmFileSize(file)
		return size, "", err
	}

	file, err := nzbfile.Open(filePath)
	if err != nil {
		return 0, "", NewNonRetryableError("failed to open file for size calculation", err)
	}
	defer file.Close()

	n, err := nzbparser.Parse(file)
	if err != nil {
		return 0, "", NewNonRetryableError("failed to parse NZB XML for size calculation", err)
	}
	return analyzeParsedNzb(n)
}

// analyzeParsedNzb returns the total payload size (excluding PAR2 files) and
// the fingerprint of every payload file. A payload file whose message-IDs are
// incomplete yields no identity at all: an identity covering only part of the
// payload could merge two releases that differ in the part it cannot see, so
// such an admission takes the normal import path instead.
func analyzeParsedNzb(n *nzbparser.Nzb) (int64, string, error) {
	if len(n.Files) == 0 {
		return 0, "", NewNonRetryableError("NZB file contains no files", nil)
	}

	parser.SanitizeNzbFilenames(n)

	var totalSize int64
	files := make([]payloadFileIdentity, 0, len(n.Files))
	for _, file := range n.Files {
		if nzbPar2Pattern.MatchString(file.Filename) {
			continue
		}

		segmentIDs, size := orderedSegmentIDs(file.Segments)
		totalSize += size
		if size <= 0 {
			// An empty payload file carries no bytes to tell releases apart.
			continue
		}
		if len(segmentIDs) == 0 {
			return totalSize, "", nil
		}
		files = append(files, payloadFileIdentity{
			size:     size,
			identity: payloadFileIdentityHash(size, segmentIDs),
		})
	}

	if len(files) == 0 {
		return totalSize, "", nil
	}
	return totalSize, payloadIdentityHash(files), nil
}

// orderedSegmentIDs returns the file's size in segment bytes and its non-empty
// message-IDs in article order. The nzb parser already sorts by segment number,
// but equal or missing numbers leave the order unspecified, so sorting here by
// (number, ID) keeps two equivalent NZBs hashing identically. A file with any
// empty message-ID cannot be fingerprinted reliably and yields no IDs.
func orderedSegmentIDs(segments nzbparser.NzbSegments) ([]string, int64) {
	ordered := make([]nzbparser.NzbSegment, len(segments))
	copy(ordered, segments)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].Number != ordered[j].Number {
			return ordered[i].Number < ordered[j].Number
		}
		return ordered[i].ID < ordered[j].ID
	})

	ids := make([]string, 0, len(ordered))
	var size int64
	for _, segment := range ordered {
		size += int64(segment.Bytes)
		id := strings.TrimSpace(segment.ID)
		if id == "" {
			// A partial message-ID list would make the identity inconsistent
			// between otherwise identical NZBs; refuse to fingerprint.
			return nil, size
		}
		ids = append(ids, id)
	}
	return ids, size
}

// payloadFileIdentityHash hashes the file size and ordered message-IDs with
// explicit length prefixes so boundary shifts cannot produce the same input.
func payloadFileIdentityHash(size int64, segmentIDs []string) string {
	h := sha256.New()
	h.Write([]byte(contentIdentityVersion))
	h.Write([]byte{0})

	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(size))
	h.Write(buf[:])
	for _, id := range segmentIDs {
		binary.BigEndian.PutUint64(buf[:], uint64(len(id)))
		h.Write(buf[:])
		h.Write([]byte(id))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// payloadIdentityHash fingerprints the whole payload from its per-file entries.
// The entries are sorted by their hash (and size, for the impossible hash
// collision) before hashing, so the NZB's file order cannot change the result.
// Every field is length-prefixed so a shorter list can never alias a longer one.
func payloadIdentityHash(files []payloadFileIdentity) string {
	sorted := make([]payloadFileIdentity, len(files))
	copy(sorted, files)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].identity != sorted[j].identity {
			return sorted[i].identity < sorted[j].identity
		}
		return sorted[i].size < sorted[j].size
	})

	h := sha256.New()
	h.Write([]byte(contentIdentityVersion))
	h.Write([]byte{0})

	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(len(sorted)))
	h.Write(buf[:])
	for _, file := range sorted {
		binary.BigEndian.PutUint64(buf[:], uint64(file.size))
		h.Write(buf[:])
		binary.BigEndian.PutUint64(buf[:], uint64(len(file.identity)))
		h.Write(buf[:])
		h.Write([]byte(file.identity))
	}
	return contentIdentityPrefix + hex.EncodeToString(h.Sum(nil))
}

// analyzeNzbStoreForQueue computes the whole-payload identity from a persisted
// .nzbz store. It mirrors analyzeParsedNzb: PAR2 recovery files are ignored,
// ordering is canonical, and a file with an incomplete message-ID list yields
// no identity. Synthesised hole placeholders are skipped because they name no
// posted article and never exist in the raw NZB the admission hashed.
func analyzeNzbStoreForQueue(store *metapb.NzbStore) (int64, string) {
	if store == nil || len(store.Files) == 0 {
		return 0, ""
	}

	if isCurrentContentIdentity(store.AdmissionIdentity) && store.AdmissionSize > 0 {
		return store.AdmissionSize, store.AdmissionIdentity
	}
	// Older stores lack the raw fingerprint. Their playback entries can only
	// approximate the original identity if articles were trimmed on import.

	var totalSize int64
	files := make([]payloadFileIdentity, 0, len(store.Files))
	for _, file := range store.Files {
		if file == nil {
			continue
		}
		if nzbPar2Pattern.MatchString(storeFileFilename(file)) {
			continue
		}

		segments := make(nzbparser.NzbSegments, 0, len(file.Segments))
		for _, segment := range file.Segments {
			if segment == nil || holes.IsPlaceholderID(segment.Id) {
				continue
			}
			segments = append(segments, nzbparser.NzbSegment{
				Bytes:  int(segment.Bytes),
				Number: int(segment.Number),
				ID:     segment.Id,
			})
		}
		segmentIDs, size := orderedSegmentIDs(segments)
		totalSize += size
		if size <= 0 {
			continue
		}
		if len(segmentIDs) == 0 {
			return totalSize, ""
		}
		files = append(files, payloadFileIdentity{
			size:     size,
			identity: payloadFileIdentityHash(size, segmentIDs),
		})
	}

	if len(files) == 0 {
		return totalSize, ""
	}
	return totalSize, payloadIdentityHash(files)
}

// storeFileFilename recovers the payload filename from a store entry's subject,
// which is the only name the store keeps. analyzeParsedNzb sees the same name
// through nzbparser's subject scan, so PAR2 exclusion stays identical.
func storeFileFilename(file *metapb.NzbFileEntry) string {
	subject, err := nzbparser.ParseSubject(file.Subject)
	if err != nil {
		return ""
	}
	return nzbtrim.TrimSurroundingQuotes(subject.Filename)
}

// contentIdentityForItem recomputes a row's identity from the best material the
// importer still holds: the raw NZB while it exists, or the .nzbz store after a
// successful import has dropped it. It returns "" when neither is readable, and
// never deletes or rewrites either source.
func (s *Service) contentIdentityForItem(ctx context.Context, item *database.ImportQueueItem) string {
	if item == nil {
		return ""
	}
	if item.NzbPath != "" {
		if _, err := os.Stat(item.NzbPath); err == nil {
			if _, identity, err := s.analyzeNzbForQueue(item.NzbPath); err == nil && identity != "" {
				return identity
			}
		}
	}
	return s.contentIdentityFromStore(item)
}

// contentIdentityFromStore recomputes the identity from a row's persisted
// .nzbz store. The store keeps the release's file entries and message-IDs after
// the raw NZB is deleted, so a completed row can still be brought to the
// current scheme without downloading anything.
func (s *Service) contentIdentityFromStore(item *database.ImportQueueItem) string {
	if s.metadataService == nil || item == nil || item.NzbPath == "" {
		return ""
	}
	storeRef := nzbStoreRef(s.nzbConfigDir(), item.Category, item.ID, item.NzbPath)
	if storeRef == "" {
		return ""
	}
	store, err := s.metadataService.Store().ReadStore(storeRef)
	if err != nil {
		return ""
	}
	_, identity := analyzeNzbStoreForQueue(store)
	return identity
}

// recordContentIdentity stores or refreshes the admission identity for a row at
// completion. A row whose stored value predates the current scheme is
// overwritten when the material to recompute it is still available; a row whose
// identity is already current is left untouched. It is best-effort: a missing or
// unreadable NZB and store only mean this import cannot be used for
// de-duplication later.
func (s *Service) recordContentIdentity(ctx context.Context, item *database.ImportQueueItem) {
	if s.database == nil || item == nil {
		return
	}
	existing, err := s.database.Repository.GetContentIdentity(ctx, item.ID)
	if err != nil {
		s.log.WarnContext(ctx, "Failed to read content identity before completion",
			"queue_id", item.ID, "error", err)
		return
	}
	if isCurrentContentIdentity(existing) {
		return
	}
	identity := s.contentIdentityForItem(ctx, item)
	if identity == "" {
		if existing != "" {
			s.log.DebugContext(ctx, "Keeping outdated content identity; no NZB or store left to recompute it",
				"queue_id", item.ID)
		}
		return
	}
	if err := s.database.Repository.SetContentIdentity(ctx, item.ID, identity); err != nil {
		s.log.WarnContext(ctx, "Failed to record content identity at completion",
			"queue_id", item.ID, "error", err)
	}
}

// contentIdentityBackfillLimit bounds the one-time startup pass over completed
// rows written by an older build. Newest rows come first because name recovery
// only considers completed rows inside nzb_ttl_hours, so the rows that can still
// cost a search are the ones the pass reaches first.
const contentIdentityBackfillLimit = 1000

// backfillContentIdentities rewrites outdated identities on completed rows,
// preferring the .nzbz store when the raw NZB is gone. Rows whose material is no
// longer available are skipped and keep their old value: the name-recovery rule
// still treats them as identity-bearing, so a same-name pair that includes one
// stays ambiguous and costs one search per resume until nzb_ttl_hours ages the
// row out. Nothing is deleted.
func (s *Service) backfillContentIdentities(ctx context.Context) {
	if s.database == nil {
		return
	}
	items, err := s.database.Repository.ListCompletedWithStaleContentIdentity(
		ctx, contentIdentityPrefix, contentIdentityBackfillLimit)
	if err != nil {
		s.log.WarnContext(ctx, "Failed to list completed rows with outdated content identities", "error", err)
		return
	}
	if len(items) == 0 {
		return
	}

	updated, skipped := 0, 0
	for _, item := range items {
		select {
		case <-ctx.Done():
			return
		default:
		}
		identity := s.contentIdentityForItem(ctx, item)
		if identity == "" {
			skipped++
			continue
		}
		if err := s.database.Repository.SetContentIdentity(ctx, item.ID, identity); err != nil {
			s.log.WarnContext(ctx, "Failed to backfill content identity",
				"queue_id", item.ID, "error", err)
			continue
		}
		updated++
	}

	level := slog.LevelInfo
	if skipped > 0 || len(items) == contentIdentityBackfillLimit {
		level = slog.LevelWarn
	}
	s.log.Log(ctx, level, "Content identity backfill finished",
		"candidates", len(items), "updated", updated, "skipped_unavailable_material", skipped,
		"limit", contentIdentityBackfillLimit)
}
