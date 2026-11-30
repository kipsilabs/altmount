package api

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kipsilabs/altmount/internal/auth"
	"github.com/kipsilabs/altmount/internal/config"
	"github.com/kipsilabs/altmount/internal/database"
	"github.com/kipsilabs/altmount/internal/progress"
)

const expiredPlayTitle = "Same.Release.Title.2024.1080p.WEB-DL"

// expiredPlayRow is one completed import as the recovery path sees it.
type expiredPlayRow struct {
	nzbPath         string
	storagePath     string
	metadata        *string
	indexer         *string
	contentIdentity *string
	fileSize        *int64
	completedAt     time.Time
}

// expiredPlayServer is a Stremio server whose indexer answers every search with
// one same-titled release, plus the database used to seed completed imports.
type expiredPlayServer struct {
	app         *fiber.App
	key         string
	db          *sql.DB
	ctx         context.Context
	searches    *atomic.Int32
	indexerBody *atomic.Value
	server      *Server
}

func newExpiredPlayServer(t *testing.T) *expiredPlayServer {
	t.Helper()

	// Metadata resolves to the movie the releases name, so the relevance gate
	// keeps the same-titled search result instead of dropping it as unrelated.
	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"meta":{"name":"Same Release Title","year":"2024"}}`))
	}))
	t.Cleanup(metadata.Close)
	previousClient := tvMetadataLookupClient
	metadataURL, err := url.Parse(metadata.URL)
	require.NoError(t, err)
	tvMetadataLookupClient = &http.Client{Transport: cachedSearchMetadataTransport{target: metadataURL}}
	t.Cleanup(func() { tvMetadataLookupClient = previousClient })
	t.Cleanup(overrideTVmazeBaseURL(metadata.URL))
	resetSeriesMetadataCaches()
	t.Cleanup(resetSeriesMetadataCaches)

	searches := &atomic.Int32{}
	indexerBody := &atomic.Value{}
	indexerBody.Store(`[{"title":"` + expiredPlayTitle + `","downloadUrl":"https://indexer.example/release-c.nzb","protocol":"usenet"}]`)
	indexer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		searches.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(indexerBody.Load().(string)))
	}))
	t.Cleanup(indexer.Close)

	db, err := database.NewDB(database.Config{DatabasePath: filepath.Join(t.TempDir(), "test.db")})
	require.NoError(t, err)
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	userRepo := database.NewUserRepository(db.Connection(), database.DialectSQLite)
	apiKey := "test-api-key"
	require.NoError(t, userRepo.CreateUser(ctx, &database.User{UserID: "admin", Provider: "local", APIKey: &apiKey}))

	cfg := &config.Config{}
	cfg.Stremio.Enabled = boolPtr(true)
	cfg.Stremio.Prowlarr.Enabled = boolPtr(true)
	cfg.Stremio.Prowlarr.Host = indexer.URL
	cfg.Stremio.Prowlarr.APIKey = "indexer-key"
	cfg.Stremio.IncludeLibraryStreams = boolPtr(false)
	cfg.Stremio.MaxFallbackReleases = 0
	cfg.Stremio.NzbTTLHours = 24

	server := &Server{
		configManager:       &mockConfigManager{cfg: cfg},
		userRepo:            userRepo,
		queueRepo:           database.NewRepository(db.Connection(), database.DialectSQLite),
		stremioFailures:     newStremioFailureCache(),
		progressBroadcaster: progress.NewProgressBroadcaster(),
	}
	app := fiber.New()
	app.Get("/stremio/:key/play", server.handleStremioAddonPlay)

	return &expiredPlayServer{
		app:         app,
		key:         auth.HashAPIKey(apiKey),
		db:          db.Connection(),
		ctx:         ctx,
		searches:    searches,
		indexerBody: indexerBody,
		server:      server,
	}
}

// setIndexerResults replaces the JSON body the fixture's indexer returns.
func (s *expiredPlayServer) setIndexerResults(body string) {
	s.indexerBody.Store(body)
}

func (s *expiredPlayServer) insertCompleted(t *testing.T, row expiredPlayRow) {
	t.Helper()
	_, err := s.db.ExecContext(s.ctx,
		`INSERT INTO import_queue (nzb_path, download_id, category, priority, status, retry_count, max_retries, metadata, storage_path, completed_at, indexer, content_identity, file_size)
		 VALUES (?, 'stremio:test', 'Movies', 1, 'completed', 0, 3, ?, ?, ?, ?, ?, ?)`,
		row.nzbPath, row.metadata, row.storagePath, row.completedAt, row.indexer, row.contentIdentity, row.fileSize)
	require.NoError(t, err)
}

func (s *expiredPlayServer) play(t *testing.T, query string) *http.Response {
	t.Helper()
	resp, err := s.app.Test(httptest.NewRequest(http.MethodGet, "/stremio/"+s.key+"/play?"+query, nil), -1)
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// expiredPlayFixture holds two imported releases that sanitize to the same
// title but serve different files.
type expiredPlayFixture struct {
	*expiredPlayServer
	candA stremioPlayCandidate
	candB stremioPlayCandidate
	pathA string
	pathB string
}

func newExpiredPlayFixture(t *testing.T) *expiredPlayFixture {
	t.Helper()

	s := newExpiredPlayServer(t)

	candA := stremioPlayCandidate{
		Title:       expiredPlayTitle,
		SafeTitle:   sanitizeFilename(expiredPlayTitle),
		DownloadURL: "https://indexer.example/api?t=get&id=release-a",
		Indexer:     "Indexer",
		Source:      "prowlarr",
	}
	candB := candA
	candB.DownloadURL = "https://indexer.example/api?t=get&id=release-b"
	require.NotEqual(t, stremioReleaseKey(candA), stremioReleaseKey(candB))

	insertImported := func(cand stremioPlayCandidate, storagePath string) {
		metadataJSON, err := encodeStremioQueueMetadata(stremioQueueMetadata{
			ContentKey: "movie:tt123:0:0",
			ReleaseKey: stremioReleaseKey(cand),
			IMDbID:     "tt123",
			Type:       "movie",
		})
		require.NoError(t, err)
		s.insertCompleted(t, expiredPlayRow{
			nzbPath:     "/config/.nzbs/Movies/" + stremioPlayNzbFilename(cand),
			storagePath: storagePath,
			metadata:    metadataJSON,
			completedAt: time.Now(),
		})
	}
	pathA := "/storage/release-a/" + candA.SafeTitle + ".mkv"
	pathB := "/storage/release-b/" + candB.SafeTitle + ".mkv"
	insertImported(candA, pathA)
	insertImported(candB, pathB)

	return &expiredPlayFixture{
		expiredPlayServer: s,
		candA:             candA,
		candB:             candB,
		pathA:             pathA,
		pathB:             pathB,
	}
}

// An expired play link that still carries the NZB URL keeps its release
// identity: it must resolve to that release's imported bytes, never to another
// release that sanitizes to the same title.
func TestStremioPlayExpiredTokenWithURLKeepsReleaseIdentity(t *testing.T) {
	f := newExpiredPlayFixture(t)

	releaseQuery := "release=expired0123456789&title=" + url.QueryEscape(f.candB.SafeTitle) +
		"&type=movie&id=tt123&indexer=Indexer&source=prowlarr" +
		"&url=" + url.QueryEscape(f.candB.DownloadURL)
	resp := f.play(t, releaseQuery)
	require.Equal(t, http.StatusFound, resp.StatusCode, "a recovered link carrying its NZB URL must play")
	location, err := url.Parse(resp.Header.Get("Location"))
	require.NoError(t, err)
	require.Equal(t, "/api/files/stream", location.Path)
	require.Equal(t, f.pathB, location.Query().Get("path"),
		"the recovered link must play the release it names, not the same-titled one")

	// The same link naming a release this server has no imported copy of must
	// not fall back to either same-titled cached file. No importer is wired
	// here, so queueing it fails closed with 503.
	unknown := f.candA
	unknown.DownloadURL = "https://indexer.example/api?t=get&id=release-c"
	resp = f.play(t, "release=expired0123456789&title="+url.QueryEscape(unknown.SafeTitle)+
		"&type=movie&id=tt123&indexer=Indexer&source=prowlarr&url="+url.QueryEscape(unknown.DownloadURL))
	require.NotEqual(t, http.StatusFound, resp.StatusCode,
		"an unknown release must not redirect to a same-titled cached file")
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
}

// A link that carries its NZB URL names one exact release. Two same-titled
// completed rows hold other releases -- even when their own content identities
// agree -- so the link must fetch its release instead of being served either
// row's bytes.
func TestStremioPlayExplicitLinkServesOnlyItsOwnRelease(t *testing.T) {
	s := newExpiredPlayServer(t)
	title := sanitizeFilename(expiredPlayTitle)

	rowFor := func(suffix, guid string) expiredPlayRow {
		cand := stremioPlayCandidate{
			Title:       expiredPlayTitle,
			SafeTitle:   title,
			DownloadURL: "https://indexer.example/other-" + suffix + ".nzb",
			Indexer:     "Indexer",
			Source:      "prowlarr",
			GUID:        guid,
		}
		metadataJSON, err := encodeStremioQueueMetadata(stremioQueueMetadata{
			ContentKey:   "movie:tt123:0:0",
			ReleaseKey:   stremioReleaseKey(cand),
			ReleaseToken: stremioReleaseToken(cand),
			IMDbID:       "tt123",
			Type:         "movie",
		})
		require.NoError(t, err)
		identity := "shared-identity"
		return expiredPlayRow{
			nzbPath:         "/config/.nzbs/Movies/" + title + "-" + suffix + ".nzb",
			storagePath:     "/storage/" + suffix + "/" + title + ".mkv",
			metadata:        metadataJSON,
			contentIdentity: &identity,
			completedAt:     time.Now(),
		}
	}
	first, second := rowFor("one", "guid-one"), rowFor("two", "guid-two")
	require.NotEqual(t, *first.metadata, *second.metadata,
		"the two completed rows must name distinct releases")
	s.insertCompleted(t, first)
	s.insertCompleted(t, second)

	third := stremioPlayCandidate{
		Title:       expiredPlayTitle,
		SafeTitle:   title,
		DownloadURL: "https://indexer.example/third.nzb",
		Indexer:     "Indexer",
		Source:      "prowlarr",
		GUID:        "guid-three",
	}
	resp := s.play(t, "release=expired0123456789&title="+url.QueryEscape(title)+
		"&type=movie&id=tt123&indexer=Indexer&source=prowlarr&url="+url.QueryEscape(third.DownloadURL))
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode,
		"a third release must be fetched, not served from a same-titled row")
	require.Empty(t, resp.Header.Get("Location"))
	require.True(t, s.server.stremioFailures.Has(third.SafeTitle, time.Hour),
		"the explicit link must reach the fetch path")
}

// Upstream's TestStremioPlayExpiredTokenWithoutURLDoesNotServeTitleMatch
// asserted the stricter rule that a name-only recovery must always search. A
// completed import of that exact release is safe to serve, but a name that
// matches more than one row is ambiguous: only one shared content identity makes
// its newest row a deterministic answer, so every other ambiguity searches
// again instead of guessing.
func TestStremioPlayExpiredTokenWithoutURLSelectsOneCompletedRelease(t *testing.T) {
	const requestIndexer = "Indexer"

	now := time.Now()
	strPtr := func(value string) *string { return &value }
	storagePath := func(suffix string) string {
		return "/storage/release-" + suffix + "/" + sanitizeFilename(expiredPlayTitle) + ".mkv"
	}
	row := func(suffix string, completedAt time.Time, identity, indexer string) expiredPlayRow {
		result := expiredPlayRow{
			nzbPath:     fmt.Sprintf("/config/.nzbs/Movies/%s-%s.nzb", sanitizeFilename(expiredPlayTitle), suffix),
			storagePath: storagePath(suffix),
			completedAt: completedAt,
		}
		if identity != "" {
			result.contentIdentity = strPtr(identity)
		}
		if indexer != "" {
			result.indexer = strPtr(indexer)
		}
		return result
	}

	tests := []struct {
		name           string
		requestTitle   string
		requestIndexer string
		rows           []expiredPlayRow
		wantServed     string
	}{
		{
			name:           "no completed row searches",
			requestIndexer: requestIndexer,
		},
		{
			name:           "one completed row is served",
			requestIndexer: requestIndexer,
			rows:           []expiredPlayRow{row("only", now, "identity-1", requestIndexer)},
			wantServed:     storagePath("only"),
		},
		{
			// Rows written before the stable token existed name every path
			// basename "<title>-<url-hash>"; the recovered title does not carry
			// that hash. The importer suffix is normalised away, so the row is
			// still the one release the play link names.
			name:           "legacy row with the importer url hash in its basenames is served",
			requestIndexer: requestIndexer,
			rows: []expiredPlayRow{{
				nzbPath:         "/config/.nzbs/Movies/" + sanitizeFilename(expiredPlayTitle) + "-71ceade2e434b5dd.nzb",
				storagePath:     "/complete/" + sanitizeFilename(expiredPlayTitle) + "-71ceade2e434b5dd/" + sanitizeFilename(expiredPlayTitle) + "-71ceade2e434b5dd.mkv",
				completedAt:     now,
				contentIdentity: strPtr("identity-1"),
				indexer:         strPtr(requestIndexer),
			}},
			wantServed: "/complete/" + sanitizeFilename(expiredPlayTitle) + "-71ceade2e434b5dd/" + sanitizeFilename(expiredPlayTitle) + "-71ceade2e434b5dd.mkv",
		},
		{
			name:           "newest row with one shared identity is served",
			requestIndexer: requestIndexer,
			rows: []expiredPlayRow{
				row("old", now.Add(-2*time.Hour), "identity-1", requestIndexer),
				row("newest", now.Add(-1*time.Hour), "identity-1", requestIndexer),
				row("middle", now.Add(-90*time.Minute), "identity-1", requestIndexer),
			},
			wantServed: storagePath("newest"),
		},
		{
			name:           "rows with different identities search",
			requestIndexer: requestIndexer,
			rows: []expiredPlayRow{
				row("first", now.Add(-2*time.Hour), "identity-1", requestIndexer),
				row("second", now.Add(-1*time.Hour), "identity-2", requestIndexer),
			},
		},
		{
			name:           "rows without identity search",
			requestIndexer: requestIndexer,
			rows: []expiredPlayRow{
				row("first", now.Add(-2*time.Hour), "", requestIndexer),
				row("second", now.Add(-1*time.Hour), "", requestIndexer),
			},
		},
		{
			name:           "a different indexer searches",
			requestIndexer: requestIndexer,
			rows:           []expiredPlayRow{row("other-indexer", now, "identity-1", "OtherIndexer")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newExpiredPlayServer(t)
			for _, importRow := range tt.rows {
				s.insertCompleted(t, importRow)
			}

			title := tt.requestTitle
			if title == "" {
				title = sanitizeFilename(expiredPlayTitle)
			}
			query := "release=expired0123456789&title=" + url.QueryEscape(title) +
				"&type=movie&id=tt123&source=prowlarr"
			if tt.requestIndexer != "" {
				query += "&indexer=" + url.QueryEscape(tt.requestIndexer)
			}
			resp := s.play(t, query)

			if tt.wantServed == "" {
				require.NotEqual(t, http.StatusFound, resp.StatusCode,
					"an unknown or ambiguous release name must search instead of serving a row")
				require.Empty(t, resp.Header.Get("Location"),
					"no redirect may be issued for an unresolved release")
				require.Positive(t, s.searches.Load(), "the recovery must search again")
				return
			}

			require.Equal(t, http.StatusFound, resp.StatusCode,
				"a completed release the request identifies must be served")
			location, err := url.Parse(resp.Header.Get("Location"))
			require.NoError(t, err)
			require.Equal(t, "/api/files/stream", location.Path)
			require.Equal(t, tt.wantServed, location.Query().Get("path"),
				"the completed release is served from storage, not searched again")
			assert.Zero(t, s.searches.Load(), "a resolved completed release must not search")
		})
	}
}

// A play link saved before a restart still carries its stable release token.
// Recovery must compare that token with the stored release_token before falling
// back to the release name: the in-memory reference is gone, and a legacy row's
// hashed basenames cannot match the title. A token minted by the old random
// scheme is not stable and falls through to the name rule instead.
func TestStremioPlayRecoveredTokenSurvivesRestart(t *testing.T) {
	s := newExpiredPlayServer(t)

	cand := stremioPlayCandidate{
		Title:       expiredPlayTitle,
		SafeTitle:   sanitizeFilename(expiredPlayTitle),
		DownloadURL: "https://indexer.example/api?t=get&id=release-restart",
		Indexer:     "Indexer",
		Source:      "prowlarr",
		GUID:        "release-restart-guid",
	}
	token := stremioReleaseToken(cand)
	require.True(t, strings.HasPrefix(token, "r2-"))

	// The row was imported under the same release, but its URL-derived release
	// key is stale and its basenames carry the importer's url hash.
	metadataJSON, err := encodeStremioQueueMetadata(stremioQueueMetadata{
		ContentKey:   "movie:tt123:0:0",
		ReleaseKey:   "stale-url-derived-key",
		ReleaseToken: token,
		IMDbID:       "tt123",
		Type:         "movie",
	})
	require.NoError(t, err)
	storage := "/complete/" + cand.SafeTitle + "-71ceade2e434b5dd/" + cand.SafeTitle + "-71ceade2e434b5dd.mkv"
	s.insertCompleted(t, expiredPlayRow{
		nzbPath:     "/config/.nzbs/Movies/" + cand.SafeTitle + "-71ceade2e434b5dd.nzb",
		storagePath: storage,
		metadata:    metadataJSON,
		completedAt: time.Now(),
	})

	// No title and no url: only the saved token can name the release. This is
	// exactly the state after an Altmount restart, when stremioReleaseRefs is
	// empty and the link's token is no longer resolvable in memory.
	resp := s.play(t, "release="+url.QueryEscape(token)+"&type=movie&id=tt123")
	require.Equal(t, http.StatusFound, resp.StatusCode,
		"a saved stable token must find its completed release after a restart")
	location, err := url.Parse(resp.Header.Get("Location"))
	require.NoError(t, err)
	require.Equal(t, "/api/files/stream", location.Path)
	require.Equal(t, storage, location.Query().Get("path"))
	assert.Zero(t, s.searches.Load(), "the recovered release must not be searched or fetched again")
}

// A short hex run that belongs to the release name, or a suffix the importer
// did not append, stays part of the name. Only the importer's trailing
// "-<url-hash>" is removed.
func TestNormalizeReleaseNameForMatchingSuffix(t *testing.T) {
	title := normalizeTitleForMatching(expiredPlayTitle)
	year := normalizeTitleForMatching("Blade.Runner.2049")

	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "importer hash on an nzb basename is removed",
			in:   "/complete/" + expiredPlayTitle + "-71ceade2e434b5dd.nzb",
			want: title,
		},
		{
			name: "importer hash on a media basename is removed",
			in:   "/complete/" + expiredPlayTitle + "-71ceade2e434b5dd/" + expiredPlayTitle + "-71ceade2e434b5dd.mkv",
			want: title,
		},
		{
			name: "a year before the importer hash is kept",
			in:   "/complete/Blade.Runner.2049-71ceade2e434b5dd.mkv",
			want: year,
		},
		{
			name: "a short hex run is part of the release name",
			in:   "/complete/Film-2024.mkv",
			want: normalizeTitleForMatching("Film-2024"),
		},
		{
			name: "an eight-hex release tag is part of the release name",
			in:   "/complete/Film-DEADBEEF.mkv",
			want: normalizeTitleForMatching("Film-DEADBEEF"),
		},
		{
			name: "importer hash before an extension outside the known list is removed",
			in:   "/complete/" + expiredPlayTitle + "-71ceade2e434b5dd.ts",
			want: title,
		},
		{
			name: "an underscore suffix is not the importer's",
			in:   "/complete/" + expiredPlayTitle + "_71ceade2e434b5dd.mkv",
			want: normalizeTitleForMatching(expiredPlayTitle + "_71ceade2e434b5dd"),
		},
		{
			name: "a suffix away from the end is not stripped",
			in:   "/complete/Film-71ceade2e434b5dd-Extended.mkv",
			want: normalizeTitleForMatching("Film-71ceade2e434b5dd-Extended"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, normalizeReleaseNameForMatching(tt.in))
		})
	}
}

// A live play token names the release even when the URL-derived release key
// stored on its queue rows no longer matches. Before fetching the NZB again,
// /play must serve a row that records the release's key or its stable token.
// A row that only shares the title cannot identify the release, so it fetches
// instead of standing in for the release the link names.
func TestStremioPlayLiveTokenFallsBackBeforeFetch(t *testing.T) {
	const requestIndexer = "Indexer"

	now := time.Now()
	strPtr := func(value string) *string { return &value }
	title := sanitizeFilename(expiredPlayTitle)
	cand := stremioPlayCandidate{
		Title:       expiredPlayTitle,
		SafeTitle:   title,
		DownloadURL: "https://indexer.example/api?t=get&id=release-live",
		Indexer:     requestIndexer,
		Source:      "prowlarr",
		GUID:        "release-live-guid",
		Size:        int64(9_390_000_000),
	}
	stableToken := stremioReleaseToken(cand)
	other := cand
	other.DownloadURL = "https://indexer.example/api?t=get&id=release-old"
	staleKey := stremioReleaseKey(other)

	storagePath := func(suffix string) string {
		return "/storage/" + suffix + "/" + title + ".mkv"
	}
	// Every row keeps the stale release key, so only its stable token or a
	// refreshed key can identify it as the release the link names.
	row := func(suffix, releaseKey, releaseToken string) expiredPlayRow {
		metadataJSON, err := encodeStremioQueueMetadata(stremioQueueMetadata{
			ContentKey:   "movie:tt123:0:0",
			ReleaseKey:   releaseKey,
			ReleaseToken: releaseToken,
			IMDbID:       "tt123",
			Type:         "movie",
		})
		require.NoError(t, err)
		return expiredPlayRow{
			nzbPath:     fmt.Sprintf("/config/.nzbs/Movies/%s-%s.nzb", title, suffix),
			storagePath: storagePath(suffix),
			metadata:    metadataJSON,
			indexer:     strPtr(requestIndexer),
			completedAt: now,
		}
	}
	// sameName is a same-titled row verified only by content identity, which an
	// explicit link must never accept as evidence.
	sameName := func(suffix string) expiredPlayRow {
		result := row(suffix, staleKey, "")
		result.contentIdentity = strPtr("identity-1")
		return result
	}

	tests := []struct {
		name       string
		rows       []expiredPlayRow
		wantServed string
	}{
		{
			name:       "stable token hit serves without fetching",
			rows:       []expiredPlayRow{row("token", staleKey, stableToken)},
			wantServed: storagePath("token"),
		},
		{
			name:       "release key hit serves without fetching",
			rows:       []expiredPlayRow{row("key", stremioReleaseKey(cand), "")},
			wantServed: storagePath("key"),
		},
		{
			name: "a same-titled row without key or token fetches",
			rows: []expiredPlayRow{sameName("named")},
		},
		{
			// Two rows that agree on identity still hold other releases: the
			// link names a third one, so neither may be served.
			name: "same-titled rows with one identity still fetch",
			rows: []expiredPlayRow{sameName("first"), sameName("second")},
		},
		{
			name: "a genuinely new release fetches",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newExpiredPlayServer(t)
			for _, importRow := range tt.rows {
				s.insertCompleted(t, importRow)
			}

			token, err := s.server.storeStremioReleaseRef(cand)
			require.NoError(t, err)
			resp := s.play(t, "release="+url.QueryEscape(token)+"&type=movie&id=tt123")

			if tt.wantServed == "" {
				require.NotEqual(t, http.StatusFound, resp.StatusCode,
					"a release the request cannot verify must fetch instead of serving a row")
				require.Empty(t, resp.Header.Get("Location"),
					"no redirect may be issued for an unresolved release")
				// No importer is wired here, so the fallback to the fetch path
				// fails closed after recording the attempt.
				require.True(t, s.server.stremioFailures.Has(cand.SafeTitle, time.Hour),
					"the miss must reach the NZB fetch path")
				return
			}

			require.Equal(t, http.StatusFound, resp.StatusCode,
				"a completed release the live token names must be served")
			location, err := url.Parse(resp.Header.Get("Location"))
			require.NoError(t, err)
			require.Equal(t, "/api/files/stream", location.Path)
			require.Equal(t, tt.wantServed, location.Query().Get("path"),
				"the completed release is served from storage, not fetched again")
			assert.Zero(t, s.searches.Load(), "a resolved completed release must not fetch")
		})
	}
}

// A link recovered from its release name alone has no release identity, so the
// name plus content identity is the strongest evidence available. Size can only
// corroborate that match, and only between like-for-like values: a completed
// NZB row records its encoded payload size, not the indexer's release size, so
// that difference must never reject the row.
func TestStremioSelectRecoveredReleaseSizeEvidence(t *testing.T) {
	now := time.Now()
	title := sanitizeFilename(expiredPlayTitle)
	norm := normalizeTitleForMatching(title)
	const listingSize = int64(9_000_000_000)
	identity := "identity-1"

	withIndexerSize := func(item *database.ImportQueueItem, size int64) *database.ImportQueueItem {
		encoded, err := encodeStremioQueueMetadata(stremioQueueMetadata{
			ContentKey:  "movie:tt123:0:0",
			IndexerSize: size,
		})
		require.NoError(t, err)
		item.Metadata = encoded
		return item
	}
	row := func(suffix string) *database.ImportQueueItem {
		item := cachedItem("/config/.nzbs/Movies/"+title+"-"+suffix+".nzb",
			"/storage/"+suffix+"/"+title+".mkv", timePtr(now))
		item.ContentIdentity = &identity
		return item
	}

	payloadSize := int64(8_500_000_000)
	payloadRow := row("payload-size")
	payloadRow.FileSize = &payloadSize

	matching := withIndexerSize(row("matching"), listingSize)
	mismatching := withIndexerSize(row("mismatching"), payloadSize)
	newerMismatch := withIndexerSize(row("newer-mismatch"), payloadSize)
	newerMismatch.CompletedAt = timePtr(now.Add(time.Hour))

	tests := []struct {
		name string
		rows []*database.ImportQueueItem
		want *database.ImportQueueItem
	}{
		{
			name: "a matching indexer size confirms the row",
			rows: []*database.ImportQueueItem{matching},
			want: matching,
		},
		{
			name: "an indexer size that disagrees rejects the row",
			rows: []*database.ImportQueueItem{mismatching},
		},
		{
			name: "an NZB payload size is not comparable and does not reject",
			rows: []*database.ImportQueueItem{payloadRow},
			want: payloadRow,
		},
		{
			name: "a matching indexer size breaks the identity tie",
			rows: []*database.ImportQueueItem{newerMismatch, matching},
			want: matching,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := stremioSelectRecoveredRelease(tt.rows, norm, "", listingSize, 24)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestStremioSelectRecoveredReleaseBackfilledPairAgrees covers the mixed-scheme
// pair: before backfill one row carries a bare v1 digest and the other a v2
// identity, so the pair is ambiguous and the resume searches. Once the backfill
// gives both the same v2 identity, the newest row is served without a search.
func TestStremioSelectRecoveredReleaseBackfilledPairAgrees(t *testing.T) {
	now := time.Now()
	title := sanitizeFilename(expiredPlayTitle)
	norm := normalizeTitleForMatching(title)

	row := func(suffix string, completedAt time.Time, identity string) *database.ImportQueueItem {
		item := cachedItem(
			"/config/.nzbs/Movies/"+title+"-"+suffix+".nzb",
			"/storage/"+suffix+"/"+title+".mkv",
			timePtr(completedAt))
		item.ContentIdentity = &identity
		return item
	}

	legacy := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	current := "v2:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	older := row("aaaaaaaaaaaaaaaa", now.Add(-2*time.Hour), legacy)
	newer := row("bbbbbbbbbbbbbbbb", now.Add(-time.Hour), current)

	require.Nil(t,
		stremioSelectRecoveredRelease([]*database.ImportQueueItem{older, newer}, norm, "", 0, 24),
		"a mixed v1/v2 pair must stay ambiguous rather than guess")

	// This is what the bounded backfill writes: both rows now carry the same v2
	// identity for the release.
	older.ContentIdentity = &current
	got := stremioSelectRecoveredRelease([]*database.ImportQueueItem{older, newer}, norm, "", 0, 24)
	require.Same(t, newer, got, "after backfill the newest row is served without a search")
}

// TestStremioSelectRecoveredReleaseKeepsEightHexReleaseTag guards the matching
// hash window: "-DEADBEEF" is a release tag, not the importer's 16-lowercase-hex
// suffix. Stripping it would let a play link for "Film-DEADBEEF" resolve to the
// bytes of the different release named "Film".
func TestStremioSelectRecoveredReleaseKeepsEightHexReleaseTag(t *testing.T) {
	now := time.Now()
	identity := "v2:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	film := cachedItem("/config/.nzbs/Movies/Film.nzb", "/storage/film/Film.mkv", timePtr(now))
	film.ContentIdentity = &identity

	require.Same(t, film,
		stremioSelectRecoveredRelease([]*database.ImportQueueItem{film},
			normalizeReleaseNameForMatching("Film"), "", 0, 24),
		"the plain title still matches its own row")

	require.Nil(t,
		stremioSelectRecoveredRelease([]*database.ImportQueueItem{film},
			normalizeReleaseNameForMatching("Film-DEADBEEF"), "", 0, 24),
		"an eight-hex release tag must not be stripped into another release's name")
}
