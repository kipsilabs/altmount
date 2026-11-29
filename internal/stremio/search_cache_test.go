package stremio

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newProwlarrTestCoordinator(t *testing.T, handler http.HandlerFunc, opts ...SearchOption) *SearchCoordinator {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	return NewSearchCoordinator(CoordinatorConfig{
		Provider:     "prowlarr",
		ProwlarrHost: server.URL,
		ProwlarrKey:  "test-key",
	}, server.Client(), opts...)
}

func singleReleaseIndexer(release string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[{"title":"` + release + `","downloadUrl":"https://indexer.example/release.nzb","protocol":"usenet"}]`))
	}
}

func TestSearchReportsProviderFailure(t *testing.T) {
	params := SearchParams{
		Type:      "movie",
		IMDBID:    "tt1234567",
		Title:     "Example Movie",
		TimeoutMS: 1000,
	}

	t.Run("HTTP error", func(t *testing.T) {
		sc := newProwlarrTestCoordinator(t, func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "indexer down", http.StatusInternalServerError)
		})

		res, err := sc.SearchInspect(context.Background(), params)
		require.ErrorIs(t, err, ErrIndexerSearchUnavailable)
		require.Nil(t, res)
	})

	t.Run("timeout", func(t *testing.T) {
		sc := newProwlarrTestCoordinator(t, func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-time.After(time.Second):
			}
			http.Error(w, "too late", http.StatusGatewayTimeout)
		})

		params := params
		params.TimeoutMS = 50
		res, err := sc.SearchInspect(context.Background(), params)
		require.ErrorIs(t, err, ErrIndexerSearchUnavailable)
		require.Nil(t, res)
	})

	t.Run("failed query with only filtered results", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.URL.Query().Get("query"), "ImdbId") {
				http.Error(w, "indexer down", http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"title":"Other.Movie.2024.1080p","downloadUrl":"https://indexer.example/release.nzb","protocol":"usenet"}]`))
		}))
		t.Cleanup(server.Close)

		sc := NewSearchCoordinator(CoordinatorConfig{
			Provider:     "prowlarr",
			ProwlarrHost: server.URL,
			ProwlarrKey:  "test-key",
			Scoring:      StreamScoringConfig{ExcludeKeywords: []string{"Other"}},
		}, server.Client())

		res, err := sc.SearchInspect(context.Background(), params)
		require.ErrorIs(t, err, ErrIndexerSearchUnavailable)
		require.Nil(t, res)
	})
}

func TestSearchReturnsEmptyWhenProvidersSucceed(t *testing.T) {
	sc := newProwlarrTestCoordinator(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[]`))
	})

	results, err := sc.Search(context.Background(), SearchParams{
		Type:      "movie",
		IMDBID:    "tt1234567",
		Title:     "Example Movie",
		TimeoutMS: 1000,
	})
	require.NoError(t, err)
	require.Empty(t, results)
}

func TestSearchCachesSuccessfulListing(t *testing.T) {
	var hits atomic.Int64
	handler := singleReleaseIndexer("Example.Movie.2024.1080p")
	sc := newProwlarrTestCoordinator(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		handler(w, r)
	}, WithListingCache(NewListingCache(), time.Minute))

	params := SearchParams{
		Type:      "movie",
		IMDBID:    "tt1234567",
		Title:     "Example Movie",
		TimeoutMS: 1000,
	}

	first, err := sc.Search(context.Background(), params)
	require.NoError(t, err)
	require.Len(t, first, 1)
	afterFirst := hits.Load()
	require.Positive(t, afterFirst)

	second, err := sc.Search(context.Background(), params)
	require.NoError(t, err)
	require.Equal(t, first, second)
	require.Equal(t, afterFirst, hits.Load(), "a cached listing must not search the indexer again")
}

func TestSearchDoesNotCacheFailure(t *testing.T) {
	var (
		fail atomic.Bool
		hits atomic.Int64
	)
	fail.Store(true)
	handler := singleReleaseIndexer("Example.Movie.2024.1080p")
	sc := newProwlarrTestCoordinator(t, func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if fail.Load() {
			http.Error(w, "indexer down", http.StatusInternalServerError)
			return
		}
		handler(w, r)
	}, WithListingCache(NewListingCache(), time.Minute))

	params := SearchParams{
		Type:      "movie",
		IMDBID:    "tt1234567",
		Title:     "Example Movie",
		TimeoutMS: 1000,
	}

	_, err := sc.Search(context.Background(), params)
	require.ErrorIs(t, err, ErrIndexerSearchUnavailable)
	afterFailure := hits.Load()
	require.Positive(t, afterFailure)

	fail.Store(false)
	results, err := sc.Search(context.Background(), params)
	require.NoError(t, err)
	require.Len(t, results, 1)
	require.Greater(t, hits.Load(), afterFailure, "a failed search must be retried, not served from cache")
}

func TestListingCacheExpiresEntries(t *testing.T) {
	now := time.Unix(1000, 0)
	cache := newListingCache(func() time.Time { return now })

	cache.Put("listing", []ScoredRelease{{Score: 1}})
	got, ok := cache.Get("listing", 2*time.Minute)
	require.True(t, ok)
	require.Len(t, got, 1)

	now = now.Add(2 * time.Minute)
	_, ok = cache.Get("listing", 2*time.Minute)
	require.False(t, ok, "an entry at the TTL boundary is expired")

	cache.Put("empty", nil)
	_, ok = cache.Get("empty", 2*time.Minute)
	require.False(t, ok, "empty listings are never cached")
}
