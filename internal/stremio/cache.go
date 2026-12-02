package stremio

import (
	"slices"
	"sync"
	"time"
)

// listingCacheMaxEntries bounds the cache so a long-running server cannot grow
// it without limit when clients request many distinct titles.
const listingCacheMaxEntries = 1000

// listingCacheEntry is one successful listing and when it was stored.
type listingCacheEntry struct {
	releases []ScoredRelease
	storedAt time.Time
}

// ListingCache holds successful indexer listings for a short TTL. Failures and
// empty listings are never stored: a failed search must be retried, and "no
// releases" is cheap to re-check.
//
// The TTL is supplied per lookup rather than fixed at construction so a config
// change takes effect immediately for entries already in the cache.
type ListingCache struct {
	mu      sync.Mutex
	entries map[string]listingCacheEntry
	now     func() time.Time
}

// NewListingCache creates an empty process-local listing cache.
func NewListingCache() *ListingCache {
	return newListingCache(time.Now)
}

func newListingCache(now func() time.Time) *ListingCache {
	return &ListingCache{
		entries: make(map[string]listingCacheEntry),
		now:     now,
	}
}

// Get returns a copy of the listing stored under key when it is younger than
// ttl. A non-positive ttl disables the cache.
func (c *ListingCache) Get(key string, ttl time.Duration) ([]ScoredRelease, bool) {
	if c == nil || key == "" || ttl <= 0 {
		return nil, false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	if !c.now().Before(entry.storedAt.Add(ttl)) {
		delete(c.entries, key)
		return nil, false
	}
	return slices.Clone(entry.releases), true
}

// Put stores a non-empty listing under key. Empty listings are ignored.
func (c *ListingCache) Put(key string, releases []ScoredRelease) {
	if c == nil || key == "" || len(releases) == 0 {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if _, exists := c.entries[key]; !exists && len(c.entries) >= listingCacheMaxEntries {
		c.evictOldestLocked()
	}
	c.entries[key] = listingCacheEntry{
		releases: slices.Clone(releases),
		storedAt: c.now(),
	}
}

// evictOldestLocked drops the least recently stored entry. The caller holds mu.
func (c *ListingCache) evictOldestLocked() {
	var (
		oldestKey string
		oldest    time.Time
	)
	for key, entry := range c.entries {
		if oldestKey == "" || entry.storedAt.Before(oldest) {
			oldestKey = key
			oldest = entry.storedAt
		}
	}
	if oldestKey != "" {
		delete(c.entries, oldestKey)
	}
}
