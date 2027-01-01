package api

import (
	"context"
	"strings"
	"time"

	"github.com/kipsilabs/altmount/internal/config"
)

// movieTitleAliases prefers operator-provided aliases for this exact IMDb ID,
// then tries the configured Radarr catalog within a short time budget.
func (s *Server) movieTitleAliases(ctx context.Context, cfg *config.Config, imdbID string) []string {
	names := cfg.Stremio.MovieTitleAliases[imdbID]
	fromRadarr := len(names) == 0 && s.arrsService != nil && imdbID != ""
	if fromRadarr {
		if cached, ok := s.stremioMovieAliases.get(imdbID); ok {
			return cached
		}
		lookupCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
		defer cancel()
		names = s.arrsService.MovieTitleAliases(lookupCtx, imdbID)
	}
	const maxAliases = 32
	seen := make(map[string]bool)
	var aliases []string
	for _, name := range names {
		name = strings.TrimSpace(name)
		key := strings.ToLower(name)
		if name == "" || seen[key] {
			continue
		}
		seen[key] = true
		aliases = append(aliases, name)
		if len(aliases) == maxAliases {
			break
		}
	}
	if fromRadarr && len(aliases) > 0 {
		s.stremioMovieAliases.put(imdbID, aliases)
	}
	return aliases
}
