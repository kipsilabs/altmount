package scanner

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/kipsilabs/altmount/internal/arrs/model"
	"golift.io/starr/sonarr"
)

// staleSonarrRepairTarget stops a repair whose episode file id is stale.
//
// The repair holds an episode file id from the webhook metadata stored at
// import, or from the cached episode-file list. Sonarr can give a file a new
// id (it drops the record as MissingFromDisk and imports the file again
// seconds later), and it gives a replacement a new id too. episodes must be a
// fresh read from Sonarr. When no episode is linked to heldID any more and a
// target episode is linked to another file, the repair cannot tell whether
// that file is the broken one under a new id or a healthy replacement, so it
// stops with ErrRepairTargetChanged: nothing is marked failed, deleted,
// searched or moved. The health worker keeps the metadata in place.
//
// Without this, the episode counted as healthy under the other id, the repair
// returned nil, and the health worker moved the metadata to the safety
// folder: a dead library link with no new search.
func staleSonarrRepairTarget(ctx context.Context, instanceName string, episodes []*sonarr.Episode, episodeIDs []int64, heldID int64, filePath string) error {
	if heldID <= 0 || anyEpisodeLinkedTo(episodes, heldID) {
		return nil
	}
	targets := make(map[int64]bool, len(episodeIDs))
	for _, id := range episodeIDs {
		targets[id] = true
	}
	var current []int64
	for _, ep := range episodes {
		if ep != nil && targets[ep.ID] && ep.EpisodeFileID > 0 && ep.EpisodeFileID != heldID {
			current = append(current, ep.EpisodeFileID)
		}
	}
	if len(current) == 0 {
		return nil
	}
	slog.WarnContext(ctx, "Sonarr no longer links the episode file this repair holds; stopping repair without fail, delete, search or move",
		"instance", instanceName,
		"held_episode_file_id", heldID,
		"current_episode_file_ids", current,
		"episode_ids", episodeIDs,
		"file_path", filePath)
	return fmt.Errorf("episode file %d is no longer linked in Sonarr (current %v): %w", heldID, current, model.ErrRepairTargetChanged)
}
