package outbox

import (
	"github.com/google/uuid"
	"github.com/riverqueue/river"

	"github.com/e2b-dev/infra/packages/shared/pkg/sharedriver"
)

const ProjectAuthEvictionQueue = "project_auth_eviction"

// EvictDeletedProjectAuthCache evicts cached auth entries for a deleted
// project, its deleted members, and its deleted API keys.
type EvictDeletedProjectAuthCache struct {
	TeamID    uuid.UUID   `json:"team_id"`
	MemberIDs []uuid.UUID `json:"member_ids,omitempty"`
	KeyHashes []string    `json:"key_hashes,omitempty"`
}

func (EvictDeletedProjectAuthCache) Kind() string { return "evict_deleted_project_auth_cache" }

func (EvictDeletedProjectAuthCache) InsertOpts() river.InsertOpts {
	return river.InsertOpts{
		Queue:       ProjectAuthEvictionQueue,
		Priority:    sharedriver.PriorityHigh,
		MaxAttempts: 100,
	}
}
