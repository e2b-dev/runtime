package outbox

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/riverqueue/river"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/outbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/sharedriver"
)

const evictAuthCacheAttemptTimeout = 2 * time.Minute

var errMissingProjectAuthCache = errors.New("project auth cache is not configured")

// ProjectAuthCache evicts cached auth entries for a deleted project, its
// deleted members, and its deleted API keys.
type ProjectAuthCache interface {
	TryInvalidateProjectAuthCache(ctx context.Context, teamID uuid.UUID, memberIDs []uuid.UUID, keyHashes []string) error
}

type evictDeletedProjectAuthCacheWorker struct {
	river.WorkerDefaults[outbox.EvictDeletedProjectAuthCache]

	cache ProjectAuthCache
	steps sharedriver.JobSteps
}

func (w *evictDeletedProjectAuthCacheWorker) Timeout(*river.Job[outbox.EvictDeletedProjectAuthCache]) time.Duration {
	return evictAuthCacheAttemptTimeout
}

func (w *evictDeletedProjectAuthCacheWorker) Work(ctx context.Context, job *river.Job[outbox.EvictDeletedProjectAuthCache]) error {
	if w.cache == nil {
		return errMissingProjectAuthCache
	}

	return w.steps.Step(ctx, "evict_deleted_project_auth_cache", func(ctx context.Context) error {
		return w.cache.TryInvalidateProjectAuthCache(ctx, job.Args.TeamID, job.Args.MemberIDs, job.Args.KeyHashes)
	})
}
