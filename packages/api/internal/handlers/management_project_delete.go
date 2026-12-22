package handlers

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/outbox"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/pkg/apikeys"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	projectDeletionReason           = "Project deletion"
	projectDeleteInlineEvictTimeout = 2 * time.Second
)

// ManagementDeleteProject soft-deletes a project and hands the teardown of its
// workloads to the outbox. Repeating it answers 204 again, repeats the cleanup,
// and enqueues another teardown, which is a no-op while one is still open.
func (a *APIStore) ManagementDeleteProject(c *gin.Context, projectID uuid.UUID) {
	ctx := c.Request.Context()
	attrs := []attribute.KeyValue{telemetry.WithTeamID(projectID.String())}
	telemetry.SetAttributes(ctx, attrs...)

	deletedAuth, err := a.deleteProject(ctx, projectID)
	if dberrors.IsNotFoundError(err) {
		telemetry.ReportErrorByCode(ctx, http.StatusNotFound, "delete project failed", err, attrs...)
		a.sendAPIStoreError(c, http.StatusNotFound, "Project not found")

		return
	}
	if err != nil {
		telemetry.ReportCriticalError(ctx, "delete project failed", err, attrs...)
		a.sendAPIStoreError(c, http.StatusInternalServerError, "Error deleting project")

		return
	}

	if a.projectAuthCache != nil {
		evictCtx, cancel := context.WithTimeout(ctx, projectDeleteInlineEvictTimeout)
		defer cancel()

		if err := a.projectAuthCache.TryInvalidateProjectAuthCache(evictCtx, projectID, deletedAuth.memberIDs, deletedAuth.keyHashes); err != nil {
			logger.L().Warn(ctx, "Failed to invalidate deleted project auth cache inline", zap.Error(err), logger.WithTeamID(projectID.String()))
		}
	}

	c.Status(http.StatusNoContent)
}

type deletedProjectAuth struct {
	keys      []queries.DeleteProjectAPIKeysRow
	keyHashes []string
	memberIDs []uuid.UUID
}

// deleteProject enqueues the teardown in the transaction that marks the project
// deleted, so the teardown runs exactly when the deletion commits. It returns
// the deleted API key hashes and member user IDs for auth cache eviction.
func (a *APIStore) deleteProject(ctx context.Context, projectID uuid.UUID) (deletedProjectAuth, error) {
	txDB, tx, err := a.sqlcDB.WithTx(ctx)
	if err != nil {
		return deletedProjectAuth{}, fmt.Errorf("begin project deletion: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if _, err := txDB.LockProjectForDeletion(ctx, projectID); err != nil {
		return deletedProjectAuth{}, fmt.Errorf("lock project: %w", err)
	}

	deletedAuth, err := softDeleteProject(ctx, txDB, projectID)
	if err != nil {
		return deletedProjectAuth{}, err
	}

	var producer apikeys.EventProducer
	if a.authDB != nil {
		producer = a.authDB.APIKeyEventProducer
	}
	if producer != nil {
		for _, key := range deletedAuth.keys {
			if err := producer(ctx, tx, apikeys.Change{ProjectID: projectID, KeyID: key.ID, Operation: apikeys.Revoked}); err != nil {
				return deletedProjectAuth{}, err
			}
		}
	}

	if _, err := a.riverClient.InsertTx(ctx, tx, outbox.TeardownTeamResources{TeamID: projectID}, nil); err != nil {
		return deletedProjectAuth{}, fmt.Errorf("enqueue team teardown: %w", err)
	}
	if _, err := a.riverClient.InsertTx(ctx, tx, outbox.EvictDeletedProjectAuthCache{
		TeamID:    projectID,
		MemberIDs: deletedAuth.memberIDs,
		KeyHashes: deletedAuth.keyHashes,
	}, nil); err != nil {
		return deletedProjectAuth{}, fmt.Errorf("enqueue auth cache eviction: %w", err)
	}
	if a.webhookManagement != nil {
		if _, err := a.riverClient.InsertTx(ctx, tx, outbox.RetireProjectWebhooks{ProjectID: projectID}, nil); err != nil {
			return deletedProjectAuth{}, fmt.Errorf("enqueue webhook retirement: %w", err)
		}
	}
	if a.trustBindings != nil {
		if _, err := a.riverClient.InsertTx(ctx, tx, outbox.DeleteProjectTrustBindings{ProjectID: projectID}, nil); err != nil {
			return deletedProjectAuth{}, fmt.Errorf("enqueue trust binding deletion: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return deletedProjectAuth{}, fmt.Errorf("commit project deletion: %w", err)
	}

	return deletedAuth, nil
}

// softDeleteProject keeps the team row, deletes its memberships and API keys,
// and soft-deletes its templates and snapshots the way a template deletion
// does. Every step is safe to repeat, so a retry also undoes what raced the
// first deletion: a membership, key or snapshot created since, or a block
// reason or cluster assignment written by a delivery.
func softDeleteProject(ctx context.Context, txDB *sqlcdb.Client, projectID uuid.UUID) (deletedProjectAuth, error) {
	if err := txDB.MarkProjectDeleted(ctx, queries.MarkProjectDeletedParams{
		ProjectID:     projectID,
		BlockedReason: projectDeletionReason,
	}); err != nil {
		return deletedProjectAuth{}, fmt.Errorf("mark project deleted: %w", err)
	}

	envIDs, err := txDB.SoftDeleteProjectEnvironments(ctx, projectID)
	if err != nil {
		return deletedProjectAuth{}, fmt.Errorf("soft delete environments: %w", err)
	}
	if len(envIDs) > 0 {
		if err := txDB.ReleaseEnvironmentsAliases(ctx, envIDs); err != nil {
			return deletedProjectAuth{}, fmt.Errorf("release environment aliases: %w", err)
		}
		if err := txDB.DeleteEnvironmentsActiveBuilds(ctx, envIDs); err != nil {
			return deletedProjectAuth{}, fmt.Errorf("delete environment active builds: %w", err)
		}
	}

	memberIDs, err := txDB.DeleteProjectMembers(ctx, projectID)
	if err != nil {
		return deletedProjectAuth{}, fmt.Errorf("delete members: %w", err)
	}

	deletedKeys, err := txDB.DeleteProjectAPIKeys(ctx, projectID)
	if err != nil {
		return deletedProjectAuth{}, fmt.Errorf("delete API keys: %w", err)
	}

	keyHashes := make([]string, 0, len(deletedKeys))
	for _, key := range deletedKeys {
		keyHashes = append(keyHashes, key.ApiKeyHash)
	}

	return deletedProjectAuth{
		keys:      deletedKeys,
		keyHashes: keyHashes,
		memberIDs: memberIDs,
	}, nil
}

// IsProjectDeleted reports whether a project has been deleted. Its team row
// remains, so the management writes check this before they apply.
func (a *APIStore) IsProjectDeleted(ctx context.Context, projectID uuid.UUID) (bool, error) {
	return a.sqlcDB.IsProjectDeleted(ctx, projectID)
}
