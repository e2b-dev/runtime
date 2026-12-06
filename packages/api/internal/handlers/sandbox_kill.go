package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"

	db "github.com/e2b-dev/infra/packages/api/internal/db/readmodel"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func (a *APIStore) deleteSnapshot(ctx context.Context, sandboxID string, teamID uuid.UUID) error {
	snapshot, err := a.throttledGetSnapshotBuilds(ctx, teamID, sandboxID)
	if err != nil {
		return err
	}

	aliasKeys, dbErr := a.softDeleteTemplate(ctx, teamID, snapshot.TemplateID)
	if dbErr != nil {
		return fmt.Errorf("error deleting template from db: %w", dbErr)
	}

	a.invalidateDeletedSnapshot(ctx, sandboxID, snapshot.TemplateID, aliasKeys)

	// A snapshot is backed by its own template, so deleting it soft-deletes that
	// template above. Clean up the storage artifacts of builds now exclusively
	// owned by it, reusing the same reachability-guarded, best-effort cleanup as
	// template deletion. The guard is what makes this safe in the base-deleted
	// direction: the snapshot's build reaches its base template's layers through
	// its header closure, so if some OTHER live build also reaches a base layer
	// that is now DB-exclusive to this snapshot-template, the guard keeps it.
	// Background + bounded: never affects the delete result. teamID scopes the
	// live-root set the guard consults.
	a.startTemplateArtifactCleanup(ctx, teamID, snapshot.TemplateID)

	return nil
}

func (a *APIStore) invalidateDeletedSnapshot(ctx context.Context, sandboxID, templateID string, aliasKeys []string) {
	a.templateCache.InvalidateAllTags(context.WithoutCancel(ctx), templateID)
	a.templateCache.InvalidateAliasesByTemplateID(context.WithoutCancel(ctx), templateID, aliasKeys)
	a.snapshotCache.Invalidate(context.WithoutCancel(ctx), sandboxID)
}

func (a *APIStore) DeleteSandboxesSandboxID(
	c *gin.Context,
	sandboxID string,
) {
	ctx := c.Request.Context()

	var err error
	sandboxID, err = utils.ShortID(sandboxID)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, "Invalid sandbox ID")

		return
	}

	teamID := auth.MustGetTeamID(c)

	telemetry.SetAttributes(ctx,
		telemetry.WithSandboxID(sandboxID),
		telemetry.WithTeamID(teamID.String()),
	)

	telemetry.ReportEvent(ctx, "killing sandbox")

	claimID, killedOrRemoved, err := a.orchestrator.KillAndClaim(ctx, teamID, sandboxID, sandbox.RemoveOpts{
		WaitForLifecycleHold: true,
		Action:               sandbox.StateActionKill,
		Reason:               sandbox.KillReasonRequest,
	})
	switch {
	case err == nil:
	case errors.Is(err, orchestrator.ErrSandboxStillResuming):
		logger.L().Info(ctx, "Refusing to delete sandbox: it is still resuming", logger.WithSandboxID(sandboxID), zap.Error(err))
		a.sendAPIStoreError(c, http.StatusConflict, fmt.Sprintf("Sandbox %s is still resuming; retry the delete", sandboxID))

		return
	case errors.Is(err, orchestrator.ErrSandboxLifecycleHeld), errors.Is(err, sandbox.ErrLockLost):
		a.sendAPIStoreError(c, http.StatusConflict, utils.SandboxLifecycleHeldMsg(sandboxID))

		return
	case errors.Is(err, orchestrator.ErrSandboxOperationFailed):
		a.sendAPIStoreError(c, http.StatusInternalServerError, fmt.Sprintf("Error killing sandbox: %s", err))

		return
	default:
		telemetry.ReportError(ctx, "error killing sandbox", err)
		a.sendAPIStoreError(c, http.StatusInternalServerError, fmt.Sprintf("Error killing sandbox: %s", err))

		return
	}

	deleteCtx, cancel := context.WithTimeout(ctx, orchestrator.SnapshotDeleteTimeout)
	deleteSnapshotErr := a.deleteSnapshot(deleteCtx, sandboxID, teamID)
	cancel()
	switch {
	case errors.Is(deleteSnapshotErr, db.ErrSnapshotNotFound):
		// no snapshot found, nothing to do
	case deleteSnapshotErr != nil:
		// The snapshot survived, so let resumes through again.
		a.orchestrator.ReleaseKillClaim(context.WithoutCancel(ctx), teamID, sandboxID, claimID)
		telemetry.ReportError(ctx, "error deleting sandbox", deleteSnapshotErr)
		a.sendAPIStoreError(c, http.StatusInternalServerError, fmt.Sprintf("Error deleting sandbox: %s", deleteSnapshotErr))

		return
	default:
		killedOrRemoved = true
	}

	if killedOrRemoved {
		c.Status(http.StatusNoContent)
	} else {
		logger.L().Debug(ctx, "Sandbox not found for deletion", logger.WithSandboxID(sandboxID))
		a.sendAPIStoreError(c, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	}
}

// throttledGetSnapshotBuilds runs GetSnapshotBuilds gated by the snapshot build query semaphore.
func (a *APIStore) throttledGetSnapshotBuilds(ctx context.Context, teamID uuid.UUID, sandboxID string) (db.SnapshotBuilds, error) {
	if err := a.snapshotBuildQuerySem.Acquire(ctx, 1); err != nil {
		return db.SnapshotBuilds{}, err
	}
	defer a.snapshotBuildQuerySem.Release(1)

	return db.GetSnapshotBuilds(ctx, a.sqlcDB, teamID, sandboxID)
}
