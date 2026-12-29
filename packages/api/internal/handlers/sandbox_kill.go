package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func (a *APIStore) deleteSnapshot(ctx context.Context, sandboxID string, teamID uuid.UUID) error {
	if err := a.snapshotDeleteSem.Acquire(ctx, 1); err != nil {
		return err
	}
	templateID, aliasKeys, err := a.softDeleteEnv(ctx, func(txDB *sqlcdb.Client) (string, error) {
		return txDB.SoftDeleteSnapshot(ctx, queries.SoftDeleteSnapshotParams{
			TeamID:      teamID,
			SandboxID:   sandboxID,
			OnlyExpired: false,
		})
	})
	a.snapshotDeleteSem.Release(1)
	if err != nil {
		return fmt.Errorf("error deleting template from db: %w", err)
	}
	if templateID == "" {
		return snapshotcache.ErrSnapshotNotFound
	}

	a.invalidateDeletedSnapshot(ctx, sandboxID, templateID, aliasKeys)

	return nil
}

func (a *APIStore) invalidateDeletedSnapshot(ctx context.Context, sandboxID, templateID string, aliasKeys []string) {
	a.templateCache.InvalidateSnapshotTemplate(context.WithoutCancel(ctx), templateID)
	a.templateCache.InvalidateAliasesByTemplateID(context.WithoutCancel(ctx), templateID, aliasKeys)
	a.snapshotCache.Invalidate(context.WithoutCancel(ctx), sandboxID)
}

func (a *APIStore) DeleteSandboxesSandboxID(
	c *gin.Context,
	sandboxID string,
) {
	if apiErr := a.killSandbox(c.Request.Context(), auth.MustGetTeamID(c), sandboxID, c.ClientIP(), c.Request.UserAgent()); apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	c.Status(http.StatusNoContent)
}

// killSandbox kills the team's sandbox and deletes its snapshot, answering as
// DELETE /sandboxes/{sandboxID} does. A nil error means it was killed or
// removed.
func (a *APIStore) killSandbox(ctx context.Context, teamID uuid.UUID, sandboxID, requesterIP, userAgent string) *api.APIError {
	sandboxID, err := utils.ShortID(sandboxID)
	if err != nil {
		return &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid sandbox ID", Err: err}
	}

	telemetry.SetAttributes(ctx,
		telemetry.WithSandboxID(sandboxID),
		telemetry.WithTeamID(teamID.String()),
	)

	telemetry.ReportEvent(ctx, "killing sandbox")

	claimID, killedOrRemoved, err := a.orchestrator.KillAndClaim(ctx, teamID, sandboxID, sandbox.RemoveOpts{
		WaitForLifecycleHold: true,
		Action:               sandbox.StateActionKill,
		Reason:               sandbox.KillReasonRequest,
		RequesterIP:          requesterIP,
		UserAgent:            userAgent,
	})
	switch {
	case err == nil:
	case errors.Is(err, orchestrator.ErrSandboxStillResuming):
		logger.L().Info(ctx, "Refusing to delete sandbox: it is still resuming", logger.WithSandboxID(sandboxID), zap.Error(err))

		return &api.APIError{Code: http.StatusConflict, ClientMsg: fmt.Sprintf("Sandbox %s is still resuming; retry the delete", sandboxID), Err: err}
	case errors.Is(err, orchestrator.ErrSandboxLifecycleHeld), errors.Is(err, sandbox.ErrLockLost):
		return &api.APIError{Code: http.StatusConflict, ClientMsg: utils.SandboxLifecycleHeldMsg(sandboxID), Err: err}
	case errors.Is(err, orchestrator.ErrSandboxOperationFailed):
		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error killing sandbox: %s", err), Err: err}
	default:
		telemetry.ReportError(ctx, "error killing sandbox", err)

		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error killing sandbox: %s", err), Err: err}
	}

	deleteCtx, cancel := context.WithTimeout(ctx, orchestrator.SnapshotDeleteTimeout)
	deleteSnapshotErr := a.deleteSnapshot(deleteCtx, sandboxID, teamID)
	cancel()
	switch {
	case errors.Is(deleteSnapshotErr, snapshotcache.ErrSnapshotNotFound):
		// no snapshot found, nothing to do
	case deleteSnapshotErr != nil:
		// The snapshot survived, so let resumes through again.
		a.orchestrator.ReleaseKillClaim(context.WithoutCancel(ctx), teamID, sandboxID, claimID)
		telemetry.ReportError(ctx, "error deleting sandbox", deleteSnapshotErr)

		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("Error deleting sandbox: %s", deleteSnapshotErr), Err: deleteSnapshotErr}
	default:
		killedOrRemoved = true
	}

	if !killedOrRemoved {
		logger.L().Debug(ctx, "Sandbox not found for deletion", logger.WithSandboxID(sandboxID))

		return &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(sandboxID), Err: orchestrator.ErrSandboxNotFound}
	}

	return nil
}
