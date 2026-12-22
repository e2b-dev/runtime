package handlers

import (
	"context"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// softDeleteTemplate soft-deletes the env, releases its aliases, and clears its
// active build rows, in a transaction. The env-locking soft-delete runs first so
// a concurrent build registration commits before the alias/active-build cleanup,
// whose fresh per-statement snapshots then see those rows. Returns the released
// alias cache keys.
func (a *APIStore) softDeleteTemplate(ctx context.Context, teamID uuid.UUID, templateID string) ([]string, error) {
	_, aliasKeys, err := a.softDeleteEnv(ctx, func(txDB *sqlcdb.Client) (string, error) {
		return txDB.SoftDeleteTemplate(ctx, queries.SoftDeleteTemplateParams{TemplateID: templateID, TeamID: teamID})
	})

	return aliasKeys, err
}

// softDeleteEnv runs softDeleteTemplate's transaction with deleteEnv as its
// env-locking first statement, which returns the env it soft-deleted. It
// returns that env and the released alias cache keys, or an empty env when
// deleteEnv deleted none.
func (a *APIStore) softDeleteEnv(ctx context.Context, deleteEnv func(txDB *sqlcdb.Client) (string, error)) (string, []string, error) {
	txDB, tx, err := a.sqlcDB.WithTx(ctx)
	if err != nil {
		return "", nil, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	templateID, err := deleteEnv(txDB)
	if err != nil {
		if dberrors.IsNotFoundError(err) {
			return "", nil, nil // already deleted or not owned by the team
		}

		return "", nil, fmt.Errorf("soft delete env: %w", err)
	}

	aliasKeys, err := txDB.ReleaseTemplateAliases(ctx, templateID)
	if err != nil {
		return "", nil, fmt.Errorf("release aliases: %w", err)
	}

	if err := txDB.DeleteActiveTemplateBuilds(ctx, templateID); err != nil {
		return "", nil, fmt.Errorf("delete active builds: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return "", nil, fmt.Errorf("commit: %w", err)
	}

	return templateID, aliasKeys, nil
}

// DeleteTemplatesTemplateID serves to delete a template (e.g. in CLI)
func (a *APIStore) DeleteTemplatesTemplateID(c *gin.Context, aliasOrTemplateID api.TemplateID) {
	ctx := c.Request.Context()

	identifier, _, err := id.ParseName(aliasOrTemplateID)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, fmt.Sprintf("Invalid template ID: %s", err))
		telemetry.ReportCriticalError(ctx, "invalid template ID", err)

		return
	}

	// Resolve template and get the owning team
	team, aliasInfo, apiErr := a.resolveTemplateAndTeam(ctx, c, identifier)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)
		if apiErr.Code != http.StatusNotFound {
			telemetry.ReportCriticalError(ctx, "error resolving template", apiErr.Err)
		}

		return
	}

	templateID := aliasInfo.TemplateID

	telemetry.SetAttributes(ctx,
		attribute.String("env.team.id", team.ID.String()),
		attribute.String("env.team.name", team.Name),
		telemetry.WithTemplateID(templateID),
	)

	if apiErr := a.deleteTeamTemplate(ctx, team.ID, templateID, http.StatusBadRequest); apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	telemetry.ReportEvent(ctx, "deleted template from db")

	properties := a.posthog.GetPackageToPosthogProperties(&c.Request.Header)
	a.posthog.IdentifyAnalyticsTeam(ctx, team.ID.String(), team.Name)
	a.posthog.CreateAnalyticsTeamEvent(ctx, team.ID.String(), "deleted environment", properties.Set("environment", templateID))

	logger.L().Info(ctx, "Deleted template", logger.WithTemplateID(templateID), logger.WithTeamID(team.ID.String()))

	c.Status(http.StatusNoContent)
}

// deleteTeamTemplate soft-deletes the team's template unless a running,
// pausing or snapshotting sandbox or a snapshot uses it, which it refuses with
// inUseCode.
func (a *APIStore) deleteTeamTemplate(ctx context.Context, teamID uuid.UUID, templateID string, inUseCode int) *api.APIError {
	sandboxes, err := a.orchestrator.GetSandboxes(ctx, teamID, []sandbox.State{sandbox.StateRunning, sandbox.StatePausing, sandbox.StateSnapshotting})
	if err != nil {
		telemetry.ReportError(ctx, "error when checking for running sandboxes", err)

		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when checking for running sandboxes", Err: err, Retryable: apierrors.CanRetry}
	}

	for _, sbx := range sandboxes {
		if sbx.BaseTemplateID == templateID {
			return &api.APIError{Code: inUseCode, ClientMsg: fmt.Sprintf("cannot delete template '%s' because there are running sandboxes using it", templateID), Retryable: apierrors.NoRetry}
		}
	}

	hasSnapshots, err := a.sqlcDB.ExistsTemplateSnapshots(ctx, templateID)
	if err != nil {
		telemetry.ReportError(ctx, "error when checking if base template has snapshots", err)

		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when checking if template has snapshots", Err: err, Retryable: apierrors.CanRetry}
	}

	if hasSnapshots {
		telemetry.ReportError(ctx, "base template has paused sandboxes", nil, telemetry.WithTemplateID(templateID))

		return &api.APIError{Code: inUseCode, ClientMsg: fmt.Sprintf("cannot delete template '%s' because there are paused sandboxes using it", templateID), Retryable: apierrors.NoRetry}
	}

	aliasKeys, err := a.softDeleteTemplate(ctx, teamID, templateID)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when deleting template from db", err)

		return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when deleting template", Err: err, Retryable: apierrors.CanRetry}
	}

	a.templateCache.InvalidateAllTags(context.WithoutCancel(ctx), templateID)
	a.templateCache.InvalidateAliasesByTemplateID(context.WithoutCancel(ctx), templateID, aliasKeys)

	return nil
}
