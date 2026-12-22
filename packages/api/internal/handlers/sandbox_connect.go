package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	typesteam "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// connectOrchestrator is the slice of *orchestrator.Orchestrator the connect
// handler consults while a transition is in flight.
type connectOrchestrator interface {
	KeepAliveFor(ctx context.Context, teamID uuid.UUID, sandboxID string, duration time.Duration, allowShorter bool) (*sandbox.Sandbox, *api.APIError)
	WaitForStateChange(ctx context.Context, teamID uuid.UUID, sandboxID string) error
	RecordConnectMemoryIgnored(ctx context.Context)
	RecordConnectCPUCountIgnored(ctx context.Context)
}

func (a *APIStore) connectBackend() connectOrchestrator {
	if a.connectBackendOverride != nil {
		return a.connectBackendOverride
	}

	return a.orchestrator
}

func (a *APIStore) PostSandboxesSandboxIDConnect(c *gin.Context, sandboxID api.SandboxID) {
	ctx := c.Request.Context()

	teamInfo := auth.MustGetTeamInfo(c)

	body, err := ginutils.ParseBody[api.PostSandboxesSandboxIDConnectJSONRequestBody](ctx, c)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, fmt.Sprintf("Error when parsing request: %s", err))

		telemetry.ReportCriticalError(ctx, "error when parsing request", err)

		return
	}

	timeout, apiErr := validateAndParseTimeout(&body.Timeout, teamInfo.Limits.MaxLengthHours)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	a.answerConnect(c, sandboxID, connectSandboxParams{timeout: timeout, memory: body.Memory})
}

// PostV2SandboxesSandboxIDConnect accepts an optional body; an omitted timeout falls back to SandboxTimeoutDefaultV2.
func (a *APIStore) PostV2SandboxesSandboxIDConnect(c *gin.Context, sandboxID api.SandboxID) {
	ctx := c.Request.Context()

	teamInfo := auth.MustGetTeamInfo(c)

	body, err := ginutils.ParseOptionalBody[api.PostV2SandboxesSandboxIDConnectJSONRequestBody](ctx, c)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, fmt.Sprintf("Error when parsing request: %s", err))

		telemetry.ReportCriticalError(ctx, "error when parsing request", err)

		return
	}

	timeout, apiErr := validateAndParseTimeoutWithDefault(body.Timeout, teamInfo.Limits.MaxLengthHours, sandbox.SandboxTimeoutDefaultV2)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	a.answerConnect(c, sandboxID, connectSandboxParams{timeout: timeout, memory: body.Memory, memoryMB: body.MemoryMB, cpuCount: body.CpuCount})
}

// connectSandboxParams holds a connect's parsed timeout and the fields that,
// like memory, apply only when the connect resumes the sandbox.
type connectSandboxParams struct {
	timeout  time.Duration
	memory   *bool
	memoryMB *int32
	cpuCount *int32

	request requestHooks
}

func (a *APIStore) answerConnect(c *gin.Context, sandboxID api.SandboxID, params connectSandboxParams) {
	ctx := c.Request.Context()

	traceID := trace.SpanFromContext(ctx).SpanContext().TraceID().String()
	c.Set("traceID", traceID)

	params.request = requestHooks{header: c.Request.Header, setKey: c.Set}
	sbx, resumed, apiErr := a.connectSandbox(ctx, auth.MustGetTeamInfo(c), sandboxID, params)
	if apiErr != nil {
		apierrors.SendAPIError(c, apiErr)

		return
	}

	status := http.StatusOK
	if resumed {
		status = http.StatusCreated
	}
	c.JSON(status, toAPISandbox(sbx))
}

// connectSandbox extends a running sandbox's TTL or resumes a paused one from
// its last snapshot, and reports whether it resumed it.
// memoryMB and cpuCount, like memory, apply only when this connect resumes the
// sandbox: a running sandbox, or one another request is already starting, keeps
// its size and count. For a paused sandbox, a size or count its snapshot or the
// team cannot take is refused first, as resume refuses it.
func (a *APIStore) connectSandbox(ctx context.Context, team *typesteam.Team, sandboxID string, params connectSandboxParams) (sandbox.Sandbox, bool, *api.APIError) {
	ctx = orchestrator.WithMemoryRoute(ctx, orchestrator.MemoryRouteConnect)

	span := trace.SpanFromContext(ctx)

	telemetry.ReportEvent(ctx, "Parsed body")

	teamID := team.Team.ID

	sandboxID, err := utils.ShortID(sandboxID)
	if err != nil {
		return sandbox.Sandbox{}, false, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid sandbox ID", Err: err}
	}

	span.SetAttributes(telemetry.WithSandboxID(sandboxID))

	// It could happen that after sandbox transition, it'll be again transitioning, retry up to maxConnectRetries times.
	const maxConnectRetries = 3

	for attempt := range maxConnectRetries {
		sbx, apiErr := a.connectBackend().KeepAliveFor(ctx, teamID, sandboxID, params.timeout, false)
		if apiErr == nil {
			if params.memoryMB != nil {
				a.connectBackend().RecordConnectMemoryIgnored(ctx)
			}
			if params.cpuCount != nil {
				a.connectBackend().RecordConnectCPUCountIgnored(ctx)
			}
			running := *sbx
			// A cluster can move to a new domain while its sandboxes keep
			// running. Answer with the cluster's current domain, as sandbox get
			// does, not the one recorded when the sandbox was created.
			if team.Team.ClusterID != nil {
				if cluster, ok := a.clusters.GetClusterById(*team.Team.ClusterID); ok {
					running.Domain = cluster.SandboxDomain
				}
			}

			return running, false, nil
		}

		// Sandbox not in store at all → fall through to snapshot resume.
		if errors.Is(apiErr.Err, sandbox.ErrNotFound) {
			break
		}

		// Sandbox exists but isn't running → check which transitional state.
		var notRunningErr *sandbox.NotRunningError
		if !errors.As(apiErr.Err, &notRunningErr) {
			telemetry.ReportErrorByCode(ctx, apiErr.Code, "error keeping sandbox alive", apiErr.Err,
				telemetry.WithSandboxID(sandboxID),
				telemetry.WithTeamID(teamID.String()),
			)

			return sandbox.Sandbox{}, false, apiErr
		}

		if notRunningErr.State == sandbox.StateKilling {
			return sandbox.Sandbox{}, false, &api.APIError{Code: http.StatusConflict, ClientMsg: utils.SandboxChangingStateMsg(sandboxID, notRunningErr.State), Err: fmt.Errorf("%w: %w", sandbox.ErrSandboxKilled, apiErr.Err)}
		}

		logger.L().Info(ctx, "Sandbox not running, waiting for state change",
			logger.WithSandboxID(sandboxID),
			zap.String("state", string(notRunningErr.State)),
			zap.Int("attempt", attempt+1),
		)

		err = a.connectBackend().WaitForStateChange(ctx, teamID, sandboxID)
		if err != nil && !errors.Is(err, sandbox.ErrTransitionRestored) {
			telemetry.ReportCriticalError(ctx, "error waiting for sandbox state change", err,
				telemetry.WithSandboxID(sandboxID),
				telemetry.WithTeamID(teamID.String()),
			)

			return sandbox.Sandbox{}, false, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error waiting for sandbox state change", Err: err}
		}

		continue
	}

	// TODO: ENG-3544 scope GetLastSnapshot query by teamID to avoid post-fetch ownership check.
	lastSnapshot, err := a.snapshotCache.Get(ctx, sandboxID)
	if err != nil {
		if errors.Is(err, snapshotcache.ErrSnapshotNotFound) {
			logger.L().Debug(ctx, "Snapshot not found", logger.WithSandboxID(sandboxID))

			return sandbox.Sandbox{}, false, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(sandboxID), Err: err}
		}

		telemetry.ReportCriticalError(ctx, "Error getting last snapshot", err, telemetry.WithSandboxID(sandboxID), telemetry.WithTeamID(teamID.String()))

		return sandbox.Sandbox{}, false, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error when getting snapshot", Err: err}
	}

	if lastSnapshot.Snapshot.TeamID != teamID {
		telemetry.ReportError(ctx, fmt.Sprintf("snapshot for sandbox '%s' doesn't belong to team '%s'", sandboxID, teamID.String()), nil)

		return sandbox.Sandbox{}, false, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(sandboxID)}
	}

	// A paused filesystem-only snapshot resumes by cold-booting (reboot) from its
	// rootfs; the orchestrator selects reboot-vs-memory-resume from the snapshot
	// metadata, so the generic resume path below handles it. In-memory state was
	// already discarded at pause time (memory:false), so the reboot is expected —
	// connect is the intended way to bring such a sandbox back. (Auto-resume,
	// which can be triggered by arbitrary traffic, still refuses it.)

	// Pre-flight of the fetcher's authoritative gate so a disabled flag answers
	// 400 even when the start would otherwise join an in-flight one (409).
	if _, apiErr := resolveFilesystemBoot(ctx, a.featureFlags, params.memory, lastSnapshot.Snapshot, lastSnapshot.EnvBuild); apiErr != nil {
		setMemoryOverrideOutcome(params.request.set, params.memory, apiErr)
		setResumeGateOutcome(params.request.set, params.memory, lastSnapshot.EnvBuild, apiErr)

		return sandbox.Sandbox{}, false, apiErr
	}

	// As resume does; the check under the start stays for what changes in
	// between.
	if apiErr := a.validateResumeSize(ctx, team, lastSnapshot.EnvBuild, params.cpuCount, params.memoryMB); apiErr != nil {
		setMemoryOverrideOutcome(params.request.set, params.memory, apiErr)

		return sandbox.Sandbox{}, false, apiErr
	}

	sbxlogger.E(resumeLoggerMetadata(sandboxID, teamID, lastSnapshot.Snapshot)).Debug(ctx, "Started resuming sandbox")

	sbx, createErr := a.startSandboxInternal(
		ctx,
		sandboxID,
		params.timeout,
		team,
		a.buildResumeSandboxData(sandboxID, nil, params.memory),
		&params.request.header,
		true,
		demandsFilesystemBoot(params.memory, lastSnapshot.Snapshot),
		nil, // mcp
		orchestrator.WithMemoryMB(params.memoryMB),
		orchestrator.WithCPUCount(params.cpuCount),
		// A valid size and count apply only if this connect holds the start;
		// joining another request's start of the sandbox, they are ignored and
		// the connect's own timeout applied. A demanded cold boot is still
		// refused rather than ride a memory restore.
		orchestrator.Connect(),
	)
	setMemoryOverrideOutcome(params.request.set, params.memory, createErr)
	setResumeGateOutcome(params.request.set, params.memory, lastSnapshot.EnvBuild, createErr)
	if createErr != nil {
		responseErr := *createErr
		if !orchestrator.StartErrorKeepsRetryHint(createErr) {
			responseErr.Retryable = apierrors.UndefinedRetry
		}

		return sandbox.Sandbox{}, false, &responseErr
	}

	return sbx, true, nil
}
