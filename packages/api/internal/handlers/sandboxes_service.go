package handlers

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/api/internal/middleware"
	"github.com/e2b-dev/infra/packages/api/internal/middleware/idempotency"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	sharedmiddleware "github.com/e2b-dev/infra/packages/shared/pkg/middleware"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// SandboxesService serves sandboxes.Service with the REST handlers' cores.
type SandboxesService struct {
	store *APIStore
}

var _ sandboxes.Service = (*SandboxesService)(nil)

func NewSandboxesService(store *APIStore) *SandboxesService {
	return &SandboxesService{store: store}
}

func (s SandboxesService) loadTeam(ctx context.Context, teamID uuid.UUID) (context.Context, *types.Team, *api.APIError) {
	return s.store.loadServiceTeam(ctx, teamID)
}

// loadServiceTeam returns the team and ctx with the team's feature-flag
// context, the context a REST request gives the core.
func (a *APIStore) loadServiceTeam(ctx context.Context, teamID uuid.UUID) (context.Context, *types.Team, *api.APIError) {
	team, err := a.authService.GetTeamByIDIncludingBanned(ctx, teamID)
	if err != nil {
		if dberrors.IsNotFoundError(err) {
			return ctx, nil, &api.APIError{Code: http.StatusNotFound, ClientMsg: "Team not found", Err: err}
		}

		return ctx, nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Backend authentication failed", Err: fmt.Errorf("failed getting team: %w", err)}
	}

	return featureflags.AddToContext(ctx, middleware.TeamFlagContext(team)), team, nil
}

func refuseBlockedTeam(team *types.Team) *api.APIError {
	return refuseBlockedTeamAs(team, sandboxes.ErrTeamBlocked)
}

// refuseBlockedTeamAs refuses a banned or blocked team with the status and
// message the REST API gives it, and an Err that wraps blocked.
func refuseBlockedTeamAs(team *types.Team, blocked error) *api.APIError {
	err := auth.CheckTeamBanned(*team.Team)
	if err == nil {
		err = auth.CheckTeamBlocked(team)
	}
	if err == nil {
		return nil
	}

	return &api.APIError{Code: http.StatusForbidden, ClientMsg: err.Error(), Err: fmt.Errorf("%w: %w", blocked, err)}
}

func (s SandboxesService) Create(ctx context.Context, teamID uuid.UUID, req sandboxes.CreateSandboxRequest) (sandboxes.Sandbox, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	if req.Key == "" {
		sbx, apiErr := s.create(ctx, team, req)

		return sbx, asError(ctx, apiErr)
	}
	sbx, apiErr := idempotency.Run(ctx, s.store.redisClient, s.store.featureFlags, teamID.String(), req.Key, req, func() (sandboxes.Sandbox, *api.APIError) {
		sbx, apiErr := s.create(ctx, team, req)

		return sbx, withCause(ctx, apiErr)
	}, createReplayMarkers(teamID)...)

	return sbx, asError(ctx, apiErr)
}

func createReplayMarkers(teamID uuid.UUID) []error {
	return []error{sandboxes.ErrTemplateRefused, sandbox.ErrSandboxKilled, &sandbox.LimitExceededError{TeamID: teamID}, sharedmiddleware.ErrRequestTimeout}
}

func (s SandboxesService) create(ctx context.Context, team *types.Team, req sandboxes.CreateSandboxRequest) (sandboxes.Sandbox, *api.APIError) {
	sbx, apiErr := s.store.startNewSandbox(ctx, team, mapCreateParams(req))
	if apiErr != nil {
		return sandboxes.Sandbox{}, apiErr
	}

	return mapRecordToSandbox(*sbx, sbx.Domain, sandboxes.StateRunning), nil
}

func (s SandboxesService) Get(ctx context.Context, teamID uuid.UUID, sandboxID string) (sandboxes.Sandbox, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	sbx, apiErr := s.store.getSandbox(ctx, team, sandboxID)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	var allowPublicAccess *bool
	if sbx.Network != nil {
		allowPublicAccess = sbx.Network.AllowPublicTraffic
	}
	trafficAccessToken, apiErr := s.store.accessTokenGenerator.TrafficAccessTokenFor(sbx.SandboxID, allowPublicAccess)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	sbx.TrafficAccessToken = trafficAccessToken

	return sbx, nil
}

func (s SandboxesService) List(ctx context.Context, teamID uuid.UUID, req sandboxes.ListRequest) (sandboxes.ListPage, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.ListPage{}, asError(ctx, apiErr)
	}
	page, apiErr := s.store.listSandboxes(ctx, team, mapListParams(req))
	if apiErr != nil {
		return sandboxes.ListPage{}, asError(ctx, apiErr)
	}

	return page, nil
}

// mapListParams maps a list request to the REST query it stands for.
func mapListParams(req sandboxes.ListRequest) api.GetV2SandboxesParams {
	params := api.GetV2SandboxesParams{
		Metadata: encodeMetadataFilter(req.Metadata),
		Template: req.Template,
	}
	if len(req.States) > 0 {
		states := make([]api.SandboxState, 0, len(req.States))
		for _, state := range req.States {
			states = append(states, api.SandboxState(state))
		}
		params.State = &states
	}
	if req.Ascending {
		params.Order = new(api.Asc)
	}
	if !req.StartedAfter.IsZero() {
		params.StartedAfter = new(req.StartedAfter)
	}
	if req.Limit > 0 {
		params.Limit = new(req.Limit)
	}
	if req.PageToken != "" {
		params.NextToken = new(req.PageToken)
	}

	return params
}

// encodeMetadataFilter encodes a metadata filter as the REST metadata
// parameter that utils.ParseMetadata decodes to it. The parser unescapes the
// whole value before it splits the pairs and unescapes each key and value
// again, so each key and value is escaped twice. Nil for an empty filter.
func encodeMetadataFilter(metadata map[string]string) *string {
	if len(metadata) == 0 {
		return nil
	}
	pairs := make([]string, 0, len(metadata))
	for key, value := range metadata {
		pairs = append(pairs, url.QueryEscape(url.QueryEscape(key))+"="+url.QueryEscape(url.QueryEscape(value)))
	}
	slices.Sort(pairs)

	return new(strings.Join(pairs, "&"))
}

func (s SandboxesService) Kill(ctx context.Context, teamID uuid.UUID, sandboxID string) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, _, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}

	return asError(ctx, s.store.killSandbox(ctx, teamID, sandboxID, "", ""))
}

func (s SandboxesService) Pause(ctx context.Context, teamID uuid.UUID, sandboxID string, req sandboxes.PauseRequest) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return asError(ctx, apiErr)
	}

	return asError(ctx, s.store.pauseSandbox(ctx, teamID, sandboxID, pauseOptions{
		filesystemOnly:     req.FilesystemOnly,
		requireEnvdHealthy: req.RequireHealthyGuest,
	}))
}

func (s SandboxesService) Fork(ctx context.Context, teamID uuid.UUID, sandboxID string, req sandboxes.ForkRequest) ([]sandboxes.ForkResult, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return nil, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return nil, asError(ctx, apiErr)
	}
	shortID, err := utils.ShortID(sandboxID)
	if err != nil {
		return nil, asError(ctx, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid sandbox ID", Err: err})
	}
	telemetry.SetAttributes(ctx, telemetry.WithSandboxID(shortID))

	body := api.PostSandboxesSandboxIDForkJSONRequestBody{Count: req.Count, Timeout: req.TimeoutSeconds}
	fork := func() ([]sandboxes.ForkResult, *api.APIError) {
		forks, apiErr := s.store.forkSandbox(ctx, team, shortID, body, requestHooks{})
		if apiErr != nil {
			return nil, withCause(ctx, apiErr)
		}

		return mapForkResults(forks), nil
	}
	if req.Key == "" {
		results, apiErr := fork()

		return results, asError(ctx, apiErr)
	}
	results, apiErr := idempotency.Run(ctx, s.store.redisClient, s.store.featureFlags, teamID.String(), req.Key, forkRequestContent{SandboxID: shortID, Body: body}, fork, sharedmiddleware.ErrRequestTimeout)

	return results, asError(ctx, apiErr)
}

// forkRequestContent is every input of a fork, for its idempotency
// fingerprint.
type forkRequestContent struct {
	SandboxID string
	Body      api.PostSandboxesSandboxIDForkJSONRequestBody
}

func mapForkResults(forks []forkedSandbox) []sandboxes.ForkResult {
	results := make([]sandboxes.ForkResult, len(forks))
	for i, fork := range forks {
		if fork.err != nil {
			results[i] = sandboxes.ForkResult{Error: &sandboxes.ForkError{Code: fork.err.Code, Message: fork.err.ClientMsg}}

			continue
		}
		sbx := mapRecordToSandbox(*fork.sandbox, fork.sandbox.Domain, sandboxes.StateRunning)
		results[i] = sandboxes.ForkResult{Sandbox: &sbx}
	}

	return results
}

func (s SandboxesService) Resume(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (sandboxes.Sandbox, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}
	var params resumeSandboxParams
	if timeout > 0 {
		params.Timeout = new(int32(timeout / time.Second))
	}
	sbx, apiErr := s.store.resumeSandbox(ctx, team, sandboxID, params)
	if apiErr != nil {
		return sandboxes.Sandbox{}, asError(ctx, apiErr)
	}

	return mapRecordToSandbox(*sbx, sbx.Domain, sandboxes.StateRunning), nil
}

func (s SandboxesService) SetTimeout(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (time.Time, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return time.Time{}, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return time.Time{}, asError(ctx, apiErr)
	}
	endTime, apiErr := s.store.setSandboxTimeout(ctx, teamID, sandboxID, timeout)
	if apiErr != nil {
		return time.Time{}, asError(ctx, apiErr)
	}

	return endTime, nil
}

func (s SandboxesService) Refresh(ctx context.Context, teamID uuid.UUID, sandboxID string, duration *time.Duration) (time.Time, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, sandboxID, apiErr := s.loadUnblockedTeamSandbox(ctx, teamID, sandboxID)
	if apiErr != nil {
		return time.Time{}, asError(ctx, apiErr)
	}
	endTime, apiErr := s.store.refreshSandbox(ctx, teamID, sandboxID, duration)
	if apiErr != nil {
		return time.Time{}, asError(ctx, apiErr)
	}

	return endTime, nil
}

func (s SandboxesService) UpdateNetwork(ctx context.Context, teamID uuid.UUID, sandboxID string, update sandboxes.NetworkUpdate) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, sandboxID, apiErr := s.loadUnblockedTeamSandbox(ctx, teamID, sandboxID)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}

	return asError(ctx, s.store.updateSandboxNetwork(ctx, teamID, sandboxID, mapNetworkUpdate(update), nil))
}

func (s SandboxesService) SetPausedRetention(ctx context.Context, teamID uuid.UUID, sandboxID string, retention *time.Duration) error {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, sandboxID, apiErr := s.loadUnblockedTeamSandbox(ctx, teamID, sandboxID)
	if apiErr != nil {
		return asError(ctx, apiErr)
	}

	return asError(ctx, s.store.setSandboxPausedRetention(ctx, teamID, sandboxID, retention))
}

func (s SandboxesService) Logs(ctx context.Context, teamID uuid.UUID, sandboxID string, req sandboxes.LogsRequest) ([]sandboxes.LogEntry, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return nil, asError(ctx, apiErr)
	}
	shortID, apiErr := shortSandboxID(ctx, sandboxID)
	if apiErr != nil {
		return nil, asError(ctx, apiErr)
	}
	entries, apiErr := s.store.getSandboxLogsV2(ctx, team, shortID, mapLogsParams(req))
	if apiErr != nil {
		return nil, asError(ctx, apiErr)
	}
	out := make([]sandboxes.LogEntry, 0, len(entries))
	for _, entry := range entries {
		out = append(out, sandboxes.LogEntry{
			Timestamp: entry.Timestamp,
			Level:     sandboxes.LogLevel(entry.Level),
			Message:   entry.Message,
			Fields:    entry.Fields,
		})
	}

	return out, nil
}

// mapLogsParams maps a logs request to the REST query it stands for.
func mapLogsParams(req sandboxes.LogsRequest) api.GetV2SandboxesSandboxIDLogsParams {
	params := api.GetV2SandboxesSandboxIDLogsParams{Cursor: req.Cursor, Limit: req.Limit, Search: req.Search}
	if req.Direction != "" {
		params.Direction = new(api.LogsDirection(req.Direction))
	}
	if req.Level != "" {
		params.Level = new(api.LogLevel(req.Level))
	}

	return params
}

// loadUnblockedTeamSandbox loads the team, refuses it when it is banned or
// blocked, and returns sandboxID without its client ID suffix, as the REST
// API's sandbox update routes do.
func (s SandboxesService) loadUnblockedTeamSandbox(ctx context.Context, teamID uuid.UUID, sandboxID string) (context.Context, string, *api.APIError) {
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return ctx, "", apiErr
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return ctx, "", apiErr
	}
	shortID, apiErr := shortSandboxID(ctx, sandboxID)
	if apiErr != nil {
		return ctx, "", apiErr
	}

	return ctx, shortID, nil
}

// shortSandboxID returns sandboxID without its client ID suffix, as the REST
// API's sandbox routes take it, and records it on the span.
func shortSandboxID(ctx context.Context, sandboxID string) (string, *api.APIError) {
	shortID, err := utils.ShortID(sandboxID)
	if err != nil {
		return "", &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid sandbox ID", Err: err}
	}
	telemetry.SetAttributes(ctx, telemetry.WithSandboxID(shortID))

	return shortID, nil
}

func (s SandboxesService) Connect(ctx context.Context, teamID uuid.UUID, sandboxID string, req sandboxes.ConnectRequest) (sandboxes.Sandbox, bool, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.Sandbox{}, false, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return sandboxes.Sandbox{}, false, asError(ctx, apiErr)
	}
	var rawTimeout *int32
	if req.Timeout != nil {
		rawTimeout = new(timeoutSeconds(*req.Timeout))
	}
	timeout, apiErr := validateAndParseTimeoutWithDefault(rawTimeout, team.Limits.MaxLengthHours, sandbox.SandboxTimeoutDefaultV2)
	if apiErr != nil {
		return sandboxes.Sandbox{}, false, asError(ctx, apiErr)
	}
	sbx, resumed, apiErr := s.store.connectSandbox(ctx, team, sandboxID, connectSandboxParams{
		timeout:  timeout,
		memory:   req.Memory,
		memoryMB: req.MemoryMB,
		cpuCount: req.CPUCount,
	})
	if apiErr != nil {
		return sandboxes.Sandbox{}, false, asError(ctx, apiErr)
	}

	return mapRecordToSandbox(sbx, sbx.Domain, sandboxes.StateRunning), resumed, nil
}

// timeoutSeconds rounds a positive timeout up to whole seconds, capped at the
// REST field's range. A timeout of zero or less is zero, which the REST
// validation refuses.
func timeoutSeconds(d time.Duration) int32 {
	if d <= 0 {
		return 0
	}
	seconds := d / time.Second
	if d%time.Second != 0 {
		seconds++
	}

	return int32(min(seconds, math.MaxInt32))
}

func (s SandboxesService) CheckTemplate(ctx context.Context, teamID uuid.UUID, templateRef string) (sandboxes.Template, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return sandboxes.Template{}, asError(ctx, apiErr)
	}
	if apiErr = refuseBlockedTeam(team); apiErr != nil {
		return sandboxes.Template{}, asError(ctx, apiErr)
	}
	tmpl, build, apiErr := s.store.checkTemplate(ctx, team, templateRef)
	if apiErr != nil {
		return sandboxes.Template{}, asError(ctx, apiErr)
	}

	return sandboxes.Template{ID: tmpl.TemplateID, EnvdVersion: *build.EnvdVersion}, nil
}

func (s SandboxesService) ListMetrics(ctx context.Context, teamID uuid.UUID, sandboxIDs []string) (map[string]sandboxes.Metric, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return nil, asError(ctx, apiErr)
	}
	listed, apiErr := s.store.listSandboxesMetrics(ctx, team, slices.Clone(sandboxIDs), nil)
	if apiErr != nil {
		return nil, asError(ctx, apiErr)
	}
	metrics := make(map[string]sandboxes.Metric, len(listed))
	for sandboxID, metric := range listed {
		metrics[sandboxID] = mapMetric(metric)
	}

	return metrics, nil
}

func (s SandboxesService) GetMetrics(ctx context.Context, teamID uuid.UUID, sandboxID string, start, end *int64) ([]sandboxes.Metric, error) {
	ctx, cancel := requestContext(ctx)
	defer cancel()
	ctx, team, apiErr := s.loadTeam(ctx, teamID)
	if apiErr != nil {
		return nil, asError(ctx, apiErr)
	}
	got, apiErr := s.store.getSandboxMetrics(ctx, team, sandboxID, start, end)
	if apiErr != nil {
		return nil, asError(ctx, apiErr)
	}
	metrics := make([]sandboxes.Metric, 0, len(got))
	for _, metric := range got {
		metrics = append(metrics, mapMetric(metric))
	}

	return metrics, nil
}

func mapMetric(m api.SandboxMetric) sandboxes.Metric {
	return sandboxes.Metric{
		Timestamp:     m.Timestamp,
		TimestampUnix: m.TimestampUnix,
		CPUCount:      m.CpuCount,
		CPUUsedPct:    m.CpuUsedPct,
		MemUsed:       m.MemUsed,
		MemTotal:      m.MemTotal,
		MemCache:      m.MemCache,
		DiskUsed:      m.DiskUsed,
		DiskTotal:     m.DiskTotal,
	}
}

// requestContext bounds a call as the REST API bounds a request.
func requestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return requestContextWithin(ctx, cfg.RequestTimeout)
}

func requestContextWithin(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, timeout, sharedmiddleware.ErrRequestTimeout)
}

// asError returns withCause(ctx, apiErr) as an error, nil when apiErr is nil.
func asError(ctx context.Context, apiErr *api.APIError) error {
	if apiErr == nil {
		return nil
	}

	return withCause(ctx, apiErr)
}

// withCause returns a copy of apiErr, nil when apiErr is nil. An error without
// Err gets its client message as Err, since APIError.Error formats Err. A
// server error returned after ctx ended carries ctx's cause, which some cores
// drop.
func withCause(ctx context.Context, apiErr *api.APIError) *api.APIError {
	if apiErr == nil {
		return nil
	}
	withErr := *apiErr
	if withErr.Err == nil {
		withErr.Err = errors.New(apiErr.ClientMsg)
	}
	if ctx.Err() != nil && apiErr.Code >= http.StatusInternalServerError && !errors.Is(withErr.Err, context.Cause(ctx)) {
		withErr.Err = errors.Join(withErr.Err, context.Cause(ctx))
	}

	return &withErr
}
