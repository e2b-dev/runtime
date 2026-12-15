package handlers

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldlog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

type coreCreateStart struct {
	calls   int
	timeout time.Duration
	data    orchestrator.SandboxMetadata
	meta    sandbox.CreationMetadata
	err     *api.APIError
}

func (s *coreCreateStart) CreateSandbox(ctx context.Context, sandboxID, _ string, _ *authtypes.Team, getSandboxData orchestrator.SandboxDataFetcher, startTime, endTime time.Time, timeout time.Duration, _, _ bool, creationMeta sandbox.CreationMetadata, _ ...orchestrator.CreateOption) (sandbox.Sandbox, *api.APIError) {
	s.calls++
	if s.err != nil {
		return sandbox.Sandbox{}, s.err
	}

	data, apiErr := getSandboxData(ctx)
	if apiErr != nil {
		return sandbox.Sandbox{}, apiErr
	}
	s.timeout, s.data, s.meta = timeout, data, creationMeta

	return sandbox.Sandbox{
		SandboxID: sandboxID, ClientID: consts.ClientID, BaseTemplateID: data.BaseTemplateID, EnvdVersion: *data.Build.EnvdVersion,
		StartTime: startTime, EndTime: endTime, Metadata: data.Metadata,
	}, nil
}

func newCoreCreateStore(t *testing.T, start *coreCreateStart) (*APIStore, *authtypes.Team, string, string) {
	t.Helper()

	store, team, _, templateID, ref := newCoreCreateStoreWithDB(t, start)

	return store, team, templateID, ref
}

func newCoreCreateStoreWithDB(t *testing.T, start *coreCreateStart) (*APIStore, *authtypes.Team, *testutils.Database, string, string) {
	t.Helper()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	teamSlug := testutils.GetTeamSlug(t, ctx, db, teamID)

	flags, err := featureflags.NewClientWithLogLevel("", "", "", ldlog.Error)
	require.NoError(t, err)

	tokens, err := sandbox.NewAccessTokenGenerator("test-seed")
	require.NoError(t, err)

	store := &APIStore{
		templateCache:         templatecache.NewTemplateCache(db.SqlcClient, redis_utils.SetupInstance(t)),
		featureFlags:          flags,
		accessTokenGenerator:  tokens,
		createBackendOverride: start,
		templateSpawnCounter:  testSpawnCounter(t),
	}
	t.Cleanup(func() { require.NoError(t, store.templateCache.Close(ctx)) })

	alias := "core-create"
	templateID := createTestTemplate(ctx, t, db, teamID)
	createTestTemplateAliasWithName(ctx, t, db, templateID, alias, &teamSlug)
	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, dbtypes.BuildStatusGroupReady)
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, "UPDATE public.env_builds SET envd_version = '0.5.0' WHERE id = $1", buildID))
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, id.DefaultTag)

	team := &authtypes.Team{
		Team:   &dbtypes.Team{ID: teamID, Slug: teamSlug},
		Limits: &authtypes.TeamLimits{MaxLengthHours: 24},
	}

	return store, team, db, templateID, id.WithNamespace(teamSlug, alias)
}

func TestCreateSandboxCore_ZeroParamsUseRESTDefaults(t *testing.T) {
	t.Parallel()

	start := &coreCreateStart{}
	store, team, templateID, ref := newCoreCreateStore(t, start)

	metadata := api.SandboxMetadata{"owner": "core"}
	envVars := api.EnvVars{"FOO": "bar"}
	sbx, apiErr := store.createSandbox(t.Context(), team, createSandboxParams{
		NewSandbox: api.NewSandbox{TemplateID: ref, Metadata: &metadata, EnvVars: &envVars},
	})
	require.Nil(t, apiErr)

	require.Equal(t, 1, start.calls)
	assert.True(t, strings.HasPrefix(sbx.SandboxID, InstanceIDPrefix))
	assert.Equal(t, templateID, sbx.TemplateID)
	assert.Equal(t, "0.5.0", sbx.EnvdVersion)
	assert.Equal(t, sandbox.SandboxTimeoutDefault, start.timeout)
	assert.Equal(t, map[string]string(metadata), start.data.Metadata)
	assert.Equal(t, map[string]string(envVars), start.data.EnvVars)
	assert.NotNil(t, start.data.EnvdAccessToken)
	assert.Nil(t, start.data.PausedTTL)
	assert.Nil(t, start.data.Network)
	assert.Empty(t, start.meta.RequestHeader)
}

func TestCreateSandboxCore_RequestInputs(t *testing.T) {
	t.Parallel()

	start := &coreCreateStart{}
	store, team, templateID, ref := newCoreCreateStore(t, start)

	keys := map[any]any{}
	header := http.Header{"User-Agent": []string{"e2b-js-sdk/1.2.3"}}
	pausedTTL := time.Hour
	sbx, apiErr := store.createSandbox(t.Context(), team, createSandboxParams{
		NewSandbox:     api.NewSandbox{TemplateID: ref, Timeout: new(int32(120))},
		defaultTimeout: sandbox.SandboxTimeoutDefaultV2,
		pausedTTL:      &pausedTTL,
		request:        requestHooks{header: header, setKey: func(key, value any) { keys[key] = value }},
	})
	require.Nil(t, apiErr)

	assert.Equal(t, 120*time.Second, start.timeout)
	assert.Equal(t, &pausedTTL, start.data.PausedTTL)
	assert.Equal(t, header, start.meta.RequestHeader)
	assert.Equal(t, map[any]any{
		"teamID":            team.Team.ID.String(),
		"traceID":           "00000000000000000000000000000000",
		"envID":             templateID,
		"instanceID":        sbx.SandboxID,
		metricTemplateAlias: "other",
	}, keys)
}

func TestCreateSandboxCore_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		template func(ref string) string
		timeout  *int32
		start    *api.APIError
		wantCode int
		wantMsg  string
		started  bool
		refused  bool
	}{
		{name: "invalid template reference", template: func(string) string { return "/" }, wantCode: http.StatusBadRequest, wantMsg: "Invalid template reference"},
		{name: "unknown template", template: func(string) string { return "missing-" + uuid.NewString() }, wantCode: http.StatusNotFound, refused: true},
		{name: "unknown tag", template: func(ref string) string { return ref + ":missing" }, wantCode: http.StatusNotFound, refused: true},
		{name: "zero timeout", timeout: new(int32(0)), wantCode: http.StatusBadRequest, wantMsg: "Timeout must be greater than 0"},
		{name: "timeout over the team limit", timeout: new(int32(25 * 3600)), wantCode: http.StatusBadRequest, wantMsg: "Timeout cannot be greater than 24 hours"},
		{
			name:     "start refused at the concurrency limit",
			start:    &api.APIError{Code: http.StatusTooManyRequests, ClientMsg: "concurrency limit", Retryable: apierrors.CanRetry},
			wantCode: http.StatusTooManyRequests,
			wantMsg:  "concurrency limit",
			started:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			start := &coreCreateStart{err: tt.start}
			store, team, _, ref := newCoreCreateStore(t, start)
			if tt.template != nil {
				ref = tt.template(ref)
			}

			sbx, apiErr := store.createSandbox(t.Context(), team, createSandboxParams{
				NewSandbox: api.NewSandbox{TemplateID: ref, Timeout: tt.timeout},
			})
			require.NotNil(t, apiErr)
			assert.Nil(t, sbx)
			assert.Equal(t, tt.wantCode, apiErr.Code, apiErr.ClientMsg)
			assert.Contains(t, apiErr.ClientMsg, tt.wantMsg)
			assert.Equal(t, tt.refused, errors.Is(apiErr.Err, sandboxes.ErrTemplateRefused))
			if tt.started {
				assert.Equal(t, 1, start.calls)
				assert.Equal(t, apierrors.CanRetry, apiErr.Retryable)
			} else {
				assert.Zero(t, start.calls)
				assert.Equal(t, apierrors.NoRetry, apiErr.Retryable)
			}
		})
	}
}

func TestTemplateRefusal_LeavesItsArgumentUnchanged(t *testing.T) {
	t.Parallel()

	cause := errors.New("too big")
	for _, code := range []int{http.StatusBadRequest, http.StatusInternalServerError} {
		apiErr := &api.APIError{Code: code, Err: cause, ClientMsg: "refused"}
		want := *apiErr

		refusal := templateRefusal(apiErr)

		assert.NotSame(t, apiErr, refusal)
		assert.Equal(t, want, *apiErr)
		assert.Equal(t, code, refusal.Code)
		assert.Equal(t, "refused", refusal.ClientMsg)
		require.ErrorIs(t, refusal.Err, cause)
	}
	require.ErrorIs(t, templateRefusal(&api.APIError{Code: http.StatusBadRequest, Err: cause}).Err, sandboxes.ErrTemplateRefused)
}
