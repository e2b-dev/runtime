package handlers

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	ginmiddleware "github.com/oapi-codegen/gin-middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	otelcodes "go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/middleware"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/team"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	orchestratorgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

type diskResizingNode struct {
	orchestratorgrpc.SandboxServiceClient

	requests []*orchestratorgrpc.SandboxResizeDiskRequest
	sizeMB   *int64
	err      error
}

func (n *diskResizingNode) ResizeDisk(_ context.Context, req *orchestratorgrpc.SandboxResizeDiskRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxResizeDiskResponse, error) {
	n.requests = append(n.requests, req)

	if n.err != nil {
		return nil, n.err
	}

	return &orchestratorgrpc.SandboxResizeDiskResponse{DiskSizeMb: n.sizeMB}, nil
}

func (n *diskResizingNode) DiskSize(context.Context, *orchestratorgrpc.SandboxDiskSizeRequest, ...grpc.CallOption) (*orchestratorgrpc.SandboxDiskSizeResponse, error) {
	return &orchestratorgrpc.SandboxDiskSizeResponse{}, nil
}

func diskFlags(t *testing.T, teamID uuid.UUID) *featureflags.Client {
	t.Helper()

	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.SandboxDiskResizeFlag.Key()).BooleanFlag().FallthroughVariation(false).
		VariationForKey(featureflags.TeamKind, teamID.String(), true))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })

	return flags
}

func newDiskFixture(t *testing.T) (killFixture, *diskResizingNode) {
	t.Helper()

	f := newKillFixture(t)
	client := &diskResizingNode{}
	node := nodemanager.NewTestNode("test-node", "ready", 0, 4)
	node.ClusterID = consts.LocalClusterID
	node.SetSandboxClient(client)
	f.api.orchestrator = orchestrator.NewTestOrchestratorWithStore(f.store, node)
	f.api.featureFlags = diskFlags(t, f.teamID)

	return f, client
}

func (f killFixture) running1024MB(t *testing.T) string {
	t.Helper()

	sandboxID := "i" + id.Generate()
	require.NoError(t, f.store.Add(t.Context(), sandbox.Sandbox{
		SandboxID: sandboxID, TemplateID: f.base, BaseTemplateID: f.base, ExecutionID: uuid.NewString(), TeamID: f.teamID,
		MaxInstanceLength: time.Hour, StartTime: time.Now(), EndTime: time.Now().Add(time.Hour),
		VCpu: 2, RamMB: 512, TotalDiskSizeMB: 1024, NodeID: "test-node", State: sandbox.StateRunning, EnvdVersion: "0.5.0",
	}, nil))

	return sandboxID
}

func putDisk(t *testing.T, store *APIStore, team *authtypes.Team, sandboxID, body string) *httptest.ResponseRecorder {
	t.Helper()

	return putDiskWith(t.Context(), t, store, team, sandboxID, body)
}

func putDiskWith(ctx context.Context, t *testing.T, store *APIStore, team *authtypes.Team, sandboxID, body string) *httptest.ResponseRecorder {
	t.Helper()

	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequestWithContext(ctx, http.MethodPut, "/sandboxes/"+sandboxID+"/disk", strings.NewReader(body))
	ginCtx.Request.Header.Set("Content-Type", "application/json")
	auth.SetTeamInfoForTest(t, ginCtx, team)

	store.PutSandboxesSandboxIDDisk(ginCtx, sandboxID) //nolint:contextcheck // The request carries ctx.
	ginCtx.Writer.WriteHeaderNow()

	return recorder
}

func TestPutSandboxDisk(t *testing.T) {
	t.Parallel()

	t.Run("without the team's flag the operation does not exist", func(t *testing.T) {
		t.Parallel()

		f, client := newDiskFixture(t)
		f.api.featureFlags = diskFlags(t, uuid.New())
		sandboxID := f.running1024MB(t)

		resp := putDisk(t, f.api, f.team, sandboxID, `{"diskSizeMB":2048}`)
		assert.Equal(t, http.StatusNotFound, resp.Code)
		assert.JSONEq(t, `{"code":404,"message":"validation error: no matching operation was found"}`, resp.Body.String())
		assert.Empty(t, client.requests)
	})

	t.Run("the answer has the size the disk really got", func(t *testing.T) {
		t.Parallel()

		f, client := newDiskFixture(t)
		client.sizeMB = new(int64(2056))
		resp := putDisk(t, f.api, f.team, f.running1024MB(t), `{"diskSizeMB":2048}`)
		assert.JSONEq(t, `{"diskSizeMB":2056,"restarted":false}`, resp.Body.String())
	})

	t.Run("a grown disk shows in the detail and the list", func(t *testing.T) {
		t.Parallel()

		f, client := newDiskFixture(t)
		sandboxID := f.running1024MB(t)

		resp := putDisk(t, f.api, f.team, sandboxID, `{"diskSizeMB":2048}`)
		require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
		assert.JSONEq(t, `{"diskSizeMB":2048,"restarted":false}`, resp.Body.String())
		require.Len(t, client.requests, 1)

		// getSandbox also serves the gRPC surface, whose message copies DiskSizeMB.
		detail, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.Nil(t, apiErr)
		assert.Equal(t, int64(2048), int64(detail.DiskSizeMB))

		running, err := f.store.TeamItems(t.Context(), f.teamID, []sandbox.State{sandbox.StateRunning})
		require.NoError(t, err)
		listed := instanceInfoToPaginatedSandboxes(running)
		require.Len(t, listed, 1)
		assert.Equal(t, int64(2048), int64(listed[0].DiskSizeMB))
	})

	t.Run("the same size answers unchanged", func(t *testing.T) {
		t.Parallel()

		f, client := newDiskFixture(t)
		resp := putDisk(t, f.api, f.team, f.running1024MB(t), `{"diskSizeMB":1024,"allowRestart":true}`)
		require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
		assert.JSONEq(t, `{"diskSizeMB":1024,"restarted":false}`, resp.Body.String())
		assert.Empty(t, client.requests)
	})

	t.Run("a refusal carries its error code", func(t *testing.T) {
		t.Parallel()

		f, _ := newDiskFixture(t)
		resp := putDisk(t, f.api, f.team, f.running1024MB(t), `{"diskSizeMB":1}`)
		assert.Equal(t, http.StatusBadRequest, resp.Code)
		assert.Contains(t, resp.Body.String(), `"error_code":"disk_size_not_larger"`)
	})

	t.Run("a paused sandbox is a conflict", func(t *testing.T) {
		t.Parallel()

		f, _ := newDiskFixture(t)
		resp := putDisk(t, f.api, f.team, f.pausedWithExpiry(t, time.Hour), `{"diskSizeMB":2048}`)
		assert.Equal(t, http.StatusConflict, resp.Code)
		assert.Contains(t, resp.Body.String(), `"error_code":"sandbox_not_running"`)
	})

	t.Run("another team's sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f, client := newDiskFixture(t)
		otherID := testutils.CreateTestTeam(t, f.db)
		other, err := f.api.authService.GetTeamByID(t.Context(), otherID)
		require.NoError(t, err)
		f.api.featureFlags = diskFlags(t, otherID)

		for name, sandboxID := range map[string]string{
			"running": f.running1024MB(t),
			"paused":  f.pausedWithExpiry(t, time.Hour),
			"unknown": "i" + id.Generate(),
		} {
			resp := putDisk(t, f.api, other, sandboxID, `{"diskSizeMB":2048}`)
			assert.Equal(t, http.StatusNotFound, resp.Code, name)
			assert.NotContains(t, resp.Body.String(), "error_code", name)
		}
		assert.Empty(t, client.requests)
	})

	t.Run("the largest size the detail and the list can report", func(t *testing.T) {
		t.Parallel()

		const maxMB = int64(math.MaxInt32)
		f, client := newDiskFixture(t)
		client.sizeMB = new(maxMB)
		sandboxID := f.running1024MB(t)
		resp := putDisk(t, f.api, f.team, sandboxID, `{"diskSizeMB":2048}`)
		require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())

		detail, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.Nil(t, apiErr)
		assert.Equal(t, maxMB, int64(detail.DiskSizeMB))
		running, err := f.store.TeamItems(t.Context(), f.teamID, []sandbox.State{sandbox.StateRunning})
		require.NoError(t, err)
		listed := instanceInfoToPaginatedSandboxes(running)
		require.Len(t, listed, 1)
		assert.Equal(t, maxMB, int64(listed[0].DiskSizeMB))
	})

	t.Run("malformed requests", func(t *testing.T) {
		t.Parallel()

		f, _ := newDiskFixture(t)
		assert.Equal(t, http.StatusBadRequest, putDisk(t, f.api, f.team, "Not/An/ID", `{"diskSizeMB":2048}`).Code)
		assert.Equal(t, http.StatusBadRequest, putDisk(t, f.api, f.team, f.running1024MB(t), `{"diskSizeMB":`).Code)
	})
}

// Both limits, for a team whose allowance is above either.
func TestPutSandboxDisk_LargestDisk(t *testing.T) { //nolint:tparallel // the node's requests are counted after the subtests
	t.Parallel()

	f, client := newDiskFixture(t)
	rich, limits := *f.team, *f.team.Limits
	limits.MaxFreeDiskSizeMb = 1 << 40
	rich.Limits = &limits
	sandboxID := f.running1024MB(t)

	for _, sizeMB := range []string{"16777216", "2147483647", "2147483648"} { //nolint:paralleltest // as above
		for _, restart := range []string{"false", "true"} {
			t.Run(sizeMB+" with allowRestart "+restart, func(t *testing.T) {
				resp := putDisk(t, f.api, &rich, sandboxID, `{"diskSizeMB":`+sizeMB+`,"allowRestart":`+restart+`}`)
				assert.JSONEq(t, `{"code":400,"error_code":"disk_size_above_limit","message":"Disk size can't be higher than 16777215 MiB, the largest disk a sandbox can have"}`, resp.Body.String())
			})
		}
	}
	assert.Empty(t, client.requests)

	resp := putDisk(t, f.api, &rich, sandboxID, `{"diskSizeMB":16777215}`)
	assert.JSONEq(t, `{"diskSizeMB":16777215,"restarted":false}`, resp.Body.String())
	assert.Len(t, client.requests, 1)
}

// An error status marks a fault of the API. A node with the feature off, or full,
// is none, though the caller gets a 503.
func TestPutSandboxDisk_ReportsOnlyFaultsAsErrors(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		answer codes.Code
		code   int
		want   otelcodes.Code
	}{
		"feature off on the node": {answer: codes.Unimplemented, code: http.StatusServiceUnavailable, want: otelcodes.Unset},
		"no room on the node":     {answer: codes.ResourceExhausted, code: http.StatusServiceUnavailable, want: otelcodes.Unset},
		"a fault":                 {answer: codes.Internal, code: http.StatusInternalServerError, want: otelcodes.Error},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f, client := newDiskFixture(t)
			client.err = status.Error(tt.answer, "no")
			recorder := tracetest.NewSpanRecorder()
			ctx, span := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("github.com/e2b-dev/infra/packages/api/internal/handlers").Start(t.Context(), "request")

			resp := putDiskWith(ctx, t, f.api, f.team, f.running1024MB(t), `{"diskSizeMB":2048}`)
			span.End()

			assert.Equal(t, tt.code, resp.Code)
			require.Len(t, recorder.Ended(), 1)
			assert.Equal(t, tt.want, recorder.Ended()[0].Status().Code)
			assert.NotEmpty(t, recorder.Ended()[0].Events(), "it is reported all the same")
		})
	}
}

// The sandbox stays on its node, so sending the request again cannot help.
func TestPutSandboxDisk_NodeWithoutTheFeatureAsksForNoRetry(t *testing.T) {
	t.Parallel()

	f, client := newDiskFixture(t)
	client.err = status.Error(codes.Unimplemented, "no")

	resp := putDisk(t, f.api, f.team, f.running1024MB(t), `{"diskSizeMB":2048}`)
	assert.Equal(t, http.StatusServiceUnavailable, resp.Code)
	assert.Contains(t, resp.Body.String(), `"error_code":"sandbox_feature_unsupported"`)
	assert.Equal(t, "false", resp.Header().Get("Should-Retry"))
}

func diskRouter(t *testing.T, store *APIStore) http.Handler {
	t.Helper()

	spec, err := api.GetSpec()
	require.NoError(t, err)
	spec.Servers = nil

	r := gin.New()
	r.Use(
		ginmiddleware.OapiRequestValidatorWithOptions(spec, &ginmiddleware.Options{
			ErrorHandler: func(c *gin.Context, message string, statusCode int) {
				utils.ErrorHandler(c, message, max(c.Writer.Status(), statusCode))
			},
			MultiErrorHandler: utils.MultiErrorHandler,
			Options: openapi3filter.Options{
				AuthenticationFunc: auth.CreateAuthenticationFunc(
					[]auth.Authenticator{auth.NewApiKeyAuthenticator(store.GetTeamFromAPIKey)},
					func(*gin.Context) {},
				),
				MultiError: true,
			},
		}),
		middleware.EnforceBannedTeam(),
		middleware.EnforceBlockedTeam(),
	)
	api.RegisterHandlers(r, store)

	return r
}

func TestPutSandboxDisk_ThroughTheMiddleware(t *testing.T) { //nolint:tparallel // the node's requests are counted after the subtests
	t.Parallel()

	f, client := newDiskFixture(t)
	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.SandboxDiskResizeFlag.Key()).VariationForAll(true))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
	f.api.featureFlags = flags

	newKey := func(teamID uuid.UUID) string {
		key, err := team.CreateAPIKey(t.Context(), f.db.AuthDB, teamID, nil, "disk")
		require.NoError(t, err)

		return key.RawAPIKey
	}
	otherID := testutils.CreateTestTeam(t, f.db)
	blockedID := testutils.CreateTestTeam(t, f.db)
	require.NoError(t, f.db.AuthDB.TestsRawSQL(t.Context(), "UPDATE public.teams SET is_blocked = true, blocked_reason = 'unpaid' WHERE id = $1", blockedID))
	ownKey, otherKey, blockedKey := newKey(f.teamID), newKey(otherID), newKey(blockedID)
	sandboxID := f.running1024MB(t)
	router := diskRouter(t, f.api)

	put := func(key, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/sandboxes/"+sandboxID+"/disk", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("X-Api-Key", key)
		}
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, req)

		return recorder
	}

	for _, tt := range []struct { //nolint:paralleltest // as above
		name, key, body string
		want            int
	}{
		{name: "no key", body: `{"diskSizeMB":2048}`, want: http.StatusUnauthorized},
		{name: "a key of no team", key: "e2b_" + strings.Repeat("0", 40), body: `{"diskSizeMB":2048}`, want: http.StatusUnauthorized},
		{name: "another team's key", key: otherKey, body: `{"diskSizeMB":2048}`, want: http.StatusNotFound},
		{name: "a blocked team's key", key: blockedKey, body: `{"diskSizeMB":2048}`, want: http.StatusForbidden},
		{name: "no size", key: ownKey, body: `{}`, want: http.StatusBadRequest},
		{name: "size zero", key: ownKey, body: `{"diskSizeMB":0}`, want: http.StatusBadRequest},
		{name: "size above the schema's maximum", key: ownKey, body: `{"diskSizeMB":2147483648}`, want: http.StatusBadRequest},
		{name: "size at the schema's maximum, above the team's", key: ownKey, body: `{"diskSizeMB":2147483647}`, want: http.StatusBadRequest},
	} {
		t.Run(tt.name, func(t *testing.T) {
			resp := put(tt.key, tt.body)
			assert.Equal(t, tt.want, resp.Code, resp.Body.String())
		})
	}
	assert.Contains(t, put(ownKey, `{"diskSizeMB":2147483648}`).Body.String(), "number must be at most", "the schema refuses it before the handler")
	assert.Contains(t, put(ownKey, `{"diskSizeMB":2147483647}`).Body.String(), "disk_size_above_limit", "the schema admits it")
	assert.Empty(t, client.requests)

	resp := put(ownKey, `{"diskSizeMB":2048}`)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	assert.JSONEq(t, `{"diskSizeMB":2048,"restarted":false}`, resp.Body.String())
	assert.Len(t, client.requests, 1)
}

type forkingDiskNode struct {
	startingAndStoppingNode

	resizes []*orchestratorgrpc.SandboxResizeDiskRequest
}

func (n *forkingDiskNode) ResizeDisk(_ context.Context, req *orchestratorgrpc.SandboxResizeDiskRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxResizeDiskResponse, error) {
	n.resizes = append(n.resizes, req)

	return &orchestratorgrpc.SandboxResizeDiskResponse{DiskSizeMb: new(req.GetDiskSizeMb())}, nil
}

// The host's disk grew and the guest's filesystem did not. A sandbox started
// from a snapshot of it is in the same state, so a repeat has to reach its node.
func TestPutSandboxDisk_ChildOfAnUnfinishedResize(t *testing.T) {
	t.Parallel()

	for name, fork := range map[string]bool{"from the template": false, "as a fork": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newKillFixture(t)
			client := &forkingDiskNode{}
			source := f.runSandbox(t, client, diskFlags(t, f.teamID))
			_, err := f.store.Update(t.Context(), f.teamID, source.SandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
				sbx.TotalDiskSizeMB, sbx.DiskResizes = 2048, []sandbox.DiskResize{{SizeMB: 2048}}

				return sbx, nil
			})
			require.NoError(t, err)
			var child *sandbox.Sandbox
			var apiErr *api.APIError
			if fork {
				checkpoint, err := f.api.orchestrator.CreateForkCheckpoint(t.Context(), f.teamID, source.SandboxID)
				require.NoError(t, err)
				child, apiErr = f.api.startSandboxFromBuild(t.Context(), f.team, createSandboxParams{}, sandboxSource{envID: checkpoint.EnvID, build: checkpoint.Build, forkConfig: &checkpoint.Config})
			} else {
				template, err := f.api.orchestrator.CreateSnapshotTemplate(t.Context(), f.teamID, source.SandboxID, orchestrator.SnapshotTemplateOpts{Tag: id.DefaultTag})
				require.NoError(t, err)
				child, apiErr = f.api.startNewSandbox(t.Context(), f.team, createSandboxParams{NewSandbox: api.NewSandbox{TemplateID: template.TemplateID}})
			}
			require.Nil(t, apiErr)

			resp := putDisk(t, f.api, f.team, child.SandboxID, `{"diskSizeMB":2048}`)
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
			require.Len(t, client.resizes, 1)
			assert.Equal(t, child.SandboxID, client.resizes[0].GetSandboxId())
			record, err := f.store.Get(t.Context(), f.teamID, child.SandboxID)
			require.NoError(t, err)
			assert.Empty(t, record.DiskResizes)
		})
	}
}

// A restart comes with the next change. Until then the sandbox runs on as it was.
func TestPutSandboxDisk_RestartNotAvailableYet(t *testing.T) {
	t.Parallel()

	required, err := status.New(codes.FailedPrecondition, "cannot grow while mounted").WithDetails(&orchestratorgrpc.UserError{Code: orchestratorgrpc.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED})
	require.NoError(t, err)

	for name, tt := range map[string]struct {
		body, errorCode, message string
		code                     int
	}{
		"allowRestart omitted": {body: `{"diskSizeMB":2048}`, code: http.StatusConflict, errorCode: "disk_resize_restart_required"},
		"allowRestart false":   {body: `{"diskSizeMB":2048,"allowRestart":false}`, code: http.StatusConflict, errorCode: "disk_resize_restart_required"},
		"allowRestart true":    {body: `{"diskSizeMB":2048,"allowRestart":true}`, code: http.StatusServiceUnavailable, errorCode: "disk_resize_restart_failed", message: "a restart is not available yet"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f, client := newDiskFixture(t)
			client.err = required.Err()
			sandboxID := f.running1024MB(t)
			before, err := f.store.Get(t.Context(), f.teamID, sandboxID)
			require.NoError(t, err)

			resp := putDisk(t, f.api, f.team, sandboxID, tt.body)
			assert.Equal(t, tt.code, resp.Code, resp.Body.String())
			assert.Contains(t, resp.Body.String(), `"error_code":"`+tt.errorCode+`"`)
			assert.Contains(t, resp.Body.String(), tt.message)
			assert.Len(t, client.requests, 1)

			after, err := f.store.Get(t.Context(), f.teamID, sandboxID)
			require.NoError(t, err)
			assert.Equal(t, before.ExecutionID, after.ExecutionID)
			assert.Equal(t, sandbox.StateRunning, after.State)
			assert.Equal(t, int64(1024), after.TotalDiskSizeMB)
			assert.Empty(t, after.DiskResizes)
		})
	}
}
