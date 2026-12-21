package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	templatemanager "github.com/e2b-dev/infra/packages/api/internal/template-manager"
	"github.com/e2b-dev/infra/packages/api/pkg/templatebuilds"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	templatemanagergrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	redisutils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
)

const (
	adminTemplatesBuildsPath = "/unstable/admin/templates/builds"
	managedImage             = "e2b://test-disk:0d7d01e4-7b80-4f81-a4af-1d79b122b430"
)

func TestAdminTemplateBuildSpecContract(t *testing.T) {
	t.Parallel()

	spec, err := api.GetSwagger()
	require.NoError(t, err)
	op := spec.Paths.Value(adminTemplatesBuildsPath).Post
	require.NotNil(t, op)
	require.Equal(t, []string{"admin"}, op.Tags)
	require.ElementsMatch(t, openapi3.SecurityRequirements{
		{"AdminApiKeyAuth": {}, "AdminTeamAuth": {}},
		{"AdminJWTAuth": {}, "AdminTeamAuth": {}},
	}, *op.Security)

	for _, status := range []int{
		http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusConflict,
		http.StatusUnprocessableEntity,
		http.StatusInternalServerError,
		http.StatusServiceUnavailable,
	} {
		resp := op.Responses.Status(status)
		require.NotNil(t, resp, "missing status %d", status)
		require.Contains(t, resp.Value.Headers, "Should-Retry", "status %d should declare Should-Retry", status)
	}
}

func newManagedImageBuildEnv(t *testing.T, defaultMaxCPU int, builderStatus infogrpc.ServiceInfoStatus) (*v3TemplatesIdempotency, *buildServiceClient) {
	t.Helper()

	env := newV3TemplatesIdempotency(t, v3TemplatesIdempotencyOptions{defaultMaxCPU: &defaultMaxCPU})
	client := &buildServiceClient{}
	store := env.store
	store.templateBuildsCache = templatecache.NewTemplateBuildCache(store.sqlcDB, redisutils.SetupInstance(t))
	pool := clusters.NewTestPool(clusters.NewTestBuilderCluster(consts.LocalClusterID, clusters.TestBuilder{
		Version: "0.1.0",
		Status:  builderStatus,
		Client:  &clusters.GRPCClient{Template: client},
	}))
	manager, err := templatemanager.New(store.sqlcDB, pool, store.templateBuildsCache, store.templateCache, store.featureFlags)
	require.NoError(t, err)
	store.templateManager = manager
	t.Cleanup(func() {
		ctx := context.WithoutCancel(t.Context())
		require.NoError(t, manager.Close(ctx))
		require.NoError(t, store.templateBuildsCache.Close(ctx))
	})

	return env, client
}

func TestManagedImageBuildValidationAndKillSwitch(t *testing.T) {
	t.Parallel()

	env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Healthy)
	owner, _ := env.apiKeyTeam(t, "")
	admin := v3TemplatesHeader("", "X-Admin-Token", v3TemplatesAdminToken, "X-Team-ID", owner.String())

	validBody := `{"name":"test-base","managedImage":"` + managedImage + `"}`
	requireBuildStartV2Error(t, env.post(t, adminTemplatesBuildsPath, validBody, admin), http.StatusForbidden, "Managed image unavailable", "false")

	env.store.ManagedImageSources = []string{"test-disk"}
	unknownSource := `{"name":"test-base","managedImage":"e2b://unknown:` + uuid.NewString() + `"}`
	requireBuildStartV2Error(t, env.post(t, adminTemplatesBuildsPath, unknownSource, admin), http.StatusForbidden, "Managed image unavailable", "false")

	for _, body := range []string{
		`{"managedImage":"` + managedImage + `"}`,
		`{"name":"test-base","fromImage":"` + managedImage + `"}`,
		`{"name":"test-base","managedImage":"alpine"}`,
		`{"name":"test-base","managedImage":"e2b://test-disk:latest"}`,
		`{"name":"test-base","managedImage":"e2b://test-disk:` + uuid.Nil.String() + `"}`,
		`{"name":"test-base","managedImage":"` + managedImage + `/metadata.json"}`,
		`{"name":"test-base","managedImage":"` + managedImage + `","fromTemplate":"base"}`,
		`{"name":"test-base","managedImage":"` + managedImage + `","fromImageRegistry":{}}`,
		`{"name":"test-base","managedImage":"` + managedImage + `","steps":[]}`,
		`{"name":"test-base","managedImage":"` + managedImage + `","startCmd":"hostname"}`,
		`{"name":"test-base","managedImage":"` + managedImage + `","readyCmd":"hostname"}`,
		`{"name":"test-base","managedImage":"` + managedImage + `","maxCpuCount":4}`,
		`{"name":"test-base","managedImage":"` + managedImage + `","maxMemoryMB":4096}`,
	} {
		require.Equal(t, http.StatusBadRequest, env.post(t, adminTemplatesBuildsPath, body, admin).Code, body)
	}

	require.EqualValues(t, 0, countV3TemplateBuilds(t, env.db, owner))
	require.Empty(t, client.createRequests())
}

func TestManagedImageBuildIgnoresProjectCPUMaximumDefault(t *testing.T) {
	t.Parallel()

	env, client := newManagedImageBuildEnv(t, 4, infogrpc.ServiceInfoStatus_Healthy)
	env.store.ManagedImageSources = []string{"test-disk"}
	owner, _ := env.apiKeyTeam(t, "")
	admin := v3TemplatesHeader("", "X-Admin-Token", v3TemplatesAdminToken, "X-Team-ID", owner.String())

	ordinary := decodeV3TemplateBuild(t, env.post(t, "/v3/templates", `{"name":"ordinary-base","cpuCount":2,"memoryMB":4096}`, admin))
	ordinaryRow, err := env.db.SqlcClient.GetTemplateBuildWithTemplate(t.Context(), queries.GetTemplateBuildWithTemplateParams{
		TemplateID: ordinary.TemplateID,
		BuildID:    uuid.MustParse(ordinary.BuildID),
	})
	require.NoError(t, err)
	require.Equal(t, new(int64(4)), ordinaryRow.EnvBuild.MaxVcpu)

	managedResp := env.post(t, adminTemplatesBuildsPath, `{"name":"managed-base","tags":["candidate"],"cpuCount":2,"memoryMB":4096,"managedImage":"`+managedImage+`"}`, admin)
	managed := decodeV3TemplateBuild(t, managedResp)

	managedRow, err := env.db.SqlcClient.GetTemplateBuildWithTemplate(t.Context(), queries.GetTemplateBuildWithTemplateParams{
		TemplateID: managed.TemplateID,
		BuildID:    uuid.MustParse(managed.BuildID),
	})
	require.NoError(t, err)
	assert.NotEqual(t, dbtypes.BuildStatusGroupPending, managedRow.EnvBuild.StatusGroup)
	assert.Nil(t, managedRow.EnvBuild.MaxVcpu)
	assert.Nil(t, managedRow.EnvBuild.MaxRamMb)
	assert.EqualValues(t, 2, managedRow.EnvBuild.Vcpu)
	assert.EqualValues(t, 4096, managedRow.EnvBuild.RamMb)
	require.NotNil(t, managedRow.EnvBuild.Dockerfile)
	assert.JSONEq(t, `{"managed_image":"`+managedImage+`"}`, *managedRow.EnvBuild.Dockerfile)

	creates := client.createRequests()
	require.Len(t, creates, 1)
	cfg := creates[0].GetTemplate()
	assert.Equal(t, managedImage, cfg.GetManagedImage())
	assert.Empty(t, cfg.GetFromImage())
	assert.Nil(t, cfg.MaxVCpuCount)
	assert.Nil(t, cfg.MaxMemoryMB)
	assert.EqualValues(t, 2, cfg.GetVCpuCount())
	assert.EqualValues(t, 4096, cfg.GetMemoryMB())
}

func TestManagedImageBuildAuthReplayAndMultiProject(t *testing.T) {
	t.Parallel()

	env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Healthy)
	env.store.ManagedImageSources = []string{"test-disk"}
	owner, key := env.apiKeyTeam(t, "build-one")
	admin := v3TemplatesHeader("build-one", "X-Admin-Token", v3TemplatesAdminToken, "X-Team-ID", owner.String())
	body := `{"name":"test-base","tags":["candidate"],"cpuCount":2,"memoryMB":4096,"managedImage":"` + managedImage + `"}`

	spoofed := key.Clone()
	spoofed.Set("X-Team-ID", owner.String())
	spoofed.Set("X-Admin-Token", "invalid")
	for _, headers := range []http.Header{key, spoofed, v3TemplatesHeader("", "X-Admin-Token", v3TemplatesAdminToken)} {
		require.Equal(t, http.StatusUnauthorized, env.post(t, adminTemplatesBuildsPath, body, headers).Code)
	}
	require.Empty(t, client.createRequests())

	first := env.post(t, adminTemplatesBuildsPath, body, admin)
	created := decodeV3TemplateBuild(t, first)
	assert.Equal(t, []string{"candidate"}, created.Tags)
	requireV3TemplatesReplay(t, first, env.post(t, adminTemplatesBuildsPath, body, admin))

	require.Equal(t, http.StatusUnauthorized, env.post(t, adminTemplatesBuildsPath, body, key).Code)
	requireV3TemplatesConflict(t, env.post(t, "/v3/templates", `{"name":"test-base"}`, key), "idempotency_request_mismatch", "false")

	env.store.ManagedImageSources = nil
	requireBuildStartV2Error(t, env.post(t, adminTemplatesBuildsPath, body, admin), http.StatusForbidden, "Managed image unavailable", "false")
	env.store.ManagedImageSources = []string{"test-disk"}

	secondImage := "e2b://test-disk:" + uuid.NewString()
	secondBody := `{"name":"test-base","tags":["candidate"],"cpuCount":2,"memoryMB":4096,"managedImage":"` + secondImage + `"}`
	requireV3TemplatesConflict(t, env.post(t, adminTemplatesBuildsPath, secondBody, admin), "idempotency_request_mismatch", "false")

	creates := client.createRequests()
	require.Len(t, creates, 1)
	cfg := creates[0].GetTemplate()
	assert.Equal(t, managedImage, cfg.GetManagedImage())
	assert.Empty(t, cfg.GetFromImage())
	assert.Equal(t, created.TemplateID, cfg.GetTemplateID())
	assert.Equal(t, created.BuildID, cfg.GetBuildID())
	assert.Equal(t, owner.String(), cfg.GetTeamID())

	admin.Set("Idempotency-Key", "build-two")
	rebuilt := decodeV3TemplateBuild(t, env.post(t, adminTemplatesBuildsPath, secondBody, admin))
	assert.Equal(t, created.TemplateID, rebuilt.TemplateID)
	assert.NotEqual(t, created.BuildID, rebuilt.BuildID)

	otherID, _ := env.apiKeyTeam(t, "")
	otherAdmin := v3TemplatesHeader("build-one", "X-Admin-Token", v3TemplatesAdminToken, "X-Team-ID", otherID.String())
	otherBuilt := decodeV3TemplateBuild(t, env.post(t, adminTemplatesBuildsPath, secondBody, otherAdmin))
	assert.NotEqual(t, created.TemplateID, otherBuilt.TemplateID)

	creates = client.createRequests()
	require.Len(t, creates, 3)
	assert.Equal(t, secondImage, creates[1].GetTemplate().GetManagedImage())
	assert.Equal(t, otherID.String(), creates[2].GetTemplate().GetTeamID())
}

func TestManagedImageBuildChecksFreshDBClusterAndFailureHandling(t *testing.T) {
	t.Parallel()

	t.Run("rejects remote project without creating rows and honours fresh DB move", func(t *testing.T) {
		t.Parallel()

		env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Healthy)
		env.store.ManagedImageSources = []string{"test-disk"}
		remote := templateClusterTeam(t, env.db, new(createCluster(t, env.db)))
		admin := v3TemplatesHeader("", "X-Admin-Token", v3TemplatesAdminToken, "X-Team-ID", remote.ID.String())
		body := `{"name":"test-base","managedImage":"` + managedImage + `"}`

		requireBuildStartV2Error(t, env.post(t, adminTemplatesBuildsPath, body, admin), http.StatusForbidden, "Managed image unavailable", "false")
		require.EqualValues(t, 0, countV3TemplateBuilds(t, env.db, remote.ID))
		require.Empty(t, client.createRequests())

		// Reassign without clearing authService cache to confirm the fresh DB check runs.
		assignTemplateClusterTeam(t, env.db, remote, nil)
		built := decodeV3TemplateBuild(t, env.post(t, adminTemplatesBuildsPath, body, admin))
		require.Len(t, client.createRequests(), 1)
		assert.Equal(t, built.BuildID, client.createRequests()[0].GetTemplate().GetBuildID())
	})

	t.Run("marks newly registered build failed when no builder is available", func(t *testing.T) {
		t.Parallel()

		env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Draining)
		env.store.ManagedImageSources = []string{"test-disk"}
		owner, _ := env.apiKeyTeam(t, "")
		admin := v3TemplatesHeader("no-builder", "X-Admin-Token", v3TemplatesAdminToken, "X-Team-ID", owner.String())
		body := `{"name":"test-base","managedImage":"` + managedImage + `"}`

		requireBuildStartV2Error(t, env.post(t, adminTemplatesBuildsPath, body, admin), http.StatusServiceUnavailable, "Error when getting available build client", "false")
		require.Empty(t, client.createRequests())

		inProgress, err := env.db.SqlcClient.GetInProgressTemplateBuildsByTeam(t.Context(), queries.GetInProgressTemplateBuildsByTeamParams{
			TeamID: owner,
		})
		require.NoError(t, err)
		assert.Zero(t, inProgress)
	})

	t.Run("rejects a build superseded between registration and start without cancelling the newer build", func(t *testing.T) {
		t.Parallel()

		env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Healthy)
		team := templateClusterTeam(t, env.db, nil)

		first, _, apiErr := env.store.registerTeamTemplate(t.Context(), team, teamTemplateRegistration{
			Name:         "test-base",
			Tags:         []string{"candidate"},
			FixedSize:    true,
			RequireLocal: true,
		})
		require.Nil(t, apiErr)
		firstID := uuid.MustParse(first.BuildID)
		pending, apiErr := env.store.getTeamTemplateBuild(t.Context(), team.ID, first.TemplateID, firstID)
		require.Nil(t, apiErr)

		second, _, apiErr := env.store.registerTeamTemplate(t.Context(), team, teamTemplateRegistration{
			Name:         "test-base",
			Tags:         []string{"candidate"},
			FixedSize:    true,
			RequireLocal: true,
		})
		require.Nil(t, apiErr)
		require.NoError(t, env.db.SqlcClient.TestsRawSQL(t.Context(),
			`UPDATE public.env_builds SET status_group = 'in_progress', cluster_node_id = 'builder-node' WHERE id = $1`,
			uuid.MustParse(second.BuildID)))

		source := templatemanager.ManagedImageSource{Name: "test-disk", Revision: uuid.New()}
		apiErr = env.store.startRegisteredManagedBuild(t.Context(), team, first.TemplateID, firstID, source)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusConflict, apiErr.Code)
		assert.Equal(t, apierrors.NoRetry, apiErr.Retryable)

		// The registration can also commit after the first request has loaded its build.
		_, apiErr = env.store.startTemplateBuild(t.Context(), team, first.TemplateID, pending.ActiveEnv.ClusterID, pending.EnvBuild, source, templates.TemplateV2LatestVersion)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusConflict, apiErr.Code)
		assert.Empty(t, client.deleteRequests())
		assert.Empty(t, client.createRequests())
		assert.Equal(t, dbtypes.BuildStatusGroupFailed, testutils.GetBuildStatusGroup(t, t.Context(), env.db, firstID))
	})

	t.Run("polls an accepted build after the caller disconnects", func(t *testing.T) {
		t.Parallel()

		env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Healthy)
		env.store.ManagedImageSources = []string{"test-disk"}
		owner, _ := env.apiKeyTeam(t, "")
		statusGate := make(chan struct{})
		releaseStatus := func() {
			select {
			case <-statusGate:
			default:
				close(statusGate)
			}
		}
		t.Cleanup(releaseStatus)
		client.statusGate = statusGate

		reqCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var rpcCtxErr error
		client.onCreate = func(ctx context.Context, _ *templatemanagergrpc.TemplateCreateRequest) error {
			cancel()
			rpcCtxErr = ctx.Err()

			return nil
		}

		body := `{"name":"test-base","managedImage":"` + managedImage + `"}`
		req := httptest.NewRequestWithContext(reqCtx, http.MethodPost, adminTemplatesBuildsPath, strings.NewReader(body))
		req.Header = v3TemplatesHeader("disconnected", "X-Admin-Token", v3TemplatesAdminToken, "X-Team-ID", owner.String(), "Content-Type", "application/json")
		w := httptest.NewRecorder()
		env.router.ServeHTTP(w, req)
		build := decodeV3TemplateBuild(t, w)
		require.NoError(t, rpcCtxErr)
		id := uuid.MustParse(build.BuildID)
		require.Equal(t, dbtypes.BuildStatusGroupInProgress, testutils.GetBuildStatusGroup(t, t.Context(), env.db, id))
		requireV3TemplatesReplay(t, w, env.post(t, adminTemplatesBuildsPath, body, req.Header))
		require.Len(t, client.createRequests(), 1)
		releaseStatus()

		require.Eventually(t, func() bool {
			row, err := env.db.SqlcClient.GetTemplateBuildWithTemplate(t.Context(), queries.GetTemplateBuildWithTemplateParams{
				TemplateID: build.TemplateID, BuildID: id,
			})

			return err == nil && row.EnvBuild.Reason.Message == "test builder"
		}, 5*time.Second, 20*time.Millisecond)
	})

	t.Run("does not mark a build failed after builder dispatch returns a cancelled context", func(t *testing.T) {
		t.Parallel()

		env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Healthy)
		team := templateClusterTeam(t, env.db, nil)

		registered, _, apiErr := env.store.registerTeamTemplate(t.Context(), team, teamTemplateRegistration{
			Name:         "test-base",
			FixedSize:    true,
			RequireLocal: true,
		})
		require.Nil(t, apiErr)

		reqCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		client.onCreate = func(context.Context, *templatemanagergrpc.TemplateCreateRequest) error {
			cancel()

			return context.Canceled
		}

		source := templatemanager.ManagedImageSource{Name: "test-disk", Revision: uuid.New()}
		apiErr = env.store.startRegisteredManagedBuild(reqCtx, team, registered.TemplateID, uuid.MustParse(registered.BuildID), source)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
		assert.Equal(t, apierrors.NoRetry, apiErr.Retryable)
		require.Len(t, client.createRequests(), 1)

		row, err := env.db.SqlcClient.GetTemplateBuildWithTemplate(t.Context(), queries.GetTemplateBuildWithTemplateParams{
			TemplateID: registered.TemplateID,
			BuildID:    uuid.MustParse(registered.BuildID),
		})
		require.NoError(t, err)
		assert.Equal(t, dbtypes.BuildStatusGroupInProgress, row.EnvBuild.StatusGroup)
		assert.NotNil(t, row.EnvBuild.ClusterNodeID)

		apiErr = env.store.startRegisteredManagedBuild(t.Context(), team, registered.TemplateID, uuid.MustParse(registered.BuildID), source)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusConflict, apiErr.Code)
		require.Len(t, client.createRequests(), 1)
	})

	t.Run("marks a build failed when request context cancels before reload or before builder RPC", func(t *testing.T) {
		t.Parallel()

		env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Healthy)
		team := templateClusterTeam(t, env.db, nil)

		registered, _, apiErr := env.store.registerTeamTemplate(t.Context(), team, teamTemplateRegistration{
			Name:         "test-base",
			FixedSize:    true,
			RequireLocal: true,
		})
		require.Nil(t, apiErr)

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()

		source := templatemanager.ManagedImageSource{Name: "test-disk", Revision: uuid.New()}
		apiErr = env.store.startRegisteredManagedBuild(canceledCtx, team, registered.TemplateID, uuid.MustParse(registered.BuildID), source)
		require.NotNil(t, apiErr)
		assert.Equal(t, apierrors.NoRetry, apiErr.Retryable)
		assert.Empty(t, client.createRequests())

		row, err := env.db.SqlcClient.GetTemplateBuildWithTemplate(t.Context(), queries.GetTemplateBuildWithTemplateParams{
			TemplateID: registered.TemplateID,
			BuildID:    uuid.MustParse(registered.BuildID),
		})
		require.NoError(t, err)
		assert.Equal(t, dbtypes.BuildStatusGroupFailed, row.EnvBuild.StatusGroup)
	})

	t.Run("cleanup cannot fail a build that starts while it waits", func(t *testing.T) {
		t.Parallel()

		env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Healthy)
		team := templateClusterTeam(t, env.db, nil)

		registered, _, apiErr := env.store.registerTeamTemplate(t.Context(), team, teamTemplateRegistration{
			Name:         "test-base",
			FixedSize:    true,
			RequireLocal: true,
		})
		require.Nil(t, apiErr)
		id := uuid.MustParse(registered.BuildID)
		_, tx, err := env.db.SqlcClient.WithTx(t.Context())
		require.NoError(t, err)
		defer tx.Rollback(context.WithoutCancel(t.Context()))
		_, err = tx.Exec(t.Context(), `UPDATE public.env_builds SET status_group = 'in_progress' WHERE id = $1`, id)
		require.NoError(t, err)

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()

		source := templatemanager.ManagedImageSource{Name: "test-disk", Revision: uuid.New()}
		done := make(chan *api.APIError, 1)
		go func() {
			done <- env.store.startRegisteredManagedBuild(canceledCtx, team, registered.TemplateID, id, source)
		}()
		waitForBlockedBy(t, env.db, int(tx.Conn().PgConn().PID()))
		require.NoError(t, tx.Commit(t.Context()))
		apiErr = <-done
		require.NotNil(t, apiErr)
		assert.Equal(t, apierrors.NoRetry, apiErr.Retryable)
		assert.Empty(t, client.createRequests())
		assert.Equal(t, dbtypes.BuildStatusGroupInProgress, testutils.GetBuildStatusGroup(t, t.Context(), env.db, id))
		active, err := env.db.SqlcClient.GetInProgressTemplateBuildsByTeam(t.Context(), queries.GetInProgressTemplateBuildsByTeamParams{TeamID: team.ID})
		require.NoError(t, err)
		assert.EqualValues(t, 1, active)
	})
}

func TestPublicAndServiceBuildCannotSelectManagedImage(t *testing.T) {
	t.Parallel()

	env, client := newManagedImageBuildEnv(t, 0, infogrpc.ServiceInfoStatus_Healthy)
	env.store.ManagedImageSources = []string{"test-disk"}
	owner, key := env.apiKeyTeam(t, "")

	build := decodeV3TemplateBuild(t, env.post(t, "/v3/templates", `{"name":"public-path"}`, key))
	path := buildStartV2Path(&build)
	require.Equal(t, http.StatusBadRequest, env.post(t, path, `{"managedImage":"`+managedImage+`"}`, key).Code)
	require.Empty(t, client.createRequests())

	response := env.post(t, path, `{"fromImage":"`+managedImage+`"}`, key)
	require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())

	service := NewTemplateBuildsService(env.store)
	serviceBuild, err := service.RequestBuild(t.Context(), owner, templatebuilds.RequestBuildRequest{})
	require.NoError(t, err)
	require.NoError(t, service.StartBuild(t.Context(), owner, serviceBuild.TemplateID, serviceBuild.BuildID, templatebuilds.StartBuildRequest{
		FromImage: managedImage,
	}))

	creates := client.createRequests()
	require.Len(t, creates, 2)
	for _, req := range creates {
		assert.Equal(t, managedImage, req.GetTemplate().GetFromImage())
		assert.Empty(t, req.GetTemplate().GetManagedImage())
	}
}
