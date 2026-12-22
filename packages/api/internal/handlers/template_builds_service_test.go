package handlers

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	templatemanager "github.com/e2b-dev/infra/packages/api/internal/template-manager"
	"github.com/e2b-dev/infra/packages/api/pkg/templatebuilds"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	templatemanagergrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redisutils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

const buildFilesHash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// buildServiceClient records what the API sends to the builder and fails
// the build on the first status poll so the background sync ends.
type buildServiceClient struct {
	templatemanagergrpc.TemplateServiceClient

	mu         sync.Mutex
	creates    []*templatemanagergrpc.TemplateCreateRequest
	deletes    []*templatemanagergrpc.TemplateBuildDeleteRequest
	uploads    []*templatemanagergrpc.InitLayerFileUploadRequest
	onCreate   func(context.Context, *templatemanagergrpc.TemplateCreateRequest) error
	statusGate <-chan struct{}
}

func (c *buildServiceClient) TemplateCreate(ctx context.Context, in *templatemanagergrpc.TemplateCreateRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.mu.Lock()
	c.creates = append(c.creates, in)
	onCreate := c.onCreate
	c.mu.Unlock()
	if onCreate != nil {
		if err := onCreate(ctx, in); err != nil {
			return nil, err
		}
	}

	return &emptypb.Empty{}, nil
}

func (c *buildServiceClient) TemplateBuildDelete(_ context.Context, in *templatemanagergrpc.TemplateBuildDeleteRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.deletes = append(c.deletes, in)

	return &emptypb.Empty{}, nil
}

func (c *buildServiceClient) TemplateBuildStatus(ctx context.Context, _ *templatemanagergrpc.TemplateStatusRequest, _ ...grpc.CallOption) (*templatemanagergrpc.TemplateBuildStatusResponse, error) {
	c.mu.Lock()
	gate := c.statusGate
	c.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	return &templatemanagergrpc.TemplateBuildStatusResponse{
		Status: templatemanagergrpc.TemplateBuildState_Failed,
		Reason: &templatemanagergrpc.TemplateBuildStatusReason{Message: "test builder"},
	}, nil
}

func (c *buildServiceClient) InitLayerFileUpload(_ context.Context, in *templatemanagergrpc.InitLayerFileUploadRequest, _ ...grpc.CallOption) (*templatemanagergrpc.InitLayerFileUploadResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.uploads = append(c.uploads, in)

	return &templatemanagergrpc.InitLayerFileUploadResponse{
		Present: false,
		Url:     new("https://bucket.example/signed"),
		Headers: map[string]string{"x-upload": "1"},
	}, nil
}

func (c *buildServiceClient) createRequests() []*templatemanagergrpc.TemplateCreateRequest {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.creates
}

func (c *buildServiceClient) deleteRequests() []*templatemanagergrpc.TemplateBuildDeleteRequest {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.deletes
}

func (c *buildServiceClient) uploadRequests() []*templatemanagergrpc.InitLayerFileUploadRequest {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.uploads
}

type buildServiceFixture struct {
	db      *testutils.Database
	api     *APIStore
	client  *buildServiceClient
	service *TemplateBuildsService
	teamID  uuid.UUID
}

func newBuildServiceFixture(t *testing.T) buildServiceFixture {
	t.Helper()

	db := testutils.SetupDatabase(t)
	redisClient := redisutils.SetupInstance(t)
	flags, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
	require.NoError(t, err)
	posthog, err := analyticscollector.NewPosthogClient(t.Context(), "")
	require.NoError(t, err)
	authService, err := authservice.NewAuthService(t.Context(), redisClient, db.AuthDB, auth.ProviderConfig{}, http.DefaultClient)
	require.NoError(t, err)

	client := &buildServiceClient{}
	store := &APIStore{
		sqlcDB:              db.SqlcClient,
		authService:         authService,
		redisClient:         redisClient,
		templateCache:       templatecache.NewTemplateCache(db.SqlcClient, redisClient),
		templateBuildsCache: templatecache.NewTemplateBuildCache(db.SqlcClient, redisClient),
		featureFlags:        flags,
		posthog:             posthog,
	}
	pool := clusters.NewTestPool(clusters.NewTestBuilderCluster(consts.LocalClusterID, clusters.TestBuilder{Version: "0.1.0", Client: &clusters.GRPCClient{Template: client}}))
	store.templateManager, err = templatemanager.New(db.SqlcClient, pool, store.templateBuildsCache, store.templateCache, flags)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx := context.WithoutCancel(t.Context())
		require.NoError(t, store.templateManager.Close(ctx))
		require.NoError(t, store.templateCache.Close(ctx))
		require.NoError(t, store.templateBuildsCache.Close(ctx))
		require.NoError(t, authService.Close(ctx))
		require.NoError(t, flags.Close(ctx))
	})

	return buildServiceFixture{
		db:      db,
		api:     store,
		client:  client,
		service: NewTemplateBuildsService(store),
		teamID:  testutils.CreateTestTeam(t, db),
	}
}

func (f buildServiceFixture) requestBuild(t *testing.T, teamID uuid.UUID, templateID string) templatebuilds.Build {
	t.Helper()

	build, err := f.service.RequestBuild(t.Context(), teamID, templatebuilds.RequestBuildRequest{TemplateID: templateID})
	require.NoError(t, err)

	return build
}

func (f buildServiceFixture) block(t *testing.T, teamID uuid.UUID) {
	t.Helper()

	require.NoError(t, f.db.AuthDB.TestsRawSQL(t.Context(), "UPDATE public.teams SET is_blocked = true, blocked_reason = 'unpaid' WHERE id = $1", teamID))
	require.NoError(t, f.api.authService.InvalidateTeamCache(t.Context(), teamID))
}

func requireServiceRefusal(t *testing.T, err error, code int, sentinel error) {
	t.Helper()

	apiErr, ok := errors.AsType[*api.APIError](err)
	require.True(t, ok, "%T: %v", err, err)
	assert.Equal(t, code, apiErr.Code, apiErr.ClientMsg)
	if sentinel != nil {
		require.ErrorIs(t, apiErr.Err, sentinel)
	}
}

func templateSource(t *testing.T, db *testutils.Database, templateID string) (source string, public bool, buildCount int32) {
	t.Helper()

	require.NoError(t, db.SqlcClient.TestsRawSQLQuery(t.Context(), "SELECT source, public, build_count FROM public.envs WHERE id = $1", func(rows pgx.Rows) error {
		require.True(t, rows.Next())

		return rows.Scan(&source, &public, &buildCount)
	}, templateID))

	return source, public, buildCount
}

// namedSave is a sandbox's build under a named snapshot's record.
type namedSave struct {
	buildID  uuid.UUID
	recordID string
	// name is the reference that a start resolves to the build.
	name string
}

// saveSandbox saves a new sandbox of the team and returns its build.
func (f buildServiceFixture) saveSandbox(t *testing.T) (sandboxID string, buildID uuid.UUID) {
	t.Helper()

	sandboxID = id.Generate()
	saved := testutils.UpsertTestSnapshot(t, t.Context(), f.db, "snapshot-"+sandboxID, sandboxID, f.teamID, testutils.CreateTestTemplate(t, f.db, f.teamID))

	return sandboxID, saved.BuildID
}

// nameSandboxBuild saves a sandbox of the team and names the save: a named
// snapshot's record whose default tag points at the sandbox's build.
func (f buildServiceFixture) nameSandboxBuild(t *testing.T, alias string) namedSave {
	t.Helper()

	ctx := t.Context()
	teamSlug := testutils.GetTeamSlug(t, ctx, f.db, f.teamID)
	sandboxID, buildID := f.saveSandbox(t)
	recordID, err := f.db.SqlcClient.CreateSnapshotTemplateEnv(ctx, queries.CreateSnapshotTemplateEnvParams{
		SnapshotID: id.Generate(),
		TeamID:     f.teamID,
		SandboxID:  sandboxID,
		BuildID:    &buildID,
		Tag:        id.DefaultTag,
	})
	require.NoError(t, err)
	testutils.CreateTestTemplateAliasWithName(t, f.db, recordID, alias, &teamSlug)

	return namedSave{buildID: buildID, recordID: recordID, name: id.WithNamespace(teamSlug, alias)}
}

func parentBuildID(t *testing.T, ctx context.Context, db *testutils.Database, buildID uuid.UUID) *uuid.UUID {
	t.Helper()

	var parent *uuid.UUID
	require.NoError(t, db.SqlcClient.TestsRawSQLQuery(ctx, "SELECT parent_build_id FROM public.env_builds WHERE id = $1", func(rows pgx.Rows) error {
		require.True(t, rows.Next())

		return rows.Scan(&parent)
	}, buildID))

	return parent
}

func TestTemplateBuildsRequestBuild(t *testing.T) {
	t.Parallel()

	t.Run("a new build registers a private template of the team", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")
		assert.Equal(t, templatebuilds.StatusWaiting, build.Status)

		source, public, _ := templateSource(t, f.db, build.TemplateID)
		assert.Equal(t, "template", source)
		assert.False(t, public)
		row, err := f.db.SqlcClient.GetTemplateBuildWithTemplate(t.Context(), queries.GetTemplateBuildWithTemplateParams{TemplateID: build.TemplateID, BuildID: build.BuildID})
		require.NoError(t, err)
		assert.Equal(t, f.teamID, row.ActiveEnv.TeamID)
		assert.Equal(t, dbtypes.BuildStatusGroupPending, row.EnvBuild.StatusGroup)
	})

	t.Run("a second request reuses the template with a new build", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		first := f.requestBuild(t, f.teamID, "")
		second := f.requestBuild(t, f.teamID, first.TemplateID)

		assert.Equal(t, first.TemplateID, second.TemplateID)
		assert.NotEqual(t, first.BuildID, second.BuildID)
		source, _, buildCount := templateSource(t, f.db, first.TemplateID)
		assert.Equal(t, "template", source)
		assert.Equal(t, int32(2), buildCount)
		row, err := f.db.SqlcClient.GetTemplateBuildWithTemplate(t.Context(), queries.GetTemplateBuildWithTemplateParams{TemplateID: second.TemplateID, BuildID: second.BuildID})
		require.NoError(t, err)
		assert.Equal(t, dbtypes.BuildStatusGroupPending, row.EnvBuild.StatusGroup)
	})

	t.Run("a keyed retry answers the recorded build", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		req := templatebuilds.RequestBuildRequest{Key: "build-1"}
		first, err := f.service.RequestBuild(t.Context(), f.teamID, req)
		require.NoError(t, err)
		retry, err := f.service.RequestBuild(t.Context(), f.teamID, req)
		require.NoError(t, err)
		assert.Equal(t, first, retry)

		var templates, builds int64
		require.NoError(t, f.db.SqlcClient.TestsRawSQLQuery(t.Context(), "SELECT (SELECT count(*) FROM public.envs WHERE team_id = $1), (SELECT count(*) FROM public.env_builds WHERE team_id = $1)", func(rows pgx.Rows) error {
			require.True(t, rows.Next())

			return rows.Scan(&templates, &builds)
		}, f.teamID))
		assert.Equal(t, int64(1), templates)
		assert.Equal(t, int64(1), builds)

		_, err = f.service.RequestBuild(t.Context(), f.teamID, templatebuilds.RequestBuildRequest{Key: "build-1", CPUCount: new(int32(2))})
		requireServiceRefusal(t, err, http.StatusConflict, nil)
	})

	t.Run("a template that is not a template of the team is not found", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		otherTeams := f.requestBuild(t, testutils.CreateTestTeam(t, f.db), "").TemplateID

		for _, templateID := range []string{otherTeams, "missing-" + id.Generate()} {
			_, err := f.service.RequestBuild(t.Context(), f.teamID, templatebuilds.RequestBuildRequest{TemplateID: templateID})
			requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)
		}
		_, _, buildCount := templateSource(t, f.db, otherTeams)
		assert.Equal(t, int32(1), buildCount)
	})

	t.Run("a size above the team's limits is refused", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		_, err := f.service.RequestBuild(t.Context(), f.teamID, templatebuilds.RequestBuildRequest{CPUCount: new(int32(1024))})
		requireServiceRefusal(t, err, http.StatusBadRequest, nil)
	})

	t.Run("a blocked team is refused", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		f.block(t, f.teamID)
		_, err := f.service.RequestBuild(t.Context(), f.teamID, templatebuilds.RequestBuildRequest{})
		requireServiceRefusal(t, err, http.StatusForbidden, templatebuilds.ErrTeamBlocked)
	})
}

func TestTemplateBuildsGetBuildStatus(t *testing.T) {
	t.Parallel()

	f := newBuildServiceFixture(t)
	ctx := t.Context()
	build := f.requestBuild(t, f.teamID, "")

	status, err := f.service.GetBuildStatus(ctx, f.teamID, build.TemplateID, build.BuildID)
	require.NoError(t, err)
	assert.Equal(t, templatebuilds.BuildStatus{TemplateID: build.TemplateID, BuildID: build.BuildID, Status: templatebuilds.StatusWaiting}, status)

	require.NoError(t, f.db.SqlcClient.TestsRawSQL(ctx, `UPDATE public.env_builds SET status_group = 'failed', reason = '{"message":"step failed","step":"2"}' WHERE id = $1`, build.BuildID))
	status, err = f.service.GetBuildStatus(ctx, f.teamID, build.TemplateID, build.BuildID)
	require.NoError(t, err)
	assert.Equal(t, templatebuilds.StatusError, status.Status)
	assert.Equal(t, &templatebuilds.Reason{Message: "step failed", Step: "2"}, status.Reason)

	const internalFailure = "rpc error: code = Unavailable desc = internal node 10.0.0.5"
	for _, reason := range []string{`{"message":"` + internalFailure + `"}`, `{"message":"` + internalFailure + `","step":""}`} {
		require.NoError(t, f.db.SqlcClient.TestsRawSQL(ctx, `UPDATE public.env_builds SET reason = $2 WHERE id = $1`, build.BuildID, reason))
		status, err = f.service.GetBuildStatus(ctx, f.teamID, build.TemplateID, build.BuildID)
		require.NoError(t, err)
		assert.Equal(t, templatebuilds.StatusError, status.Status)
		assert.Equal(t, &templatebuilds.Reason{Message: "template build failed"}, status.Reason, reason)
		assert.NotContains(t, status.Reason.Message, "10.0.0.5")
	}

	_, err = f.service.GetBuildStatus(ctx, testutils.CreateTestTeam(t, f.db), build.TemplateID, build.BuildID)
	requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)

	_, err = f.service.GetBuildStatus(ctx, f.teamID, build.TemplateID, uuid.New())
	requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrBuildNotFound)

	f.block(t, f.teamID)
	_, err = f.service.GetBuildStatus(ctx, f.teamID, build.TemplateID, build.BuildID)
	require.NoError(t, err)
}

func TestTemplateBuildsInitFileUpload(t *testing.T) {
	t.Parallel()

	t.Run("the upload is requested from a builder for the team", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")

		upload, err := f.service.InitFileUpload(t.Context(), f.teamID, build.TemplateID, buildFilesHash)
		require.NoError(t, err)
		assert.Equal(t, templatebuilds.FileUpload{URL: "https://bucket.example/signed", Headers: map[string]string{"x-upload": "1"}}, upload)
		requests := f.client.uploadRequests()
		require.Len(t, requests, 1)
		assert.Equal(t, build.TemplateID, requests[0].GetTemplateID())
		assert.Equal(t, buildFilesHash, requests[0].GetHash())
		assert.Equal(t, f.teamID.String(), requests[0].GetCacheScope())
	})

	t.Run("refusals reach no builder", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")

		_, err := f.service.InitFileUpload(t.Context(), f.teamID, build.TemplateID, "not-a-hash")
		requireServiceRefusal(t, err, http.StatusBadRequest, nil)
		_, err = f.service.InitFileUpload(t.Context(), f.teamID, "missing-"+id.Generate(), buildFilesHash)
		requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)
		_, err = f.service.InitFileUpload(t.Context(), testutils.CreateTestTeam(t, f.db), build.TemplateID, buildFilesHash)
		requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)
		f.block(t, f.teamID)
		_, err = f.service.InitFileUpload(t.Context(), f.teamID, build.TemplateID, buildFilesHash)
		requireServiceRefusal(t, err, http.StatusForbidden, templatebuilds.ErrTeamBlocked)

		assert.Empty(t, f.client.uploadRequests())
	})
}

func TestTemplateBuildsStartBuild(t *testing.T) {
	t.Parallel()

	t.Run("the waiting build is sent to the builder", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")

		err := f.service.StartBuild(t.Context(), f.teamID, build.TemplateID, build.BuildID, templatebuilds.StartBuildRequest{
			FromImage: "alpine",
			Steps:     []templatebuilds.Step{{Type: "COPY", Args: []string{"src", "/app"}, FilesHash: new(buildFilesHash)}},
			StartCmd:  "run",
			ReadyCmd:  "ready",
		})
		require.NoError(t, err)

		creates := f.client.createRequests()
		require.Len(t, creates, 1)
		created := creates[0]
		assert.Equal(t, f.teamID.String(), created.GetCacheScope())
		tmpl := created.GetTemplate()
		assert.Equal(t, build.TemplateID, tmpl.GetTemplateID())
		assert.Equal(t, build.BuildID.String(), tmpl.GetBuildID())
		assert.Equal(t, "alpine", tmpl.GetFromImage())
		assert.Equal(t, "run", tmpl.GetStartCommand())
		assert.Equal(t, "ready", tmpl.GetReadyCommand())
		require.Len(t, tmpl.GetSteps(), 1)
		assert.Equal(t, "COPY", tmpl.GetSteps()[0].GetType())
		assert.Equal(t, []string{"src", "/app"}, tmpl.GetSteps()[0].GetArgs())
		assert.Equal(t, buildFilesHash, tmpl.GetSteps()[0].GetFilesHash())
	})

	t.Run("a build from a template is sent with the resolved base build", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		ctx := t.Context()
		teamSlug := testutils.GetTeamSlug(t, ctx, f.db, f.teamID)
		baseID := testutils.CreateTestTemplate(t, f.db, f.teamID)
		testutils.CreateTestTemplateAliasWithName(t, f.db, baseID, "base-template", &teamSlug)
		baseBuildID := testutils.CreateTestBuild(t, ctx, f.db, baseID, dbtypes.BuildStatusGroupReady)
		testutils.CreateTestBuildAssignment(t, ctx, f.db, baseID, baseBuildID, "v1")
		fromTemplate := id.WithTag(id.WithNamespace(teamSlug, "base-template"), "v1")
		build := f.requestBuild(t, f.teamID, "")

		err := f.service.StartBuild(ctx, f.teamID, build.TemplateID, build.BuildID, templatebuilds.StartBuildRequest{
			FromTemplate: fromTemplate,
			Steps:        []templatebuilds.Step{{Type: "RUN", Args: []string{"true"}}},
		})
		require.NoError(t, err)

		creates := f.client.createRequests()
		require.Len(t, creates, 1)
		tmpl := creates[0].GetTemplate()
		assert.Empty(t, tmpl.GetFromImage())
		require.NotNil(t, tmpl.GetFromTemplate())
		assert.Equal(t, fromTemplate, tmpl.GetFromTemplate().GetAlias())
		assert.Equal(t, baseBuildID.String(), tmpl.GetFromTemplate().GetBuildID())
	})

	t.Run("a build from a named snapshot records the sandbox's build before a builder is asked", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		saved := f.nameSandboxBuild(t, "saved-sandbox")
		build := f.requestBuild(t, f.teamID, "")
		var recordedAtCreate *uuid.UUID
		f.client.onCreate = func(ctx context.Context, _ *templatemanagergrpc.TemplateCreateRequest) error {
			recordedAtCreate = parentBuildID(t, ctx, f.db, build.BuildID)

			return nil
		}

		err := f.service.StartBuild(t.Context(), f.teamID, build.TemplateID, build.BuildID, templatebuilds.StartBuildRequest{FromTemplate: saved.name})
		require.NoError(t, err)

		creates := f.client.createRequests()
		require.Len(t, creates, 1)
		assert.Equal(t, saved.buildID.String(), creates[0].GetTemplate().GetFromTemplate().GetBuildID())
		assert.Equal(t, &saved.buildID, recordedAtCreate)
	})

	t.Run("the builder is sent the build that was recorded, also when the name moves before the claim", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		ctx := t.Context()
		saved := f.nameSandboxBuild(t, "saved-sandbox")
		build := f.requestBuild(t, f.teamID, "")

		// The start waits at its claim, which comes after its lookup.
		_, holdTx, err := f.db.SqlcClient.WithTx(ctx)
		require.NoError(t, err)
		defer func() { _ = holdTx.Rollback(context.WithoutCancel(ctx)) }()
		_, err = holdTx.Exec(ctx, "SELECT 1 FROM public.env_builds WHERE id = $1 FOR UPDATE", build.BuildID)
		require.NoError(t, err)
		var startErr error
		startCtx, stopStart := context.WithCancel(ctx)
		started := make(chan struct{})
		go func() {
			defer close(started)

			startErr = f.service.StartBuild(startCtx, f.teamID, build.TemplateID, build.BuildID, templatebuilds.StartBuildRequest{FromTemplate: saved.name})
		}()
		// Whatever check fails, the start has ended before the fixture closes.
		defer func() {
			stopStart()
			<-started
		}()
		testutils.WaitForLockWait(t, f.db, "ClaimPendingTemplateBuild")

		_, later := f.saveSandbox(t)
		testutils.CreateTestBuildAssignment(t, ctx, f.db, saved.recordID, later, id.DefaultTag)
		teamSlug := testutils.GetTeamSlug(t, ctx, f.db, f.teamID)
		require.Eventually(t, func() bool {
			f.api.templateCache.InvalidateSnapshotTemplate(ctx, saved.recordID)
			request, err := f.api.templateManager.PrepareTemplate(ctx, templatemanager.CreateTemplateInput{
				TeamID:     f.teamID,
				TeamSlug:   teamSlug,
				TemplateID: build.TemplateID,
				BuildID:    build.BuildID,
				Source:     templatemanager.TemplateParentSource{Alias: saved.name},
			})

			return err == nil && request.GetTemplate().GetFromTemplate().GetBuildID() == later.String()
		}, 5*time.Second, 10*time.Millisecond, "a lookup made now resolves the later save")
		require.NoError(t, holdTx.Commit(ctx))

		select {
		case <-started:
			require.NoError(t, startErr)
		case <-time.After(5 * time.Second):
			require.Fail(t, "the start did not finish after the row was released")
		}
		creates := f.client.createRequests()
		require.Len(t, creates, 1)
		assert.Equal(t, saved.buildID.String(), creates[0].GetTemplate().GetFromTemplate().GetBuildID())
		assert.Equal(t, &saved.buildID, parentBuildID(t, ctx, f.db, build.BuildID))
	})

	t.Run("a missing parent fails the base step without dispatch", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")
		err := f.service.StartBuild(t.Context(), f.teamID, build.TemplateID, build.BuildID, templatebuilds.StartBuildRequest{FromTemplate: "missing-parent"})
		require.NoError(t, err)
		status, err := f.service.GetBuildStatus(t.Context(), f.teamID, build.TemplateID, build.BuildID)
		require.NoError(t, err)
		require.Equal(t, templatebuilds.StatusError, status.Status)
		require.NotNil(t, status.Reason)
		assert.Equal(t, "base", status.Reason.Step)
		assert.Empty(t, f.client.createRequests())
	})

	t.Run("a lost claim wraps ErrBuildAlreadyStarted while superseded does not", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		ctx := t.Context()
		team := templateClusterTeam(t, f.db, nil)
		team.ID = f.teamID

		// Caller loaded the row while pending, then another start claimed it first.
		claimed := f.requestBuild(t, f.teamID, "")
		pendingRow, apiErr := f.api.getTeamTemplateBuild(ctx, f.teamID, claimed.TemplateID, claimed.BuildID)
		require.Nil(t, apiErr)
		rows, err := f.db.SqlcClient.ClaimPendingTemplateBuild(ctx, queries.ClaimPendingTemplateBuildParams{
			BuildUuid:     claimed.BuildID,
			ClusterNodeID: new("builder-node"),
		})
		require.NoError(t, err)
		require.EqualValues(t, 1, rows)

		_, apiErr = f.api.startTemplateBuild(ctx, team, claimed.TemplateID, pendingRow.ActiveEnv.ClusterID, pendingRow.EnvBuild, templatemanager.OCIImageSource{Image: "alpine"}, "v2.0.0")
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusConflict, apiErr.Code)
		require.ErrorIs(t, apiErr.Err, templatebuilds.ErrBuildAlreadyStarted)

		err = f.service.StartBuild(ctx, f.teamID, claimed.TemplateID, claimed.BuildID, templatebuilds.StartBuildRequest{FromImage: "alpine"})
		requireServiceRefusal(t, err, http.StatusBadRequest, templatebuilds.ErrBuildAlreadyStarted)

		superseded := f.requestBuild(t, f.teamID, "")
		staleRow, apiErr := f.api.getTeamTemplateBuild(ctx, f.teamID, superseded.TemplateID, superseded.BuildID)
		require.Nil(t, apiErr)
		f.requestBuild(t, f.teamID, superseded.TemplateID)

		_, apiErr = f.api.startTemplateBuild(ctx, team, superseded.TemplateID, staleRow.ActiveEnv.ClusterID, staleRow.EnvBuild, templatemanager.OCIImageSource{Image: "alpine"}, "v2.0.0")
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusConflict, apiErr.Code)
		require.NotErrorIs(t, apiErr.Err, templatebuilds.ErrBuildAlreadyStarted)

		err = f.service.StartBuild(ctx, f.teamID, superseded.TemplateID, superseded.BuildID, templatebuilds.StartBuildRequest{FromImage: "alpine"})
		requireServiceRefusal(t, err, http.StatusBadRequest, nil)
		require.NotErrorIs(t, err, templatebuilds.ErrBuildAlreadyStarted)
	})

	t.Run("refusals reach no builder", func(t *testing.T) {
		t.Parallel()

		f := newBuildServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")
		other := f.requestBuild(t, f.teamID, "")
		start := templatebuilds.StartBuildRequest{FromImage: "alpine"}

		err := f.service.StartBuild(t.Context(), f.teamID, build.TemplateID, build.BuildID, templatebuilds.StartBuildRequest{})
		requireServiceRefusal(t, err, http.StatusBadRequest, nil)
		err = f.service.StartBuild(t.Context(), f.teamID, build.TemplateID, build.BuildID, templatebuilds.StartBuildRequest{FromImage: "alpine", FromTemplate: "base-template"})
		requireServiceRefusal(t, err, http.StatusBadRequest, nil)
		err = f.service.StartBuild(t.Context(), f.teamID, "missing-"+id.Generate(), build.BuildID, start)
		requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)
		err = f.service.StartBuild(t.Context(), testutils.CreateTestTeam(t, f.db), build.TemplateID, build.BuildID, start)
		requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)
		err = f.service.StartBuild(t.Context(), f.teamID, build.TemplateID, other.BuildID, start)
		requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrBuildNotFound)
		f.block(t, f.teamID)
		err = f.service.StartBuild(t.Context(), f.teamID, build.TemplateID, build.BuildID, start)
		requireServiceRefusal(t, err, http.StatusForbidden, templatebuilds.ErrTeamBlocked)

		assert.Empty(t, f.client.createRequests())
	})
}
