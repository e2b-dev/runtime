package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	dbmodule "github.com/e2b-dev/infra/packages/api/internal/db"
	authqueries "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth/queries"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/outbox"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	sharedauth "github.com/e2b-dev/infra/packages/auth/pkg/auth"
	trustbindingsmocks "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/trustbindings/management/clienttests"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/webhooks/management/clienttests"
	"github.com/e2b-dev/infra/packages/shared/pkg/keys"
	redisutils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

func TestDeleteProjectQueuesOneWebhookRetirementWithoutCallingBackend(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	project := testutils.CreateTestTeam(t, db)
	store.webhookManagement = clienttests.NewMockWebhookManagementServiceClient(t)
	for range 2 {
		require.Equal(t, http.StatusNoContent, callDeleteProject(t, store, project).Code)
	}
	deleted, err := store.IsProjectDeleted(t.Context(), project)
	require.NoError(t, err)
	require.True(t, deleted)
	got, err := store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(outbox.RetireProjectWebhooks{}.Kind()))
	require.NoError(t, err)
	require.Len(t, got.Jobs, 1)
	require.JSONEq(t, `{"project_id":"`+project.String()+`"}`, string(got.Jobs[0].EncodedArgs))
	require.Equal(t, 1, teardownJobs(t, db, project))
}

func TestDeleteProjectQueuesOneTrustBindingDeletion(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	project := testutils.CreateTestTeam(t, db)
	store.trustBindings = trustbindingsmocks.NewMockTrustBindingManagementServiceClient(t)
	for range 2 {
		require.Equal(t, http.StatusNoContent, callDeleteProject(t, store, project).Code)
	}

	got, err := store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(outbox.DeleteProjectTrustBindings{}.Kind()))
	require.NoError(t, err)
	require.Len(t, got.Jobs, 1)
	require.JSONEq(t, `{"project_id":"`+project.String()+`"}`, string(got.Jobs[0].EncodedArgs))
}

func TestDeleteProjectWithoutTrustBindingsBackendQueuesNoDeletion(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	project := testutils.CreateTestTeam(t, db)
	require.Equal(t, http.StatusNoContent, callDeleteProject(t, store, project).Code)

	got, err := store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(outbox.DeleteProjectTrustBindings{}.Kind()))
	require.NoError(t, err)
	require.Empty(t, got.Jobs)
}

func TestWebhookEnqueueFailureRollsBackProjectDeletion(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	project := testutils.CreateTestTeam(t, db)
	rejected := false
	rejectRetirement := river.HookInsertBeginFunc(func(ctx context.Context, params *rivertype.JobInsertParams) error {
		if _, ok := params.Args.(outbox.RetireProjectWebhooks); ok {
			rejected = true

			return errors.New("webhook retirement insert failed")
		}

		return ctx.Err()
	})
	client, err := river.NewClient(riverpgxv5.New(db.SqlcClient.Pool()), &river.Config{
		Schema:  dbmodule.RiverSchema,
		Plugins: []rivertype.Plugin{rejectRetirement},
	})
	require.NoError(t, err)
	store.riverClient = client
	store.webhookManagement = clienttests.NewMockWebhookManagementServiceClient(t)

	require.Equal(t, http.StatusInternalServerError, callDeleteProject(t, store, project).Code)
	require.True(t, rejected)
	deleted, err := store.IsProjectDeleted(t.Context(), project)
	require.NoError(t, err)
	require.False(t, deleted)
	require.Zero(t, teardownJobs(t, db, project))
}

func TestDeleteProjectSoftDeletesItAndEnqueuesItsTeardown(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	store, _ := newManagementStore(t, db)
	projectID := testutils.CreateTestTeam(t, db)
	clusterID := uuid.New()
	insertCluster(t, db, clusterID, false)
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `UPDATE public.teams SET cluster_id = $2 WHERE id = $1`, projectID, clusterID))
	addProjectMember(t, db, projectID)
	addProjectAPIKey(t, db, projectID)
	publicTemplate := testutils.CreateTestTemplate(t, db, projectID)
	privateTemplate := testutils.CreateTestTemplate(t, db, projectID)
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `UPDATE public.envs SET public = false WHERE id = $1`, privateTemplate))
	testutils.CreateTestTemplateAlias(t, db, privateTemplate)
	snapshot := testutils.UpsertTestSnapshot(t, ctx, db, "snapshot-"+uuid.NewString(), "sandbox-"+uuid.NewString(), projectID, publicTemplate)

	response := callDeleteProject(t, store, projectID)

	require.Equal(t, http.StatusNoContent, response.Code, response.Body.String())
	var blocked, deleted bool
	var reason string
	var cluster *uuid.UUID
	queryRow(t, db, `SELECT is_blocked, deleted_at IS NOT NULL, blocked_reason, cluster_id FROM public.teams WHERE id = $1`,
		[]any{projectID}, &blocked, &deleted, &reason, &cluster)
	require.True(t, blocked)
	require.True(t, deleted)
	require.Equal(t, projectDeletionReason, reason)
	requireProjectScrubbed(t, db, projectID)
	require.Nil(t, cluster)
	for templateID, wantDeleted := range map[string]bool{publicTemplate: true, privateTemplate: true, snapshot.TemplateID: true} {
		var envDeleted bool
		queryRow(t, db, `SELECT deleted_at IS NOT NULL FROM public.envs WHERE id = $1`, []any{templateID}, &envDeleted)
		require.Equal(t, wantDeleted, envDeleted, templateID)
	}
	var aliases int
	queryRow(t, db, `SELECT count(*) FROM public.env_aliases WHERE env_id = $1`, []any{privateTemplate}, &aliases)
	require.Zero(t, aliases, "a deleted template releases its aliases")
	hashes, err := db.AuthDB.GetTeamAPIKeyHashes(ctx, projectID)
	require.NoError(t, err)
	require.Empty(t, hashes)
	members, err := db.AuthDB.GetTeamMemberIDs(ctx, projectID)
	require.NoError(t, err)
	require.Empty(t, members)
	require.Equal(t, 1, teardownJobs(t, db, projectID))
	retirements, err := store.riverClient.JobList(ctx, river.NewJobListParams().Kinds(outbox.RetireProjectWebhooks{}.Kind()))
	require.NoError(t, err)
	require.Empty(t, retirements.Jobs)
}

// A retry answers 204 again. While the first teardown is open the enqueue is a
// no-op; once it finished, a new teardown catches anything created since.
func TestDeleteProjectRetryEnqueuesTeardownOnlyWhenNoneIsOpen(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	projectID := testutils.CreateTestTeam(t, db)
	require.Equal(t, http.StatusNoContent, callDeleteProject(t, store, projectID).Code)

	retry := callDeleteProject(t, store, projectID)

	require.Equal(t, http.StatusNoContent, retry.Code, retry.Body.String())
	require.Equal(t, 1, teardownJobs(t, db, projectID))

	require.NoError(t, db.SqlcClient.TestsRawSQL(t.Context(),
		`UPDATE river.river_job SET state = 'completed', finalized_at = now() WHERE args->>'team_id' = $1`, projectID.String()))

	again := callDeleteProject(t, store, projectID)

	require.Equal(t, http.StatusNoContent, again.Code, again.Body.String())
	require.Equal(t, 2, teardownJobs(t, db, projectID))
}

// Writes can land just after the deletion commits: a sandbox that pauses before
// its teardown leaves a snapshot, and a delivery that passed its deleted-project
// check before the commit can add a member, rename the project, assign a
// cluster or rewrite the block reason. A retry repairs all of it, scrubbing the
// project again, without moving the deletion's time.
func TestDeleteProjectRetryRepairsWhatRacedTheDeletion(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	store, _ := newManagementStore(t, db)
	projectID := testutils.CreateTestTeam(t, db)
	baseTemplate := testutils.CreateTestTemplate(t, db, projectID)
	require.Equal(t, http.StatusNoContent, callDeleteProject(t, store, projectID).Code)
	var firstDeletedAt time.Time
	queryRow(t, db, `SELECT deleted_at FROM public.teams WHERE id = $1`, []any{projectID}, &firstDeletedAt)
	lateSnapshot := testutils.UpsertTestSnapshot(t, ctx, db, "snapshot-"+uuid.NewString(), "sandbox-"+uuid.NewString(), projectID, baseTemplate)
	addProjectAPIKey(t, db, projectID)
	addProjectMember(t, db, projectID)
	clusterID := uuid.New()
	insertCluster(t, db, clusterID, false)
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx,
		`UPDATE public.teams SET blocked_reason = 'raced block', cluster_id = $2,
		name = 'raced', slug = $3, email = 'raced@example.test' WHERE id = $1`, projectID, clusterID, "raced-"+projectID.String()[:8]))

	retry := callDeleteProject(t, store, projectID)

	require.Equal(t, http.StatusNoContent, retry.Code, retry.Body.String())
	var snapshotDeleted bool
	queryRow(t, db, `SELECT deleted_at IS NOT NULL FROM public.envs WHERE id = $1`, []any{lateSnapshot.TemplateID}, &snapshotDeleted)
	require.True(t, snapshotDeleted)
	hashes, err := db.AuthDB.GetTeamAPIKeyHashes(ctx, projectID)
	require.NoError(t, err)
	require.Empty(t, hashes)
	members, err := db.AuthDB.GetTeamMemberIDs(ctx, projectID)
	require.NoError(t, err)
	require.Empty(t, members)
	var deletedAt time.Time
	var reason string
	var cluster *uuid.UUID
	queryRow(t, db, `SELECT deleted_at, blocked_reason, cluster_id FROM public.teams WHERE id = $1`,
		[]any{projectID}, &deletedAt, &reason, &cluster)
	require.Equal(t, firstDeletedAt, deletedAt)
	require.Equal(t, projectDeletionReason, reason)
	requireProjectScrubbed(t, db, projectID)
	require.Nil(t, cluster)
}

// A key created while the deletion was in flight survives its key cleanup until
// the next retry; API-key auth refuses it meanwhile instead of authorizing a
// merely blocked team.
func TestDeleteProjectLeavesALateKeyRefusedByAuth(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	auth, err := authservice.NewAuthService(ctx, redisutils.SetupInstance(t), db.AuthDB, sharedauth.ProviderConfig{}, http.DefaultClient)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, auth.Close(context.WithoutCancel(ctx))) })
	store, _ := newManagementStore(t, db)
	store.authService = auth
	store.projectAuthCache = auth
	projectID := testutils.CreateTestTeam(t, db)
	require.Equal(t, http.StatusNoContent, callDeleteProject(t, store, projectID).Code)
	lateKey := addProjectAPIKey(t, db, projectID)
	ginCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ginCtx.Request = httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)

	_, apiErr := auth.ValidateAPIKey(ctx, ginCtx, lateKey.PrefixedRawValue)

	require.NotNil(t, apiErr)
	require.Equal(t, http.StatusForbidden, apiErr.Code)
	require.Equal(t, "team is deleted", apiErr.ClientMsg)
}

// Deletion releases the slug, so a new project can take it, and that project
// can be deleted in turn without its scrubbed slug colliding.
func TestDeleteProjectReleasesTheSlugForReuse(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store, _ := newManagementStore(t, db)
	slug := "reused-" + uuid.NewString()[:8]
	for range 2 {
		projectID := testutils.CreateTestTeam(t, db)
		require.NoError(t, db.SqlcClient.TestsRawSQL(t.Context(), `UPDATE public.teams SET slug = $2 WHERE id = $1`, projectID, slug))

		response := callDeleteProject(t, store, projectID)

		require.Equal(t, http.StatusNoContent, response.Code, response.Body.String())
		requireProjectScrubbed(t, db, projectID)
	}
}

func TestDeleteProjectAnswersNotFoundForAnUnknownProject(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	projectID := uuid.New()

	store, _ := newManagementStore(t, db)

	response := callDeleteProject(t, store, projectID)

	require.Equal(t, http.StatusNotFound, response.Code, response.Body.String())
	require.Zero(t, teardownJobs(t, db, projectID))
}

// The teardown is enqueued in the deletion's transaction, so a deletion that
// fails leaves no job behind and changes nothing.
func TestDeleteProjectThatFailsLeavesNoTeardownJob(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	store, _ := newManagementStore(t, db)
	projectID := testutils.CreateTestTeam(t, db)
	addProjectAPIKey(t, db, projectID)
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `CREATE FUNCTION refuse_api_key_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'deletion unavailable'; END $$;
		CREATE TRIGGER refuse_api_key_delete BEFORE DELETE ON public.team_api_keys FOR EACH ROW EXECUTE FUNCTION refuse_api_key_delete();`))

	response := callDeleteProject(t, store, projectID)

	require.Equal(t, http.StatusInternalServerError, response.Code, response.Body.String())
	require.Zero(t, teardownJobs(t, db, projectID))
	var blocked, deleted bool
	queryRow(t, db, `SELECT is_blocked, deleted_at IS NOT NULL FROM public.teams WHERE id = $1`, []any{projectID}, &blocked, &deleted)
	require.False(t, blocked)
	require.False(t, deleted)
	hashes, err := db.AuthDB.GetTeamAPIKeyHashes(ctx, projectID)
	require.NoError(t, err)
	require.Len(t, hashes, 1)
}

// The deleted keys' cached entries are evicted, so a key that authorized just
// before the deletion stops authorizing right after it.
func TestDeleteProjectEvictsTheDeletedKeysCachedAuth(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	auth, err := authservice.NewAuthService(ctx, redisutils.SetupInstance(t), db.AuthDB, sharedauth.ProviderConfig{}, http.DefaultClient)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, auth.Close(context.WithoutCancel(ctx))) })
	store, _ := newManagementStore(t, db)
	store.authService = auth
	store.projectAuthCache = auth
	projectID := testutils.CreateTestTeam(t, db)
	key := addProjectAPIKey(t, db, projectID)
	memberID := uuid.New()
	require.NoError(t, db.AuthDB.UpsertPublicUser(ctx, memberID))
	require.NoError(t, db.AuthDB.CreateTeamMembership(ctx, authqueries.CreateTeamMembershipParams{
		UserID: memberID, TeamID: projectID,
	}))
	ginCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ginCtx.Request = httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil)
	_, apiErr := auth.ValidateAPIKey(ctx, ginCtx, key.PrefixedRawValue)
	require.Nil(t, apiErr)
	_, apiErr = auth.LookupAuthProviderTeam(ctx, memberID, projectID.String())
	require.Nil(t, apiErr)
	beforeTeam, err := auth.GetTeamByID(ctx, projectID)
	require.NoError(t, err)
	require.False(t, beforeTeam.IsBlocked)

	require.Equal(t, http.StatusNoContent, callDeleteProject(t, store, projectID).Code)

	evictions, err := store.riverClient.JobList(ctx, river.NewJobListParams().Kinds(outbox.EvictDeletedProjectAuthCache{}.Kind()))
	require.NoError(t, err)
	require.Len(t, evictions.Jobs, 1)
	var evictionArgs outbox.EvictDeletedProjectAuthCache
	require.NoError(t, json.Unmarshal(evictions.Jobs[0].EncodedArgs, &evictionArgs))
	require.Equal(t, projectID, evictionArgs.TeamID)
	require.Contains(t, evictionArgs.MemberIDs, memberID)
	require.Contains(t, evictionArgs.KeyHashes, key.HashedValue)

	_, apiErr = auth.ValidateAPIKey(ctx, ginCtx, key.PrefixedRawValue)
	require.NotNil(t, apiErr)
	require.Equal(t, http.StatusUnauthorized, apiErr.Code)
	_, apiErr = auth.LookupAuthProviderTeam(ctx, memberID, projectID.String())
	require.NotNil(t, apiErr)
	require.Equal(t, http.StatusUnauthorized, apiErr.Code)
	afterTeam, err := auth.GetTeamByID(ctx, projectID)
	require.NoError(t, err)
	require.True(t, afterTeam.IsBlocked)
	require.Error(t, sharedauth.CheckTeamBlocked(afterTeam))
}

type blockingProjectAuthCache struct {
	entered   chan struct{}
	remaining time.Duration
	hasDL     bool
	err       error
}

func (b *blockingProjectAuthCache) TryInvalidateProjectAuthCache(ctx context.Context, _ uuid.UUID, _ []uuid.UUID, _ []string) error {
	if dl, ok := ctx.Deadline(); ok {
		b.hasDL = true
		b.remaining = time.Until(dl)
	}
	if b.entered != nil {
		close(b.entered)
	}
	<-ctx.Done()
	b.err = ctx.Err()

	return b.err
}

func TestDeleteProjectBoundsInlineEvictionAndKeepsOutboxJob(t *testing.T) {
	t.Parallel()

	t.Run("stops inline eviction on caller cancel while keeping outbox job", func(t *testing.T) {
		t.Parallel()

		db := testutils.SetupDatabase(t)
		store, _ := newManagementStore(t, db)
		stub := &blockingProjectAuthCache{entered: make(chan struct{})}
		store.projectAuthCache = stub

		projectID := testutils.CreateTestTeam(t, db)
		key := addProjectAPIKey(t, db, projectID)
		memberID := uuid.New()
		require.NoError(t, db.AuthDB.UpsertPublicUser(t.Context(), memberID))
		require.NoError(t, db.AuthDB.CreateTeamMembership(t.Context(), authqueries.CreateTeamMembershipParams{
			UserID: memberID, TeamID: projectID,
		}))

		reqCtx, cancelReq := context.WithCancel(t.Context())
		defer cancelReq()
		go func() {
			<-stub.entered
			cancelReq()
		}()

		recorder := httptest.NewRecorder()
		ginCtx, _ := gin.CreateTestContext(recorder)
		ginCtx.Request = httptest.NewRequestWithContext(reqCtx, http.MethodDelete, "/unstable/management/projects/"+projectID.String(), nil)

		start := time.Now()
		store.ManagementDeleteProject(ginCtx, projectID)
		elapsed := time.Since(start)

		require.Equal(t, http.StatusNoContent, ginCtx.Writer.Status(), recorder.Body.String())
		require.True(t, stub.hasDL)
		require.LessOrEqual(t, stub.remaining, projectDeleteInlineEvictTimeout)
		require.ErrorIs(t, stub.err, context.Canceled)
		require.Less(t, elapsed, time.Second)

		evictions, err := store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(outbox.EvictDeletedProjectAuthCache{}.Kind()))
		require.NoError(t, err)
		require.Len(t, evictions.Jobs, 1)
		var evictionArgs outbox.EvictDeletedProjectAuthCache
		require.NoError(t, json.Unmarshal(evictions.Jobs[0].EncodedArgs, &evictionArgs))
		require.Equal(t, projectID, evictionArgs.TeamID)
		require.Contains(t, evictionArgs.MemberIDs, memberID)
		require.Contains(t, evictionArgs.KeyHashes, key.HashedValue)
	})

	t.Run("returns 204 promptly when inline eviction hits the shared budget", func(t *testing.T) {
		t.Parallel()

		db := testutils.SetupDatabase(t)
		store, _ := newManagementStore(t, db)
		stub := &blockingProjectAuthCache{}
		store.projectAuthCache = stub

		projectID := testutils.CreateTestTeam(t, db)
		start := time.Now()
		response := callDeleteProject(t, store, projectID)
		elapsed := time.Since(start)

		require.Equal(t, http.StatusNoContent, response.Code, response.Body.String())
		require.True(t, stub.hasDL)
		require.LessOrEqual(t, stub.remaining, projectDeleteInlineEvictTimeout)
		require.ErrorIs(t, stub.err, context.DeadlineExceeded)
		require.Less(t, elapsed, projectDeleteInlineEvictTimeout+time.Second)

		evictions, err := store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(outbox.EvictDeletedProjectAuthCache{}.Kind()))
		require.NoError(t, err)
		require.Len(t, evictions.Jobs, 1)
	})
}

func callDeleteProject(t *testing.T, store *APIStore, projectID uuid.UUID) *httptest.ResponseRecorder {
	t.Helper()

	return callManagement(t, store, http.MethodDelete, "/unstable/management/projects/"+projectID.String(), "")
}

func addProjectMember(t *testing.T, db *testutils.Database, projectID uuid.UUID) {
	t.Helper()

	userID := uuid.New()
	require.NoError(t, db.AuthDB.UpsertPublicUser(t.Context(), userID))
	require.NoError(t, db.AuthDB.CreateTeamMembership(t.Context(), authqueries.CreateTeamMembershipParams{
		UserID: userID, TeamID: projectID,
	}))
}

func addProjectAPIKey(t *testing.T, db *testutils.Database, projectID uuid.UUID) keys.Key {
	t.Helper()

	key, err := keys.GenerateKey(keys.ApiKeyPrefix)
	require.NoError(t, err)
	_, err = db.AuthDB.CreateTeamAPIKey(t.Context(), authqueries.CreateTeamAPIKeyParams{
		TeamID: projectID, ApiKeyHash: key.HashedValue, ApiKeyPrefix: key.Masked.Prefix,
		ApiKeyLength: int32(key.Masked.ValueLength), ApiKeyMaskPrefix: key.Masked.MaskedValuePrefix,
		ApiKeyMaskSuffix: key.Masked.MaskedValueSuffix, Name: "project key",
	})
	require.NoError(t, err)

	return key
}

// requireProjectScrubbed checks that a deleted project no longer carries its
// name, email or slug.
func requireProjectScrubbed(t *testing.T, db *testutils.Database, projectID uuid.UUID) {
	t.Helper()

	var name, email, slug string
	queryRow(t, db, `SELECT name, email, slug FROM public.teams WHERE id = $1`, []any{projectID}, &name, &email, &slug)
	require.Equal(t, "DELETED", name)
	require.Equal(t, "DELETED", email)
	require.Equal(t, "deleted-"+projectID.String(), slug)
}

func teardownJobs(t *testing.T, db *testutils.Database, projectID uuid.UUID) int {
	t.Helper()

	var jobs int
	queryRow(t, db, `SELECT count(*) FROM river.river_job WHERE kind = 'teardown_team_resources' AND args->>'team_id' = $1`,
		[]any{projectID.String()}, &jobs)

	return jobs
}

func queryRow(t *testing.T, db *testutils.Database, query string, args []any, dest ...any) {
	t.Helper()

	require.NoError(t, db.SqlcClient.TestsRawSQLQuery(t.Context(), query, func(rows pgx.Rows) error {
		require.True(t, rows.Next())

		return rows.Scan(dest...)
	}, args...))
}
