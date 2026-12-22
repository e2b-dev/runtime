package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/team"
	"github.com/e2b-dev/infra/packages/api/pkg/apikeys"
	sharedauth "github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
)

type keyChangeTestJob struct {
	ProjectID uuid.UUID
	KeyID     uuid.UUID
}

func (keyChangeTestJob) Kind() string { return "test_key_change" }

func callKeyMutation(t *testing.T, store *APIStore, project, user, key uuid.UUID, admin, create bool) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api-keys", strings.NewReader(`{"name":"test"}`))
	c.Request.Header.Set("Content-Type", "application/json")
	sharedauth.SetTeamInfoForTest(t, c, &authtypes.Team{Team: &dbtypes.Team{ID: project}})
	sharedauth.SetUserIDForTest(t, c, user)
	if create {
		if admin {
			store.PostAdminTeamsTeamIDApiKeys(c, project)
		} else {
			store.PostApiKeys(c)
		}
	} else {
		if admin {
			store.DeleteAdminTeamsTeamIDApiKeysApiKeyID(c, project, key.String())
		} else {
			store.DeleteApiKeysApiKeyID(c, key.String())
		}
	}
	c.Writer.WriteHeaderNow()

	return recorder
}

func TestAPIKeyHandlerChangeEvents(t *testing.T) {
	t.Parallel()
	for _, admin := range []bool{false, true} {
		t.Run(map[bool]string{false: "user", true: "admin"}[admin], func(t *testing.T) {
			t.Parallel()
			db := testutils.SetupDatabase(t)
			project := testutils.CreateTestTeam(t, db)
			user := uuid.New()
			require.NoError(t, db.AuthDB.UpsertPublicUser(t.Context(), user))
			store, auth := newManagementStore(t, db)
			auth.team = &authtypes.Team{Team: &dbtypes.Team{ID: project}}
			reject := true
			rejected := errors.New("producer rejected")
			var createdID uuid.UUID
			var operations []apikeys.Operation
			producer := func(ctx context.Context, tx pgx.Tx, change apikeys.Change) error {
				kind := change.Operation
				require.Equal(t, project, change.ProjectID)
				require.NotEqual(t, uuid.Nil, change.KeyID)
				if kind == apikeys.Created {
					createdID = change.KeyID
				} else {
					require.Equal(t, createdID, change.KeyID)
				}
				operations = append(operations, kind)
				_, err := store.riverClient.InsertTx(ctx, tx, keyChangeTestJob{ProjectID: change.ProjectID, KeyID: change.KeyID}, nil)
				if err != nil {
					return err
				}
				if reject {
					return rejected
				}

				return nil
			}
			store.SetAPIKeyEventProducer(producer)
			require.Equal(t, http.StatusInternalServerError, callKeyMutation(t, store, project, user, uuid.Nil, admin, true).Code)
			keys, err := db.AuthDB.GetTeamAPIKeysWithCreator(t.Context(), project)
			require.NoError(t, err)
			require.Empty(t, keys)
			jobs, err := store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(keyChangeTestJob{}.Kind()))
			require.NoError(t, err)
			require.Empty(t, jobs.Jobs)
			reject = false
			response := callKeyMutation(t, store, project, user, uuid.Nil, admin, true)
			require.Equal(t, http.StatusCreated, response.Code)
			var created api.CreatedTeamAPIKey
			require.NoError(t, json.Unmarshal(response.Body.Bytes(), &created))
			require.Equal(t, created.Id, createdID)
			_, err = store.LookupActiveAPIKey(t.Context(), project, created.Id)
			require.NoError(t, err)
			reject = true
			require.Equal(t, http.StatusInternalServerError, callKeyMutation(t, store, project, user, created.Id, admin, false).Code)
			require.Empty(t, *auth.invalidatedAPIKeyHashes)
			_, err = store.LookupActiveAPIKey(t.Context(), project, created.Id)
			require.NoError(t, err)
			jobs, err = store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(keyChangeTestJob{}.Kind()))
			require.NoError(t, err)
			require.Len(t, jobs.Jobs, 1)
			reject = false
			require.Equal(t, http.StatusNoContent, callKeyMutation(t, store, project, user, created.Id, admin, false).Code)
			require.Len(t, *auth.invalidatedAPIKeyHashes, 1)
			_, err = store.LookupActiveAPIKey(t.Context(), project, created.Id)
			require.ErrorIs(t, err, pgx.ErrNoRows)
			require.Equal(t, http.StatusNotFound, callKeyMutation(t, store, project, user, created.Id, admin, false).Code)
			require.Equal(t, []apikeys.Operation{apikeys.Created, apikeys.Created, apikeys.Revoked, apikeys.Revoked}, operations)
			jobs, err = store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(keyChangeTestJob{}.Kind()))
			require.NoError(t, err)
			require.Len(t, jobs.Jobs, 2)
		})
	}
}

func TestAPIKeyStandalone(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	project := testutils.CreateTestTeam(t, db)
	store, auth := newManagementStore(t, db)
	auth.team = &authtypes.Team{Team: &dbtypes.Team{ID: project}}
	response := callKeyMutation(t, store, project, uuid.Nil, uuid.Nil, true, true)
	require.Equal(t, http.StatusCreated, response.Code)
	var created api.CreatedTeamAPIKey
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &created))
	require.Equal(t, http.StatusNoContent, callKeyMutation(t, store, project, uuid.Nil, created.Id, true, false).Code)
	jobs, err := store.riverClient.JobList(t.Context(), river.NewJobListParams())
	require.NoError(t, err)
	require.Empty(t, jobs.Jobs)
}

func TestProjectDeletionChangeEvents(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	project := testutils.CreateTestTeam(t, db)
	store, auth := newManagementStore(t, db)
	auth.team = &authtypes.Team{Team: &dbtypes.Team{ID: project}}
	var ids []uuid.UUID
	for range 2 {
		response := callKeyMutation(t, store, project, uuid.Nil, uuid.Nil, true, true)
		require.Equal(t, http.StatusCreated, response.Code)
		var created api.CreatedTeamAPIKey
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &created))
		ids = append(ids, created.Id)
	}
	reject := true
	rejected := errors.New("producer rejected")
	var seen []uuid.UUID
	store.SetAPIKeyEventProducer(func(ctx context.Context, tx pgx.Tx, change apikeys.Change) error {
		require.Equal(t, apikeys.Revoked, change.Operation)
		require.Equal(t, project, change.ProjectID)
		seen = append(seen, change.KeyID)
		_, err := store.riverClient.InsertTx(ctx, tx, keyChangeTestJob{ProjectID: change.ProjectID, KeyID: change.KeyID}, nil)
		if err != nil {
			return err
		}
		if reject {
			return rejected
		}

		return nil
	})
	require.Equal(t, http.StatusInternalServerError, callDeleteProject(t, store, project).Code)
	deleted, err := store.IsProjectDeleted(t.Context(), project)
	require.NoError(t, err)
	require.False(t, deleted)
	jobs, err := store.riverClient.JobList(t.Context(), river.NewJobListParams())
	require.NoError(t, err)
	require.Empty(t, jobs.Jobs)
	reject = false
	seen = nil
	require.Equal(t, http.StatusNoContent, callKeyMutation(t, store, project, uuid.Nil, ids[0], true, false).Code)
	require.Equal(t, http.StatusNoContent, callDeleteProject(t, store, project).Code)
	require.ElementsMatch(t, ids, seen)
	require.Equal(t, http.StatusNoContent, callDeleteProject(t, store, project).Code)
	require.Len(t, seen, 2)
	for _, id := range ids {
		_, err = store.LookupActiveAPIKey(t.Context(), project, id)
		require.ErrorIs(t, err, pgx.ErrNoRows)
	}
}

func TestAPIKeyCreationAfterDeletionLock(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	project := testutils.CreateTestTeam(t, db)
	txDB, tx, err := db.SqlcClient.WithTx(t.Context())
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = txDB.LockProjectForDeletion(t.Context(), project)
	require.NoError(t, err)
	called := false
	db.AuthDB.APIKeyEventProducer = func(context.Context, pgx.Tx, apikeys.Change) error {
		called = true

		return nil
	}
	result := make(chan error, 1)
	go func() {
		_, err := team.CreateAPIKey(t.Context(), db.AuthDB, project, nil, "late")
		result <- err
	}()
	waitForBlockedQuery(t, db, "%SELECT slug, cluster_id, deleted_at FROM public.teams%FOR UPDATE%")
	err = txDB.MarkProjectDeleted(t.Context(), queries.MarkProjectDeletedParams{ProjectID: project, BlockedReason: projectDeletionReason})
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	require.Error(t, <-result)
	keys, err := db.AuthDB.GetTeamAPIKeysWithCreator(t.Context(), project)
	require.NoError(t, err)
	require.Empty(t, keys)
	require.False(t, called)
}
