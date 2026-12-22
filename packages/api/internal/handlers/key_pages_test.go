package handlers

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/pkg/apikeys"
)

func TestAPIKeyPages(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	project := testutils.CreateTestTeam(t, db)
	store, _ := newManagementStore(t, db)
	// Let PostgreSQL assign the same random UUIDs as a real key creation.
	var ids []uuid.UUID
	require.NoError(t, db.AuthDB.TestsRawSQLQuery(t.Context(), `
		INSERT INTO public.team_api_keys
			(team_id, api_key_hash, api_key_prefix, name, api_key_length, api_key_mask_prefix, api_key_mask_suffix)
		SELECT $1, i::text, 'test', 'test', 40, 'test', 'test'
		FROM generate_series(1, 1001) AS i
		RETURNING id`, func(rows pgx.Rows) error {
		var err error
		ids, err = pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])

		return err
	}, project))
	require.Len(t, ids, 1001)
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	result, err := store.PublishAPIKeys(t.Context(), uuid.Nil)
	require.Error(t, err)
	require.Equal(t, apikeys.PublishResult{}, result)
	reject := true
	var published []uuid.UUID
	store.SetAPIKeyEventProducer(func(ctx context.Context, tx pgx.Tx, change apikeys.Change) error {
		require.Equal(t, apikeys.Created, change.Operation)
		require.True(t, change.Backfill)
		require.Equal(t, project, change.ProjectID)
		_, err := store.riverClient.InsertTx(ctx, tx, keyChangeTestJob{ProjectID: change.ProjectID, KeyID: change.KeyID}, nil)
		if err != nil {
			return err
		}
		published = append(published, change.KeyID)
		if reject && len(published) == 2 {
			return errors.New("rejected")
		}

		return nil
	})
	result, err = store.PublishAPIKeys(t.Context(), uuid.Nil)
	require.Error(t, err)
	require.Equal(t, apikeys.PublishResult{}, result)
	jobs, err := store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(keyChangeTestJob{}.Kind()))
	require.NoError(t, err)
	require.Empty(t, jobs.Jobs)
	reject = false
	published = nil
	result, err = store.PublishAPIKeys(t.Context(), uuid.Nil)
	require.NoError(t, err)
	require.Equal(t, 1000, result.Queued)
	require.NotNil(t, result.NextAfter)
	require.Equal(t, ids[999], *result.NextAfter)
	result, err = store.PublishAPIKeys(t.Context(), *result.NextAfter)
	require.NoError(t, err)
	require.Equal(t, 1, result.Queued)
	require.Nil(t, result.NextAfter)
	jobs, err = store.riverClient.JobList(t.Context(), river.NewJobListParams().Kinds(keyChangeTestJob{}.Kind()).First(1002))
	require.NoError(t, err)
	require.Len(t, jobs.Jobs, 1001)
	require.Equal(t, ids, published)
	result, err = store.PublishAPIKeys(t.Context(), ids[1000])
	require.NoError(t, err)
	require.Zero(t, result.Queued)
	require.Nil(t, result.NextAfter)
	require.NoError(t, db.AuthDB.TestsRawSQL(t.Context(), `UPDATE public.teams SET deleted_at=now(), is_blocked=true WHERE id=$1`, project))
	result, err = store.PublishAPIKeys(t.Context(), uuid.Nil)
	require.NoError(t, err)
	require.Zero(t, result.Queued)
	require.Nil(t, result.NextAfter)
}

func TestPublishAPIKeysDisabled(t *testing.T) {
	t.Parallel()
	store := &APIStore{}
	result, err := store.PublishAPIKeys(t.Context(), uuid.Nil)
	require.Error(t, err)
	require.Equal(t, apikeys.PublishResult{}, result)
}
