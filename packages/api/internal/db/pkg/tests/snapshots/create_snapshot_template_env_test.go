package snapshots

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/retry"
)

// snapshotTemplateFixture mirrors what CreateSnapshotTemplate passes once
// UpsertSnapshot has already created the build.
func snapshotTemplateFixture(t *testing.T, client *testutils.Database) queries.CreateSnapshotTemplateEnvParams {
	t.Helper()

	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, client)
	baseTemplateID := testutils.CreateTestTemplate(t, client, teamID)
	buildID := testutils.CreateTestBuild(t, ctx, client, baseTemplateID, types.BuildStatusGroupReady)
	originNodeID := "node-1"

	return queries.CreateSnapshotTemplateEnvParams{
		SnapshotID:   "snapshot-tmpl-" + uuid.New().String(),
		TeamID:       teamID,
		SandboxID:    "sandbox-" + uuid.New().String(),
		OriginNodeID: &originNodeID,
		BuildID:      &buildID,
		Tag:          "default",
	}
}

func countRows(t *testing.T, ctx context.Context, client *testutils.Database, query, envID string) int {
	t.Helper()

	var count int

	err := client.SqlcClient.TestsRawSQLQuery(ctx, query,
		func(rows pgx.Rows) error {
			rows.Next()

			return rows.Scan(&count)
		},
		envID,
	)
	require.NoError(t, err)

	return count
}

func countEnvs(t *testing.T, ctx context.Context, client *testutils.Database, envID string) int {
	t.Helper()

	return countRows(t, ctx, client, "SELECT count(*) FROM public.envs WHERE id = $1", envID)
}

func countSnapshotTemplates(t *testing.T, ctx context.Context, client *testutils.Database, envID string) int {
	t.Helper()

	return countRows(t, ctx, client,
		"SELECT count(*) FROM public.snapshot_templates WHERE env_id = $1", envID)
}

func countBuildAssignments(t *testing.T, ctx context.Context, client *testutils.Database, envID string) int {
	t.Helper()

	return countRows(t, ctx, client,
		"SELECT count(*) FROM public.env_build_assignments WHERE env_id = $1", envID)
}

func TestCreateSnapshotTemplateEnv_CreatesTemplate(t *testing.T) {
	t.Parallel()

	client := testutils.SetupDatabase(t)
	ctx := t.Context()

	params := snapshotTemplateFixture(t, client)

	envID, err := client.SqlcClient.CreateSnapshotTemplateEnv(ctx, params)
	require.NoError(t, err)
	assert.Equal(t, params.SnapshotID, envID)

	var source string
	err = client.SqlcClient.TestsRawSQLQuery(ctx,
		"SELECT source FROM public.envs WHERE id = $1",
		func(rows pgx.Rows) error {
			rows.Next()

			return rows.Scan(&source)
		},
		envID,
	)
	require.NoError(t, err)
	assert.Equal(t, "snapshot_template", source)
}

// inDoubtOnce lets the first statement commit for real, then reports the
// connection loss the client would have seen. 57P01 is what a terminated
// backend actually sends, and retry.IsRetriable accepts it, so the pool
// replays the statement with the id the caller already used.
type inDoubtOnce struct {
	postgres.DBTX

	fired atomic.Bool
}

func (f *inDoubtOnce) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	row := f.DBTX.QueryRow(ctx, sql, args...)
	if f.fired.CompareAndSwap(false, true) {
		return inDoubtRow{inner: row}
	}

	return row
}

type inDoubtRow struct{ inner pgx.Row }

func (r inDoubtRow) Scan(dest ...any) error {
	_ = r.inner.Scan(dest...)

	return &pgconn.PgError{
		Severity: "FATAL",
		Code:     pgerrcode.AdminShutdown,
		Message:  "terminating connection due to administrator command",
	}
}

// A backend terminated after its commit but before the ack — a failover, or an
// operator ending the session — leaves the pool retrying a statement that has
// already taken effect.
func TestCreateSnapshotTemplateEnv_SurvivesInDoubtCommit(t *testing.T) {
	t.Parallel()

	client := testutils.SetupDatabase(t)
	ctx := t.Context()

	raw, err := pgxpool.New(ctx, client.ConnStr())
	require.NoError(t, err)
	defer raw.Close()

	replaying := queries.New(retry.Wrap(&inDoubtOnce{DBTX: raw}, retry.DefaultConfig()))

	params := snapshotTemplateFixture(t, client)

	envID, err := replaying.CreateSnapshotTemplateEnv(ctx, params)
	require.NoError(t, err, "a replayed statement must not fail on its own key")

	assert.Equal(t, params.SnapshotID, envID)
	assert.Equal(t, 1, countEnvs(t, ctx, client, params.SnapshotID), "replay must not create a second env")
	assert.Equal(t, 1, countSnapshotTemplates(t, ctx, client, params.SnapshotID))
	assert.Equal(t, 1, countBuildAssignments(t, ctx, client, params.SnapshotID))
}

func TestCreateSnapshotTemplateEnv_ConcurrentCallsCreateOneAssignment(t *testing.T) {
	t.Parallel()

	client := testutils.SetupDatabase(t)
	ctx := t.Context()

	params := snapshotTemplateFixture(t, client)

	const calls = 2

	start := make(chan struct{})
	errors := make(chan error, calls)

	for range calls {
		go func() {
			<-start
			_, err := client.SqlcClient.CreateSnapshotTemplateEnv(ctx, params)
			errors <- err
		}()
	}

	close(start)

	for range calls {
		require.NoError(t, <-errors)
	}

	assert.Equal(t, 1, countSnapshotTemplates(t, ctx, client, params.SnapshotID))
	assert.Equal(t, 1, countBuildAssignments(t, ctx, client, params.SnapshotID))
}

// The conflict path must never adopt an env this call did not write.
func TestCreateSnapshotTemplateEnv_RefusesAnotherTeamsEnv(t *testing.T) {
	t.Parallel()

	client := testutils.SetupDatabase(t)
	ctx := t.Context()

	params := snapshotTemplateFixture(t, client)

	// A different team already owns an env with the id we are about to use.
	otherTeamID := testutils.CreateTestTeam(t, client)
	err := client.SqlcClient.TestsRawSQL(ctx,
		`INSERT INTO public.envs (id, public, team_id, updated_at, source)
		 VALUES ($1, FALSE, $2, NOW(), 'snapshot_template')`,
		params.SnapshotID, otherTeamID,
	)
	require.NoError(t, err)

	_, err = client.SqlcClient.CreateSnapshotTemplateEnv(ctx, params)
	require.Error(t, err, "must not attach the build to another team's env")

	var owner uuid.UUID
	err = client.SqlcClient.TestsRawSQLQuery(ctx,
		"SELECT team_id FROM public.envs WHERE id = $1",
		func(rows pgx.Rows) error {
			rows.Next()

			return rows.Scan(&owner)
		},
		params.SnapshotID,
	)
	require.NoError(t, err)
	assert.Equal(t, otherTeamID, owner, "the other team's env must be untouched")
}

// A template deleted deliberately must not return as a side effect of a retry.
func TestCreateSnapshotTemplateEnv_RefusesSoftDeletedEnv(t *testing.T) {
	t.Parallel()

	client := testutils.SetupDatabase(t)
	ctx := t.Context()

	params := snapshotTemplateFixture(t, client)

	_, err := client.SqlcClient.CreateSnapshotTemplateEnv(ctx, params)
	require.NoError(t, err)

	err = client.SqlcClient.TestsRawSQL(ctx,
		"UPDATE public.envs SET deleted_at = NOW() WHERE id = $1", params.SnapshotID)
	require.NoError(t, err)

	_, err = client.SqlcClient.CreateSnapshotTemplateEnv(ctx, params)
	require.Error(t, err, "a soft-deleted template must not be revived by a replay")
}

// With refuse_deleted a snapshot's record in a deleted project is not created:
// the statement returns no row and writes no record, row or assignment.
// Without it the record lands.
func TestCreateSnapshotTemplateEnv_RefusesARecordInADeletedProject(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		refuse  bool
		deleted bool
		refused bool
	}{
		{name: "refusal on, project deleted", refuse: true, deleted: true, refused: true},
		{name: "refusal on, project alive", refuse: true},
		{name: "refusal off, project deleted", deleted: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := testutils.SetupDatabase(t)
			ctx := t.Context()
			params := snapshotTemplateFixture(t, client)
			params.RefuseDeleted = tt.refuse
			// Another project stays alive: the read is of this project's row.
			testutils.CreateTestTeam(t, client)
			if tt.deleted {
				deleteProject(t, client.SqlcClient, params.TeamID)
			}

			_, err := client.SqlcClient.CreateSnapshotTemplateEnv(ctx, params)

			wrote := 1
			if tt.refused {
				require.ErrorIs(t, err, pgx.ErrNoRows)
				wrote = 0
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, wrote, countEnvs(t, ctx, client, params.SnapshotID))
			assert.Equal(t, wrote, countSnapshotTemplates(t, ctx, client, params.SnapshotID))
			assert.Equal(t, wrote, countBuildAssignments(t, ctx, client, params.SnapshotID))
		})
	}
}

// A snapshot's record that started before a project deletion committed waits
// for it at the project's row, before it inserts anything, and is then
// refused instead of landing in a project whose records were already marked.
func TestCreateSnapshotTemplateEnv_ARecordThatWaitedForAProjectDeletionIsRefused(t *testing.T) {
	t.Parallel()

	client := testutils.SetupDatabase(t)
	ctx := t.Context()
	params := snapshotTemplateFixture(t, client)
	params.RefuseDeleted = true
	// Another project stays alive: the read is of this project's row.
	testutils.CreateTestTeam(t, client)

	txDB, tx, err := client.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	deleteProject(t, txDB, params.TeamID)

	created := make(chan error, 1)
	go func() {
		_, err := client.SqlcClient.CreateSnapshotTemplateEnv(ctx, params)
		created <- err
	}()
	testutils.WaitForLockWait(t, client, "CreateSnapshotTemplateEnv")
	require.NoError(t, tx.Commit(ctx))

	select {
	case err := <-created:
		require.ErrorIs(t, err, pgx.ErrNoRows)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the record did not finish after the project deletion committed")
	}
	assert.Zero(t, countEnvs(t, ctx, client, params.SnapshotID))
}

// The read of the project's row is FOR KEY SHARE, the lock the record's
// foreign key takes: an update of the row that changes no key does not hold
// the snapshot up.
func TestCreateSnapshotTemplateEnv_DoesNotWaitForAnUpdateOfNoKey(t *testing.T) {
	t.Parallel()

	client := testutils.SetupDatabase(t)
	ctx := t.Context()
	params := snapshotTemplateFixture(t, client)
	params.RefuseDeleted = true

	_, tx, err := client.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	_, err = tx.Exec(ctx, `UPDATE public.teams SET name = name || ' renamed' WHERE id = $1`, params.TeamID)
	require.NoError(t, err)

	created := make(chan error, 1)
	go func() {
		_, err := client.SqlcClient.CreateSnapshotTemplateEnv(ctx, params)
		created <- err
	}()

	select {
	case err := <-created:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the record waited for the project's row")
	}
}
