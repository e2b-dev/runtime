package snapshots

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

// newestSandboxRecord is a cursor before every record: no record is created
// that late.
var newestSandboxRecord = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)

// sandboxRecord saves a sandbox, which creates its record under recordID, and
// sets when the record was created.
func sandboxRecord(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID, recordID string, createdAt time.Time) {
	t.Helper()

	testutils.UpsertTestSnapshot(t, t.Context(), db, recordID, "sandbox-"+uuid.NewString(), teamID, baseTemplateID)
	require.NoError(t, db.SqlcClient.TestsRawSQL(t.Context(),
		"UPDATE public.envs SET created_at = $2 WHERE id = $1", recordID, createdAt))
}

func recordIDs(rows []queries.ListSandboxRecordsPageRow) []string {
	ids := make([]string, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}

	return ids
}

func TestListSandboxRecordsPage(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, db)
	template := testutils.CreateTestTemplate(t, db, teamID)
	// The records of other kinds below are created now, so inside the bound.
	bound := time.Now().Add(-10 * time.Hour).Truncate(time.Microsecond)

	// The IDs do not sort as the creation times do, and two records share one.
	sandboxRecord(t, db, teamID, template, "record-c", bound.Add(3*time.Hour))
	sandboxRecord(t, db, teamID, template, "record-a", bound.Add(2*time.Hour))
	sandboxRecord(t, db, teamID, template, "record-b", bound.Add(2*time.Hour))
	sandboxRecord(t, db, teamID, template, "record-d", bound)
	sandboxRecord(t, db, teamID, template, "record-e", bound.Add(-time.Microsecond))
	_, err := db.SqlcClient.SoftDeleteTemplate(ctx, queries.SoftDeleteTemplateParams{TemplateID: "record-b", TeamID: teamID})
	require.NoError(t, err)
	cluster := uuid.New()
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, "UPDATE public.envs SET cluster_id = $2 WHERE id = $1", "record-a", cluster))

	otherTeam := testutils.CreateTestTeam(t, db)
	sandboxRecord(t, db, otherTeam, testutils.CreateTestTemplate(t, db, otherTeam), "record-f", bound.Add(time.Hour))

	testutils.CreateTestForkCheckpoint(t, db, teamID, template, "sandbox-"+uuid.NewString())
	buildID := testutils.CreateTestBuild(t, ctx, db, template, types.BuildStatusGroupReady)
	_, err = db.SqlcClient.CreateSnapshotTemplateEnv(ctx, queries.CreateSnapshotTemplateEnvParams{
		TeamID: teamID, SnapshotID: "snapshot-name", SandboxID: "sandbox-" + uuid.NewString(), BuildID: &buildID, Tag: "default",
	})
	require.NoError(t, err)
	var kinds []string
	require.NoError(t, db.SqlcClient.TestsRawSQLQuery(ctx,
		"SELECT DISTINCT source FROM public.envs WHERE team_id = $1 AND created_at >= $2 ORDER BY source",
		func(rows pgx.Rows) (err error) {
			kinds, err = pgx.CollectRows(rows, pgx.RowTo[string])

			return err
		}, teamID, bound))
	require.Equal(t, []string{"fork", "snapshot", "snapshot_template", "template"}, kinds, "the team has a record of every kind inside the bound")

	page := func(after queries.ListSandboxRecordsPageRow, batch int32) []queries.ListSandboxRecordsPageRow {
		rows, err := db.SqlcClient.ListSandboxRecordsPage(ctx, queries.ListSandboxRecordsPageParams{
			TeamID: teamID, CreatedFrom: bound, AfterCreatedAt: after.CreatedAt, AfterID: after.ID, BatchSize: batch,
		})
		require.NoError(t, err)

		return rows
	}
	first := queries.ListSandboxRecordsPageRow{CreatedAt: newestSandboxRecord}

	all := page(first, 100)
	require.Equal(t, []string{"record-c", "record-b", "record-a", "record-d"}, recordIDs(all),
		"only the team's sandbox records created since the bound, newest first, live and deleted alike")
	assert.True(t, bound.Add(3*time.Hour).Equal(all[0].CreatedAt))
	assert.Nil(t, all[0].DeletedAt)
	assert.Nil(t, all[0].ClusterID, "a record of the API's own cluster stores no cluster")
	assert.NotNil(t, all[1].DeletedAt, "a deleted record is returned with its delete time")
	assert.Equal(t, &cluster, all[2].ClusterID)

	firstPage := page(first, 2)
	require.Equal(t, []string{"record-c", "record-b"}, recordIDs(firstPage))
	secondPage := page(firstPage[1], 2)
	require.Equal(t, []string{"record-a", "record-d"}, recordIDs(secondPage), "the next page goes on inside two records created at one time")
	assert.Empty(t, page(secondPage[1], 2), "after the last record")
}

// Seq scans are off because the test table is too small for the planner to
// prefer an index on its own.
func TestListSandboxRecordsPage_UsesTheCreationTimeIndex(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	_, tx, err := db.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	_, err = tx.Exec(ctx, "SET LOCAL enable_seqscan = off")
	require.NoError(t, err)

	explaining := &explainingTx{Tx: tx}
	_, err = queries.New(explaining).ListSandboxRecordsPage(ctx, queries.ListSandboxRecordsPageParams{
		TeamID: uuid.New(), CreatedFrom: time.Now().Add(-time.Hour), AfterCreatedAt: newestSandboxRecord, BatchSize: 500,
	})
	require.NoError(t, err)

	plan := strings.Join(explaining.plan, "\n")
	assert.Contains(t, plan, "Index Scan using idx_envs_team_source_created_at on envs")
	assert.NotContains(t, plan, "Sort", "the index gives the order")
	assert.NotContains(t, plan, "Filter", "every condition bounds the walk of the index")
}
