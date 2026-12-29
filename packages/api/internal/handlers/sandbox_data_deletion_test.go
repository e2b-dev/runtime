package handlers

import (
	"bytes"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

func TestSandboxDataDeletionTeams(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	store := &APIStore{sqlcReadDB: db.SqlcClient}
	cluster := uuid.New()
	byID := func(teams ...uuid.UUID) []uuid.UUID {
		slices.SortFunc(teams, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })

		return teams
	}
	own := byID(testutils.CreateTestTeam(t, db), testutils.CreateTestTeam(t, db), testutils.CreateTestTeam(t, db))
	onCluster := byID(assignTeam(t, db, cluster), assignTeam(t, db, cluster), assignTeam(t, db, cluster))
	assignTeam(t, db, uuid.New())
	// The middle team of each is deleted: a walk can hold a cursor on a team
	// that was deleted since the read that returned it.
	for _, deleted := range []uuid.UUID{own[1], onCluster[1]} {
		require.NoError(t, db.SqlcClient.TestsRawSQL(t.Context(),
			`UPDATE public.teams SET deleted_at = now(), is_blocked = true WHERE id = $1`, deleted))
	}

	for _, tt := range []struct {
		name      string
		clusterID uuid.UUID
		teams     []uuid.UUID
		deleted   uuid.UUID
	}{
		{name: "the all-zero ID is the own cluster: the teams that store none", clusterID: uuid.Nil, teams: []uuid.UUID{own[0], own[2]}, deleted: own[1]},
		{name: "another ID is the teams that store it", clusterID: cluster, teams: []uuid.UUID{onCluster[0], onCluster[2]}, deleted: onCluster[1]},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			all, err := store.SandboxDataDeletionTeams(t.Context(), tt.clusterID, uuid.Nil)
			require.NoError(t, err)
			assert.Equal(t, tt.teams, all)

			rest, err := store.SandboxDataDeletionTeams(t.Context(), tt.clusterID, tt.teams[0])
			require.NoError(t, err)
			assert.Equal(t, tt.teams[1:], rest, "after the first team")

			rest, err = store.SandboxDataDeletionTeams(t.Context(), tt.clusterID, tt.deleted)
			require.NoError(t, err)
			assert.Equal(t, tt.teams[1:], rest, "after a team that was deleted since")

			none, err := store.SandboxDataDeletionTeams(t.Context(), tt.clusterID, tt.teams[1])
			require.NoError(t, err)
			assert.Empty(t, none, "after the last team")
		})
	}
}

func TestSandboxDataDeletionRecords(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	// The store has the read pool only, so a read on the primary fails the test.
	store := &APIStore{sqlcReadDB: db.SqlcClient}
	team := testutils.CreateTestTeam(t, db)
	testutils.UpsertTestSnapshot(t, t.Context(), db, "record", "sandbox", team, testutils.CreateTestTemplate(t, db, team))

	records, err := store.SandboxDataDeletionRecords(t.Context(), queries.ListSandboxRecordsPageParams{
		TeamID: team, AfterCreatedAt: time.Now().Add(time.Hour), BatchSize: 10,
	})
	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Equal(t, "record", records[0].ID)
}
