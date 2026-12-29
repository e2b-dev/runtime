package tests

import (
	"bytes"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

func TestListOwnClusterTeamIDs(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()

	live := make([]uuid.UUID, 5)
	for i := range live {
		live[i] = testutils.CreateTestTeam(t, db)
	}
	slices.SortFunc(live, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	// A blocked team is live until it is deleted.
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `UPDATE public.teams SET is_blocked = true WHERE id = $1`, live[0]))
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx,
		`UPDATE public.teams SET cluster_id = $1 WHERE id = $2`, uuid.New(), testutils.CreateTestTeam(t, db)))
	// Deleting a project clears its team's cluster, so a deleted team stores none either.
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx,
		`UPDATE public.teams SET deleted_at = now(), is_blocked = true WHERE id = $1`, testutils.CreateTestTeam(t, db)))

	for _, page := range []struct {
		after uuid.UUID
		want  []uuid.UUID
	}{
		{after: uuid.Nil, want: live[:2]},
		{after: live[1], want: live[2:4]},
		{after: live[3], want: live[4:]},
		{after: live[4], want: nil},
	} {
		got, err := db.SqlcClient.ListOwnClusterTeamIDs(ctx, queries.ListOwnClusterTeamIDsParams{AfterID: page.after, BatchSize: 2})
		require.NoError(t, err)
		assert.Equal(t, page.want, got, "the page after %s", page.after)
	}
}
