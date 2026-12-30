package handlers

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

func TestSandboxDataDeletionLookReadsThePrimary(t *testing.T) {
	t.Parallel()

	primary, replica := testutils.SetupDatabase(t), testutils.SetupDatabase(t)
	// The record is in the primary only, so a read on the read replica finds no row.
	store := &APIStore{sqlcDB: primary.SqlcClient, sqlcReadDB: replica.SqlcClient}
	team := testutils.CreateTestTeam(t, primary)
	testutils.UpsertTestSnapshot(t, t.Context(), primary, "record", "sandbox", team, testutils.CreateTestTemplate(t, primary, team))

	looked, err := store.SandboxDataDeletionLook(t.Context(), []string{"record"})
	require.NoError(t, err)
	assert.Len(t, looked, 1)

	made, err := store.SandboxDataDeletionMadeFrom(t.Context(), queries.ListMadeFromSandboxRecordsParams{TeamID: team, RecordIds: []string{"record"}})
	require.NoError(t, err)
	assert.Len(t, made, 1)
}

// An empty answer of the second read would read as "nothing was made from it".
func TestSandboxDataDeletionLookReturnsAReadThatFailed(t *testing.T) {
	t.Parallel()

	store := &APIStore{sqlcDB: testutils.SetupDatabase(t).SqlcClient}
	ended, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := store.SandboxDataDeletionLook(ended, []string{"record"})
	require.ErrorIs(t, err, context.Canceled, "a look that was not read must not read as no record")
	_, err = store.SandboxDataDeletionMadeFrom(ended, queries.ListMadeFromSandboxRecordsParams{TeamID: uuid.New(), RecordIds: []string{"record"}})
	require.ErrorIs(t, err, context.Canceled, "a check that was not read must not read as nothing made")
}
