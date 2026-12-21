package snapshots

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
)

func TestSoftDeleteSnapshot(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	teamID := testutils.CreateTestTeam(t, db)
	baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)

	t.Run("an expired snapshot is soft-deleted and stamped", func(t *testing.T) {
		t.Parallel()

		sandboxID, envID := snapshotExpiringIn(t, db, teamID, baseTemplateID, -time.Minute)
		deletedID, err := db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: teamID, SandboxID: sandboxID, OnlyExpired: true})
		require.NoError(t, err)
		assert.Equal(t, envID, deletedID)
		assert.Equal(t, "stamped", testutils.SnapshotEnvStamp(t, t.Context(), db, sandboxID))
	})

	t.Run("a snapshot whose clock restarted is left alone when only_expired is true", func(t *testing.T) {
		t.Parallel()

		sandboxID, _ := snapshotExpiringIn(t, db, teamID, baseTemplateID, time.Hour)
		_, err := db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: teamID, SandboxID: sandboxID, OnlyExpired: true})
		require.True(t, dberrors.IsNotFoundError(err), "got %v", err)
		assert.Equal(t, "live", testutils.SnapshotEnvStamp(t, t.Context(), db, sandboxID))
	})

	t.Run("a snapshot without a TTL is left alone when only_expired is true", func(t *testing.T) {
		t.Parallel()

		sandboxID := "sandbox-" + uuid.NewString()
		upsertSnapshotWithTTL(t, db, teamID, baseTemplateID, sandboxID, nil)
		_, err := db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: teamID, SandboxID: sandboxID, OnlyExpired: true})
		require.True(t, dberrors.IsNotFoundError(err), "got %v", err)
		assert.Equal(t, "live", testutils.SnapshotEnvStamp(t, t.Context(), db, sandboxID))
	})

	t.Run("an unexpired snapshot without a TTL is soft-deleted when only_expired is false", func(t *testing.T) {
		t.Parallel()

		sandboxID := "sandbox-" + uuid.NewString()
		upsertSnapshotWithTTL(t, db, teamID, baseTemplateID, sandboxID, nil)
		deletedID, err := db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: teamID, SandboxID: sandboxID, OnlyExpired: false})
		require.NoError(t, err)
		assert.NotEmpty(t, deletedID)
		assert.Equal(t, "stamped", testutils.SnapshotEnvStamp(t, t.Context(), db, sandboxID))

		_, err = db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: teamID, SandboxID: sandboxID, OnlyExpired: false})
		require.True(t, dberrors.IsNotFoundError(err), "got %v", err)
	})

	t.Run("another team's snapshot is left alone", func(t *testing.T) {
		t.Parallel()

		sandboxID, _ := snapshotExpiringIn(t, db, teamID, baseTemplateID, -time.Minute)
		otherTeam := testutils.CreateTestTeam(t, db)
		_, err := db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: otherTeam, SandboxID: sandboxID, OnlyExpired: true})
		require.True(t, dberrors.IsNotFoundError(err), "got %v", err)
		_, err = db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: otherTeam, SandboxID: sandboxID, OnlyExpired: false})
		require.True(t, dberrors.IsNotFoundError(err), "got %v", err)
		assert.Equal(t, "live", testutils.SnapshotEnvStamp(t, t.Context(), db, sandboxID))
	})
}
