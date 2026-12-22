package builds

import (
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

// sandboxBuild saves a new sandbox of the team and returns its record and its build.
func sandboxBuild(t *testing.T, db *testutils.Database, teamID uuid.UUID) (recordID string, buildID uuid.UUID) {
	t.Helper()

	sandboxID := id.Generate()
	saved := testutils.UpsertTestSnapshot(t, t.Context(), db, "snapshot-"+sandboxID, sandboxID, teamID, testutils.CreateTestTemplate(t, db, teamID))

	return saved.TemplateID, saved.BuildID
}

// claimBuild claims a waiting template build, as a start that picked the
// builder and resolved fromBuildID does, and reports whether it wrote.
func claimBuild(t *testing.T, db *testutils.Database, buildID uuid.UUID, builder string, fromBuildID *uuid.UUID) bool {
	t.Helper()

	written, err := db.SqlcClient.ClaimPendingTemplateBuild(t.Context(), queries.ClaimPendingTemplateBuildParams{
		ClusterNodeID: &builder,
		FromBuildID:   fromBuildID,
		BuildUuid:     buildID,
	})
	require.NoError(t, err)

	return written == 1
}

func claimedBuild(t *testing.T, db *testutils.Database, buildID uuid.UUID) (parent *uuid.UUID, builder *string, status types.BuildStatusGroup) {
	t.Helper()

	require.NoError(t, db.SqlcClient.TestsRawSQLQuery(t.Context(),
		"SELECT parent_build_id, cluster_node_id, status_group FROM public.env_builds WHERE id = $1",
		func(rows pgx.Rows) error {
			require.True(t, rows.Next())

			return rows.Scan(&parent, &builder, &status)
		},
		buildID,
	))

	return parent, builder, status
}

func TestClaimPendingTemplateBuild_RecordsTheSandboxBuildItIsBuiltFrom(t *testing.T) {
	t.Parallel()

	detached := func(envID *string) func(*testing.T, *testutils.Database, uuid.UUID) *uuid.UUID {
		return func(t *testing.T, db *testutils.Database, teamID uuid.UUID) *uuid.UUID {
			t.Helper()

			_, buildID := sandboxBuild(t, db, teamID)
			require.NoError(t, db.SqlcClient.TestsRawSQL(t.Context(), "UPDATE public.env_builds SET env_id = $2 WHERE id = $1", buildID, envID))

			return &buildID
		}
	}

	tests := []struct {
		name string
		// fromBuildID returns the build the start resolved, nil for a build from an image.
		fromBuildID func(t *testing.T, db *testutils.Database, teamID uuid.UUID) *uuid.UUID
		recorded    bool
	}{
		{
			name: "a sandbox's build",
			fromBuildID: func(t *testing.T, db *testutils.Database, teamID uuid.UUID) *uuid.UUID {
				t.Helper()

				_, buildID := sandboxBuild(t, db, teamID)

				return &buildID
			},
			recorded: true,
		},
		{
			name: "a build of a deleted sandbox",
			fromBuildID: func(t *testing.T, db *testutils.Database, teamID uuid.UUID) *uuid.UUID {
				t.Helper()

				recordID, buildID := sandboxBuild(t, db, teamID)
				testutils.SoftDeleteEnvUnstamped(t, t.Context(), db, recordID)

				return &buildID
			},
			recorded: true,
		},
		{
			name: "a build of another team's sandbox",
			fromBuildID: func(t *testing.T, db *testutils.Database, _ uuid.UUID) *uuid.UUID {
				t.Helper()

				_, buildID := sandboxBuild(t, db, testutils.CreateTestTeam(t, db))

				return &buildID
			},
			recorded: true,
		},
		{
			name: "a template's build",
			fromBuildID: func(t *testing.T, db *testutils.Database, teamID uuid.UUID) *uuid.UUID {
				t.Helper()

				buildID := testutils.CreateTestBuild(t, t.Context(), db, testutils.CreateTestTemplate(t, db, teamID), types.BuildStatusGroupReady)

				return &buildID
			},
		},
		{
			name:        "no build, as from an image",
			fromBuildID: func(*testing.T, *testutils.Database, uuid.UUID) *uuid.UUID { return nil },
		},
		{
			name:        "an id that names no build",
			fromBuildID: func(*testing.T, *testutils.Database, uuid.UUID) *uuid.UUID { return new(uuid.New()) },
		},
		{
			name: "a build under a named snapshot's record",
			fromBuildID: func(t *testing.T, db *testutils.Database, teamID uuid.UUID) *uuid.UUID {
				t.Helper()

				named := testutils.CreateTestTemplate(t, db, teamID)
				require.NoError(t, db.SqlcClient.TestsRawSQL(t.Context(), "UPDATE public.envs SET source = 'snapshot_template' WHERE id = $1", named))
				buildID := testutils.CreateTestBuild(t, t.Context(), db, named, types.BuildStatusGroupReady)

				return &buildID
			},
		},
		{name: "a build under no record", fromBuildID: detached(nil)},
		{name: "a build under a record that does not exist", fromBuildID: detached(new("gone"))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			teamID := testutils.CreateTestTeam(t, db)
			buildID := testutils.CreateTestBuild(t, t.Context(), db, testutils.CreateTestTemplate(t, db, teamID), types.BuildStatusGroupPending)
			fromBuildID := tt.fromBuildID(t, db, teamID)

			require.True(t, claimBuild(t, db, buildID, "builder-1", fromBuildID))

			parent, builder, _ := claimedBuild(t, db, buildID)
			if tt.recorded {
				assert.Equal(t, fromBuildID, parent)
			} else {
				assert.Nil(t, parent)
			}
			assert.Equal(t, new("builder-1"), builder)
		})
	}
}

func TestClaimPendingTemplateBuild_WritesOnlyWhileTheBuildWaits(t *testing.T) {
	t.Parallel()

	for _, status := range []types.BuildStatusGroup{types.BuildStatusGroupInProgress, types.BuildStatusGroupReady, types.BuildStatusGroupFailed} {
		t.Run(string(status), func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			teamID := testutils.CreateTestTeam(t, db)
			buildID := testutils.CreateTestBuild(t, t.Context(), db, testutils.CreateTestTemplate(t, db, teamID), status)
			_, sandboxBuildID := sandboxBuild(t, db, teamID)

			assert.False(t, claimBuild(t, db, buildID, "builder-1", &sandboxBuildID))

			parent, builder, after := claimedBuild(t, db, buildID)
			assert.Nil(t, parent)
			assert.Equal(t, new("test-node"), builder)
			assert.Equal(t, status, after)
		})
	}
}

func TestClaimPendingTemplateBuild_ASecondClaimKeepsTheRecordedBuild(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	teamID := testutils.CreateTestTeam(t, db)
	buildID := testutils.CreateTestBuild(t, t.Context(), db, testutils.CreateTestTemplate(t, db, teamID), types.BuildStatusGroupPending)
	_, first := sandboxBuild(t, db, teamID)
	_, second := sandboxBuild(t, db, teamID)

	require.True(t, claimBuild(t, db, buildID, "builder-1", &first))
	assert.False(t, claimBuild(t, db, buildID, "builder-2", &second))

	parent, builder, status := claimedBuild(t, db, buildID)
	assert.Equal(t, &first, parent)
	assert.Equal(t, new("builder-1"), builder)
	assert.Equal(t, types.BuildStatusGroupInProgress, status)
}
