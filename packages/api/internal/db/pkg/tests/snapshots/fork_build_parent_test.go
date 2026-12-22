package snapshots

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

// A fork's checkpoint reads the files its sandbox was started from. When that
// start was another sandbox's save or another fork's checkpoint, the new
// checkpoint records it: a sandbox that never saved leaves no other row that
// says so.
func TestCreateForkBuild_RecordsWhatTheSandboxWasStartedFrom(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// source returns the build the forked sandbox's run was started from.
		source   func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID, sandboxID string) uuid.UUID
		recorded bool
	}{
		{
			name: "a template's build",
			source: func(t *testing.T, db *testutils.Database, _ uuid.UUID, baseTemplateID, _ string) uuid.UUID {
				t.Helper()

				return testutils.CreateTestBuild(t, t.Context(), db, baseTemplateID, types.BuildStatusGroupReady)
			},
		},
		{
			name: "another sandbox's save",
			source: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID, _ string) uuid.UUID {
				t.Helper()

				other := "sandbox-" + uuid.NewString()

				return testutils.UpsertTestSnapshot(t, t.Context(), db, id.Generate(), other, teamID, baseTemplateID).BuildID
			},
			recorded: true,
		},
		{
			name: "another sandbox's save, after the forked sandbox saved itself in the same run",
			source: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID, sandboxID string) uuid.UUID {
				t.Helper()

				other := "sandbox-" + uuid.NewString()
				saved := testutils.UpsertTestSnapshot(t, t.Context(), db, id.Generate(), other, teamID, baseTemplateID)
				testutils.UpsertTestSnapshot(t, t.Context(), db, id.Generate(), sandboxID, teamID, baseTemplateID)

				return saved.BuildID
			},
			recorded: true,
		},
		{
			name: "a save of another sandbox that was deleted",
			source: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID, _ string) uuid.UUID {
				t.Helper()

				other := "sandbox-" + uuid.NewString()
				saved := testutils.UpsertTestSnapshot(t, t.Context(), db, id.Generate(), other, teamID, baseTemplateID)
				_, err := db.SqlcClient.SoftDeleteSnapshot(t.Context(), queries.SoftDeleteSnapshotParams{TeamID: teamID, SandboxID: other})
				require.NoError(t, err)

				return saved.BuildID
			},
			recorded: true,
		},
		{
			name: "another fork's checkpoint",
			source: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID, _ string) uuid.UUID {
				t.Helper()

				_, checkpoint := testutils.CreateTestForkCheckpoint(t, db, teamID, baseTemplateID, "sandbox-"+uuid.NewString())

				return checkpoint
			},
			recorded: true,
		},
		{
			name: "the sandbox's own save",
			source: func(t *testing.T, db *testutils.Database, teamID uuid.UUID, baseTemplateID, sandboxID string) uuid.UUID {
				t.Helper()

				return testutils.UpsertTestSnapshot(t, t.Context(), db, id.Generate(), sandboxID, teamID, baseTemplateID).BuildID
			},
		},
		{
			name: "a build that has no row",
			source: func(*testing.T, *testutils.Database, uuid.UUID, string, string) uuid.UUID {
				return uuid.New()
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			ctx := t.Context()
			teamID := testutils.CreateTestTeam(t, db)
			baseTemplateID := testutils.CreateTestTemplate(t, db, teamID)
			sandboxID := "sandbox-" + uuid.NewString()
			source := tt.source(t, db, teamID, baseTemplateID, sandboxID)

			fork, err := db.SqlcClient.CreateForkBuild(ctx, queries.CreateForkBuildParams{
				ForkEnvID:          id.Generate(),
				BuildID:            uuid.New(),
				TeamID:             teamID,
				SandboxID:          sandboxID,
				SourceBuildID:      source,
				OriginNodeID:       new("test-node"),
				Vcpu:               2,
				RamMb:              2048,
				TotalDiskSizeMb:    new(int64(1024)),
				KernelVersion:      "6.1.0",
				FirecrackerVersion: "1.4.0",
				EnvdVersion:        new("v1.0.0"),
			})
			require.NoError(t, err)

			var parent *uuid.UUID
			require.NoError(t, db.SqlcClient.TestsRawSQLQuery(ctx,
				"SELECT parent_build_id FROM public.env_builds WHERE id = $1",
				func(rows pgx.Rows) error {
					require.True(t, rows.Next())

					return rows.Scan(&parent)
				},
				fork.BuildID,
			))
			if tt.recorded {
				assert.Equal(t, &source, parent)
			} else {
				assert.Nil(t, parent)
			}
		})
	}
}
