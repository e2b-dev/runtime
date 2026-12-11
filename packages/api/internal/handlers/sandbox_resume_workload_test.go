package handlers

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// A resume restores the workload the creator named from the snapshot. A fork
// starts a sandbox that creator did not start, so it carries none, and the
// orchestrator names the fork itself.
func TestResumeCarriesTheWorkload(t *testing.T) {
	t.Parallel()

	stored := sandboxtypes.Workload{Type: "batch", ID: "job-1", Revision: "7"}
	for name, tc := range map[string]struct {
		stored sandboxtypes.Workload
		fork   bool
		want   sandboxtypes.Workload
	}{
		"resume with a workload":    {stored: stored, want: stored},
		"resume without a workload": {},
		"fork":                      {stored: stored, fork: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			teamID := testutils.CreateTestTeam(t, db)
			sandboxID := "i" + id.Generate()
			totalDiskSize := int64(1024)
			envdVersion := "v1.0.0"
			_, err := db.SqlcClient.UpsertSnapshot(t.Context(), queries.UpsertSnapshotParams{
				TemplateID:         id.Generate(),
				TeamID:             teamID,
				SandboxID:          sandboxID,
				BaseTemplateID:     testutils.CreateTestTemplate(t, db, teamID),
				StartedAt:          pgtype.Timestamptz{Time: time.Now(), Valid: true},
				Vcpu:               2,
				RamMb:              2048,
				TotalDiskSizeMb:    &totalDiskSize,
				Metadata:           dbtypes.JSONBStringMap{},
				KernelVersion:      "6.1.0",
				FirecrackerVersion: "1.4.0",
				EnvdVersion:        &envdVersion,
				OriginNodeID:       "test-node",
				StatusGroup:        dbtypes.BuildStatusGroupReady,
				Config:             &dbtypes.PausedSandboxConfig{WorkloadType: tc.stored.Type, WorkloadID: tc.stored.ID, WorkloadRevision: tc.stored.Revision},
			})
			require.NoError(t, err)

			store := &APIStore{snapshotCache: snapshotcache.NewSnapshotCache(db.SqlcClient, redis_utils.SetupInstance(t))}

			startedID := sandboxID
			if tc.fork {
				startedID = "i" + id.Generate()
			}
			data, apiErr := store.buildResumeSandboxDataFromSnapshot(sandboxID, startedID, nil, nil)(t.Context())
			require.Nil(t, apiErr)

			assert.Equal(t, tc.want, data.Workload)
		})
	}
}
