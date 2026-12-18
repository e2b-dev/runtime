package orchestrator

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
)

func forkCheckpointSnapshotBuilds(t *testing.T, db *testutils.Database, sandboxID string) int {
	t.Helper()

	var count int
	err := db.SqlcClient.TestsRawSQLQuery(t.Context(),
		`SELECT count(*)
		 FROM public.snapshots s
		 JOIN public.env_build_assignments eba ON eba.env_id = s.env_id
		 WHERE s.sandbox_id = $1`,
		func(rows pgx.Rows) error {
			rows.Next()

			return rows.Scan(&count)
		},
		sandboxID,
	)
	require.NoError(t, err)

	return count
}

func forkCheckpointRefusal(t *testing.T, code codes.Code, userCode orchestrator.UserErrorCode) error {
	t.Helper()

	refusal, err := status.New(code, "refused").WithDetails(&orchestrator.UserError{Code: userCode, HttpStatus: 503})
	require.NoError(t, err)

	return refusal.Err()
}

// The fork handler may only let an idempotency key retry a checkpoint failure
// that wrote nothing. A node refusal arrives after the snapshot row and its
// build were committed, so those stay recorded; a draining replica refuses
// before any write.
func TestCreateSnapshotTemplate_ForkRefusalsFollowCommittedBuild(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		err  error
		want error
	}{
		"checkpoint in progress": {
			err:  forkCheckpointRefusal(t, codes.FailedPrecondition, orchestrator.UserErrorCode_CHECKPOINT_IN_PROGRESS),
			want: PauseRefusedCheckpointInProgressError{},
		},
		"guest agent unresponsive": {
			err:  forkCheckpointRefusal(t, codes.ResourceExhausted, orchestrator.UserErrorCode_ENVD_UNRESPONSIVE),
			want: PauseRefusedEnvdUnresponsiveError{},
		},
		"node queue full": {
			err:  status.Error(codes.ResourceExhausted, "starting sandboxes queue is full"),
			want: PauseQueueExhaustedError{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newKindFixture(t, test.err)
			require.Zero(t, forkCheckpointSnapshotBuilds(t, f.db, f.sbx.SandboxID))

			_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: "default"})
			require.ErrorIs(t, err, test.want)

			require.Equal(t, 1, forkCheckpointSnapshotBuilds(t, f.db, f.sbx.SandboxID))
			buildStatus, finished := snapshotBuildStatus(t, f.db, f.sbx.SandboxID)
			assert.Equal(t, types.BuildStatusGroupFailed, buildStatus)
			assert.True(t, finished)
			assert.Equal(t, sandbox.StateRunning, f.state(t))
		})
	}

	t.Run("draining", func(t *testing.T) {
		t.Parallel()

		f := newKindFixture(t, nil)
		require.NoError(t, f.o.Drain(t.Context()))

		_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: "default"})
		require.ErrorIs(t, err, ErrDraining)

		assert.Zero(t, forkCheckpointSnapshotBuilds(t, f.db, f.sbx.SandboxID))
		assert.Empty(t, f.client.requests)
		assert.Equal(t, sandbox.StateRunning, f.state(t))
	})

	t.Run("lifecycle held", func(t *testing.T) {
		t.Parallel()
		f := newKindFixture(t, nil)
		require.NoError(t, f.o.sandboxStore.HoldExecution(t.Context(), sandbox.Hold{
			TeamID: f.sbx.TeamID, SandboxID: f.sbx.SandboxID, ExecutionID: f.sbx.ExecutionID,
			SourceNodeID: f.sbx.NodeID, ID: uuid.NewString(),
		}, time.Now().Add(time.Minute).Truncate(time.Millisecond)))
		_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: "default"})
		require.ErrorIs(t, err, sandbox.ErrLifecycleHeld)
		assert.Zero(t, forkCheckpointSnapshotBuilds(t, f.db, f.sbx.SandboxID))
		assert.Empty(t, f.client.requests)
		assert.Equal(t, sandbox.StateRunning, f.state(t))
	})
}
