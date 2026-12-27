package orchestrator

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
)

// Count the underlying rows too. A failed build, or a resume environment
// without a ready assignment, is invisible to the public list queries.
func requirePrivateForkRows(t *testing.T, db *testutils.Database, sandboxID string, want int) {
	t.Helper()

	var forks, assignments, resumes, templates, resumeEnvs int
	err := db.SqlcClient.Pool().QueryRow(t.Context(), `
		SELECT
		    (SELECT count(*) FROM public.forks WHERE sandbox_id = $1),
		    (SELECT count(*) FROM public.forks f
		     JOIN public.envs e ON e.id = f.env_id AND e.source = 'fork' AND NOT e.public
		     JOIN public.env_builds b ON b.id = f.build_id AND b.env_id = e.id AND b.team_id = e.team_id
		     JOIN public.env_build_assignments a ON a.env_id = e.id AND a.build_id = b.id
		     WHERE f.sandbox_id = $1 AND a.tag = 'default'),
		    (SELECT count(*) FROM public.snapshots WHERE sandbox_id = $1),
		    (SELECT count(*) FROM public.snapshot_templates WHERE sandbox_id = $1),
		    (SELECT count(*) FROM public.envs WHERE source = 'snapshot')`, sandboxID).
		Scan(&forks, &assignments, &resumes, &templates, &resumeEnvs)
	require.NoError(t, err)
	require.Equal(t, want, forks)
	require.Equal(t, want, assignments)
	require.Zero(t, resumes)
	require.Zero(t, templates)
	require.Zero(t, resumeEnvs)
}

func forkCheckpointRefusal(t *testing.T, code codes.Code, userCode orchestrator.UserErrorCode) error {
	t.Helper()

	refusal, err := status.New(code, "refused").WithDetails(&orchestrator.UserError{Code: userCode, HttpStatus: 503})
	require.NoError(t, err)

	return refusal.Err()
}

// The fork handler may only let an idempotency key retry a checkpoint failure
// that wrote nothing. A node refusal leaves a failed private build. A
// draining replica refuses before any write.
func TestCreateForkCheckpoint_RefusalsFollowCommittedBuild(t *testing.T) {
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
		"disk writes lost": {
			err:  diskWritesLostPauseErr(),
			want: PauseRefusedDiskWritesLostError{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newKindFixture(t, test.err)
			requirePrivateForkRows(t, f.db, f.sbx.SandboxID, 0)

			_, err := f.o.CreateForkCheckpoint(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
			require.ErrorIs(t, err, test.want)

			requirePrivateForkRows(t, f.db, f.sbx.SandboxID, 1)
			buildID := uuid.MustParse(f.client.lastRequest(t).GetBuildId())
			var buildStatus types.BuildStatusGroup
			var finished bool
			require.NoError(t, f.db.SqlcClient.Pool().QueryRow(t.Context(),
				"SELECT status_group, finished_at IS NOT NULL FROM public.env_builds WHERE id = $1", buildID).
				Scan(&buildStatus, &finished))
			assert.Equal(t, types.BuildStatusGroupFailed, buildStatus)
			assert.True(t, finished)
			assert.Equal(t, sandbox.StateRunning, f.state(t))
		})
	}

	t.Run("draining", func(t *testing.T) {
		t.Parallel()

		f := newKindFixture(t, nil)
		require.NoError(t, f.o.Drain(t.Context()))

		_, err := f.o.CreateForkCheckpoint(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
		require.ErrorIs(t, err, ErrDraining)

		requirePrivateForkRows(t, f.db, f.sbx.SandboxID, 0)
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
		_, err := f.o.CreateForkCheckpoint(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
		require.ErrorIs(t, err, sandbox.ErrLifecycleHeld)
		requirePrivateForkRows(t, f.db, f.sbx.SandboxID, 0)
		assert.Empty(t, f.client.requests)
		assert.Equal(t, sandbox.StateRunning, f.state(t))
	})
}
