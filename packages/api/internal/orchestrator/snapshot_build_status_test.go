package orchestrator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
)

// newSnapshotBuildFixture returns an orchestrator on a test database and a build
// in the non-terminal status a snapshot starts out in.
func newSnapshotBuildFixture(t *testing.T) (*Orchestrator, *testutils.Database, pendingSnapshot) {
	t.Helper()

	o, db, node, sbx := newPauseFixture(t, nil)
	build, err := o.beginSnapshotBuild(t.Context(), sbx, node, false)
	require.NoError(t, err)

	return o, db, build
}

// cancelledContext stands in for a request whose client disconnected.
func cancelledContext(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	return ctx
}

func buildFinishedAt(t *testing.T, db *testutils.Database, buildID uuid.UUID) *time.Time {
	t.Helper()

	var finishedAt *time.Time

	err := db.SqlcClient.TestsRawSQLQuery(t.Context(),
		"SELECT finished_at FROM public.env_builds WHERE id = $1",
		func(rows pgx.Rows) error {
			if !rows.Next() {
				return errors.New("build not found")
			}

			return rows.Scan(&finishedAt)
		},
		buildID,
	)
	require.NoError(t, err)

	return finishedAt
}

// A build left at 'snapshotting' hides its template from
// ListTeamSnapshotTemplates for good, so a cancelled request must not abandon
// the terminal write.
func TestFinishSnapshotBuild_OutlivesCancelledRequest(t *testing.T) {
	t.Parallel()

	o, db, build := newSnapshotBuildFixture(t)

	require.NoError(t, o.finishSnapshotBuild(cancelledContext(t), build, false, false))

	assert.Equal(t, types.BuildStatusGroupReady, testutils.GetBuildStatusGroup(t, t.Context(), db, build.BuildID))
	assert.NotNil(t, buildFinishedAt(t, db, build.BuildID), "a terminal build must record finished_at")
}

func TestFinishSnapshotBuild_WritesSuccessStatus(t *testing.T) {
	t.Parallel()

	o, db, build := newSnapshotBuildFixture(t)
	require.NoError(t, o.finishSnapshotBuild(t.Context(), build, false, false))

	last, err := db.SqlcClient.GetLastSnapshot(t.Context(), build.params.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, build.BuildID, last.EnvBuild.ID)
	assert.Equal(t, types.BuildStatusGroupReady, last.EnvBuild.StatusGroup)
	assert.NotNil(t, last.EnvBuild.FinishedAt)
}

// Detaching drops the request deadline, and the pool sets no statement timeout,
// so the write needs a bound of its own.
func TestFinishSnapshotBuild_GivesUpWhenBlocked(t *testing.T) {
	t.Parallel()

	o, db, build := newSnapshotBuildFixture(t)

	// Hold a row lock so the status write cannot proceed.
	_, tx, err := db.SqlcClient.WithTx(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = tx.Rollback(context.WithoutCancel(t.Context()))
	})

	_, err = tx.Exec(t.Context(), "SELECT id FROM public.env_builds WHERE id = $1 FOR UPDATE", build.BuildID)
	require.NoError(t, err)

	start := time.Now()
	err = o.finishSnapshotBuild(t.Context(), build, false, false)
	elapsed := time.Since(start)

	require.ErrorIs(t, err, context.DeadlineExceeded, "a blocked status write must give up on its own budget")
	assert.Less(t, elapsed, 2*buildStatusWriteTimeout, "the write must be bounded by its own budget")
}

// Failing a build is subject to the same rule.
func TestFailSnapshotBuild_OutlivesCancelledRequest(t *testing.T) {
	t.Parallel()

	o, db, build := newSnapshotBuildFixture(t)

	o.failSnapshotBuild(cancelledContext(t), build.BuildID, errors.New("checkpoint exploded"))

	assert.Equal(t, types.BuildStatusGroupFailed, testutils.GetBuildStatusGroup(t, t.Context(), db, build.BuildID))
	assert.NotNil(t, buildFinishedAt(t, db, build.BuildID), "a terminal build must record finished_at")
}
