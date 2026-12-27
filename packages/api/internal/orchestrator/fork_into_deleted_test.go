package orchestrator

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
)

// A fork on an enrolled cluster in a deleted project is refused and the forked
// sandbox ended, where any other failure of the fork's insert puts it back to
// Running.
func TestCreateForkCheckpoint_IntoADeletedProjectEndsTheSandbox(t *testing.T) {
	t.Parallel()

	f, client := newSaveFixture(t, consts.LocalClusterID, []uuid.UUID{consts.LocalClusterID})
	deleteProjectOf(t, f)

	_, err := f.o.CreateForkCheckpoint(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)

	requireEnded(t, f, client, err)
	requireInvalidatedWhileHeld(t, client)
}

// lostFirstAnswer runs the first CreateForkBuild and then answers no row, as
// a repeat of the statement is answered when it overlapped its first attempt.
// It runs a later one and then answers secondErr, when that is set.
type lostFirstAnswer struct {
	queries.DBTX

	secondErr error
	lost      atomic.Bool
}

func (d *lostFirstAnswer) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	row := d.DBTX.QueryRow(ctx, sql, args...)
	if !strings.Contains(sql, "-- name: CreateForkBuild ") {
		return row
	}
	if d.lost.CompareAndSwap(false, true) {
		return lostRow{Row: row, err: pgx.ErrNoRows}
	}
	if d.secondErr != nil {
		return lostRow{Row: row, err: d.secondErr}
	}

	return row
}

// lostRow scans the row and then answers err in its place.
type lostRow struct {
	pgx.Row

	err error
}

func (r lostRow) Scan(dest ...any) error {
	if err := r.Row.Scan(dest...); err != nil {
		return err
	}

	return r.err
}

// The fork statement also answers no row when a repeat of it overlapped its
// first attempt, and then it has refused nothing. On an enrolled cluster a
// second run only tells the two apart: when it finds the fork that attempt
// committed, or fails, the fork fails on the first answer, as it does on any
// other cluster, where there is no second run. The sandbox keeps running in
// all three.
func TestCreateForkCheckpoint_ALostAnswerIsNotARefusal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		enrolled []uuid.UUID
		// secondErr is what the second run of the statement answers, when set.
		secondErr error
	}{
		{name: "own cluster enrolled", enrolled: []uuid.UUID{consts.LocalClusterID}},
		{name: "own cluster enrolled, the second run fails", enrolled: []uuid.UUID{consts.LocalClusterID}, secondErr: errors.New("the connection was lost")},
		{name: "a different cluster enrolled", enrolled: []uuid.UUID{uuid.New()}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f, client := newSaveFixture(t, consts.LocalClusterID, tt.enrolled)
			db := *f.o.sqlcDB
			db.Queries = queries.New(&lostFirstAnswer{DBTX: f.o.sqlcDB.Pool(), secondErr: tt.secondErr})
			f.o.sqlcDB = &db

			_, err := f.o.CreateForkCheckpoint(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)

			require.NotErrorIs(t, err, ErrSandboxDeleted)
			require.ErrorIs(t, err, pgx.ErrNoRows, "the fork fails on the first answer")
			captures, _ := client.asked()
			assert.Zero(t, captures, "the node is not asked to checkpoint")
			requireRunning(t, f, client)
		})
	}
}
