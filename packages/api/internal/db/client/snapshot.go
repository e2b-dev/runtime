package client

import (
	"context"
	"errors"
	"fmt"

	"github.com/flowchartsman/retry"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	pgretry "github.com/e2b-dev/infra/packages/shared/pkg/postgres/retry"
)

// PublishSnapshotBuild serializes the assignment check with admin restores
// and other captures. A transaction bypasses the pool's statement retries,
// so retry transient failures only when the build is still pending.
func (db *Client) PublishSnapshotBuild(ctx context.Context, params queries.FinishSnapshotBuildParams) error {
	cfg := pgretry.DefaultConfig()
	retrier := retry.NewRetrier(cfg.MaxAttempts, cfg.InitialBackoff, cfg.MaxBackoff)

	return retrier.RunContext(ctx, func(ctx context.Context) error {
		client, tx, err := db.WithTx(ctx)
		if err != nil {
			return snapshotWriteError(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		// Take the lock in a separate statement. At READ COMMITTED the next
		// statement sees any assignment committed while this one waited.
		// A deleted source cannot be restored, but a snapshot template may
		// still need the capture to become ready.
		_, err = client.LockAdminSandboxSnapshotTemplate(ctx, params.SandboxID)
		if err != nil && !dberrors.IsNotFoundError(err) {
			return snapshotWriteError(fmt.Errorf("lock snapshot template: %w", err))
		}

		if err := client.FinishSnapshotBuild(ctx, params); err != nil {
			return snapshotWriteError(err)
		}

		if err := tx.Commit(ctx); err != nil {
			// Check this build on the primary. An admin restore can already
			// have made a different build current for the same sandbox.
			status, readErr := db.GetSnapshotBuildStatusAfterCommit(ctx, params.BuildID)
			if readErr != nil {
				return retry.Stop(errors.Join(err, fmt.Errorf("verify snapshot commit: %w", readErr)))
			}
			switch status {
			case types.BuildStatusGroupReady:
				return nil
			case types.BuildStatusGroupInProgress:
				return snapshotWriteError(err)
			default:
				return retry.Stop(err)
			}
		}

		return nil
	})
}

func snapshotWriteError(err error) error {
	if pgretry.IsRetriable(err) || errors.Is(err, pgconn.ErrConnClosed) {
		return err
	}

	return retry.Stop(err)
}
