package orchestrator

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	pgretry "github.com/e2b-dev/infra/packages/shared/pkg/postgres/retry"
	redisutils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

// Drop the command tag after PostgreSQL has committed, so the publisher
// cannot tell from its connection whether the write took effect.
type lostSnapshotCommit struct {
	net.Conn

	replies *atomic.Int32
}

func (c *lostSnapshotCommit) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if bytes.Contains(p[:n], []byte("COMMIT\x00")) && c.replies.Add(1) == 1 {
		_ = c.Conn.Close()

		return 0, io.EOF
	}

	return n, err
}

func TestPauseSandboxLostCommitReply(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		offline bool
	}{
		{name: "can verify the commit"},
		{name: "cannot verify the commit", offline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			o, db, node, sbx := newPauseFixture(t, nil)
			node.SetSandboxClient(&pauseCapturingDiskOnlyClient{})
			cache := snapshotcache.NewSnapshotCache(db.SqlcClient, redisutils.SetupInstance(t))
			t.Cleanup(func() { assert.NoError(t, cache.Close(context.WithoutCancel(ctx))) })
			o.snapshotCache = cache
			_, err := cache.Get(ctx, sbx.SandboxID)
			require.ErrorIs(t, err, snapshotcache.ErrSnapshotNotFound)

			var replies atomic.Int32
			publisher, err := sqlcdb.NewClient(ctx, db.ConnStr(), func(cfg *pgxpool.Config, _ *pgretry.Config) {
				cfg.ConnConfig.DialFunc = func(ctx context.Context, network, addr string) (net.Conn, error) {
					if tc.offline && replies.Load() > 0 {
						return nil, errors.New("publisher offline")
					}
					conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
					if err != nil {
						return nil, err
					}

					return &lostSnapshotCommit{Conn: conn, replies: &replies}, nil
				}
			})
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, publisher.Close()) })
			o.sqlcDB = publisher
			_, err = o.pauseSandbox(ctx, node, &sbx, sandbox.RemoveOpts{Action: sandbox.StateActionPause})
			require.Equal(t, int32(1), replies.Load(), "a committed capture must not be published twice")
			if tc.offline {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			ready, err := db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
			require.NoError(t, err)
			resumed, err := cache.Get(ctx, sbx.SandboxID)
			require.NoError(t, err)
			assert.Equal(t, ready.EnvBuild.ID, resumed.EnvBuild.ID)
			assert.True(t, resumed.Snapshot.Config.FilesystemOnly)
		})
	}
}

func TestPauseSandboxRetriesAbortedCommit(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	o, db, node, sbx := newPauseFixture(t, nil)
	node.SetSandboxClient(&pauseSucceedingSandboxClient{})
	_, err := db.SqlcClient.Pool().Exec(ctx, `
		CREATE SEQUENCE commit_attempt;
		CREATE FUNCTION abort_commit_once() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('commit_attempt') = 1 THEN
				RAISE EXCEPTION 'connection failure' USING ERRCODE = '08006';
			END IF;
			RETURN NEW;
		END;
		$$;
		CREATE CONSTRAINT TRIGGER abort_commit AFTER UPDATE ON env_builds
			DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION abort_commit_once();
	`)
	require.NoError(t, err)

	require.NoError(t, pauseError(o.pauseSandbox(ctx, node, &sbx, sandbox.RemoveOpts{Action: sandbox.StateActionPause})))
	_, err = db.SqlcClient.GetLastSnapshot(ctx, sbx.SandboxID)
	require.NoError(t, err)
	var attempts int64
	require.NoError(t, db.SqlcClient.Pool().QueryRow(ctx, "SELECT last_value FROM commit_attempt").Scan(&attempts))
	assert.Equal(t, int64(2), attempts)
}
