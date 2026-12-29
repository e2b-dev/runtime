//go:build linux

package smoketest

import (
	"testing"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

// TestLateLossWithGuestFlush has the disk refuse writes that leave the guest
// only once the capture has begun. A guest that is offered a flush learns of it
// itself: its own sync or freeze fails, before the capture's last check. The
// sandbox runs on all the same, thawed.
func TestLateLossWithGuestFlush(t *testing.T) { //nolint:paralleltest // fills a volume
	for name, v := range map[string]struct { //nolint:paralleltest // see above
		sync bool
		opts []sandbox.PauseOption
	}{
		"the freeze fails":          {opts: []sandbox.PauseOption{sandbox.WithFilesystemSnapshot()}},
		"a sync before it fails":    {sync: true, opts: []sandbox.PauseOption{sandbox.WithFilesystemSnapshot()}},
		"the sync of a pause fails": {sync: true},
	} {
		t.Run(name, func(t *testing.T) {
			e, ctx := newCacheEnv(t, smallCacheSize)
			if v.sync {
				e.source.Update(e.source.Flag(featureflags.ReclaimConfigFlag.Key()).ValueForAll(
					ldvalue.ObjectBuild().Set("sync", ldvalue.Int(20000)).Build()))
			}
			g := e.start(t, ctx, e.buildFlushing(t, ctx, featureflags.DefaultFirecrackerVersion))
			require.Equal(t, "write back", g.writeCache(t, ctx))
			g.sh(t, ctx, "cp /bin/cat /dev/shm/; mount -o remount,noinit_itable / && sync; echo 400000000 > /proc/sys/vm/dirty_background_bytes; echo 400000000 > /proc/sys/vm/dirty_bytes; echo 60000 > /proc/sys/vm/dirty_expire_centisecs")
			require.NoError(t, g.CheckDiskStored(ctx))
			e.fillCache(t, 48*mib)
			g.sh(t, ctx, "head -c 128M /dev/urandom > /late")
			require.NoError(t, g.CheckDiskStored(ctx), "nothing is lost when the capture begins")

			_, err := g.pause(ctx, v.opts...)
			t.Logf("pause: %v", err)
			require.ErrorIs(t, err, sandbox.ErrDiskWritesLost)
			require.NotErrorIs(t, err, sandbox.ErrSandboxLost)
			require.Equal(t, "alive", g.sh(t, ctx, "echo alive"))
			// A frozen root would hold the write; one the guest made read-only refuses it.
			t.Logf("a write in the guest: %s", g.sh(t, ctx, "touch /written 2>&1 && echo stored; grep ' / ' /proc/mounts"))
		})
	}
}
