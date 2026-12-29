//go:build linux

package smoketest

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

// fillFiles of 16 MiB are half as much again as the volume holds.
const fillFiles = 48

// guestTools copies what the guest needs once its disk fails into memory.
const guestTools = `cp /bin/dd /bin/sha256sum /bin/cat /bin/dmesg /bin/basename /dev/shm/ && mkdir -p /fill && sync; `

// fill writes files of 16 MiB with direct writes and fsync until five of them
// failed, and returns how many were acknowledged and how many failed.
func (g *cacheGuest) fill(t *testing.T, ctx context.Context) (acknowledged, failed int) {
	t.Helper()
	out := g.sh(t, ctx, guestTools+`w=0
for i in $(seq `+strconv.Itoa(fillFiles)+`); do /dev/shm/dd if=/dev/urandom of=/dev/shm/x bs=1M count=16 status=none; s=$(/dev/shm/sha256sum < /dev/shm/x)
if /dev/shm/dd if=/dev/shm/x of=/fill/$i bs=1M oflag=direct conv=fsync 2>/dev/shm/why; then echo "$s" > /dev/shm/$i.sum; else w=$((w+1)); [ $w -ge 5 ] && break; fi; done
set -- /dev/shm/*.sum; [ -e "$1" ] || shift; echo "$# $w $(/dev/shm/cat /dev/shm/why | head -1)"`)
	_, err := fmt.Sscan(out, &acknowledged, &failed)
	require.NoError(t, err, out)
	t.Logf("guest wrote 16 MiB files with fsync: acknowledged %d, failed %d; last message: %s", acknowledged, failed, out)

	return acknowledged, failed
}

type readBack struct{ failed, wrong int }

// check reads every acknowledged file back past the guest's own cache.
func (g *cacheGuest) check(t *testing.T, ctx context.Context, when string) readBack {
	t.Helper()
	out := g.sh(t, ctx, `echo 3 > /proc/sys/vm/drop_caches; r=0; bad=0; why=
for s in /dev/shm/*.sum; do i=${s##*/}; i=${i%.sum}; e=$(/dev/shm/dd if=/fill/$i of=/dev/shm/x bs=1M iflag=direct status=none 2>&1) || { r=$((r+1)); why=${why:-$e}; continue; }
[ "$(/dev/shm/sha256sum < /dev/shm/x)" = "$(/dev/shm/cat $s)" ] || bad=$((bad+1)); done
echo "$r $bad first: $why"; /dev/shm/dmesg | grep -E 'EXT4-fs|JBD2|I/O error' | tail -4; grep ' / ' /proc/mounts`)
	var res readBack
	_, err := fmt.Sscan(out, &res.failed, &res.wrong)
	require.NoError(t, err, out)
	t.Logf("%s: acknowledged files that fail to read %d, that read other bytes %d\n%s", when, res.failed, res.wrong, out)

	return res
}

// dropHostCaches writes the sandboxes' devices and the cache volume back, as
// memory pressure does, and drops every clean page of the host.
func (e *cacheEnv) dropHostCaches(t *testing.T) {
	t.Helper()
	links, err := filepath.Glob(filepath.Join(e.small, "*.link"))
	require.NoError(t, err)
	require.NotEmpty(t, links)
	for _, link := range append(links, e.small) {
		f, err := os.Open(link)
		require.NoError(t, err)
		t.Logf("host sync of %s: %v", filepath.Base(link), f.Sync())
		require.NoError(t, f.Close())
	}
	unix.Sync()
	require.NoError(t, os.WriteFile("/proc/sys/vm/drop_caches", []byte("1"), 0o200))
}

func (g *cacheGuest) writeCache(t *testing.T, ctx context.Context) string {
	t.Helper()

	return g.sh(t, ctx, "cat /sys/block/vda/queue/write_cache")
}

// TestFullCacheVolumeWithoutGuestFlush fills the volume that holds the disk
// caches from inside a guest whose disk takes no flushes. Its fsync cannot fail, but what the host lost fails to read instead of reading as
// older content, and the disk is never captured without it.
func TestFullCacheVolumeWithoutGuestFlush(t *testing.T) { //nolint:paralleltest // fills a volume and drops the host's caches
	e, ctx := newCacheEnv(t, smallCacheSize)
	build := e.template(t, ctx, "full-cache", featureflags.DefaultFirecrackerVersion)
	g := e.start(t, ctx, build)
	require.Equal(t, "write through", g.writeCache(t, ctx))

	acknowledged, _ := g.fill(t, ctx)
	e.dropHostCaches(t)
	got := g.check(t, ctx, "after the host dropped its caches")
	assert.Zero(t, got.wrong, "files that read back other bytes")
	assert.Positive(t, got.failed)
	assert.Less(t, got.failed, acknowledged, "what the volume holds still reads")

	_, err := g.pause(ctx)
	require.ErrorIs(t, err, sandbox.ErrDiskWritesLost)
	require.Equal(t, "alive", g.sh(t, ctx, "echo alive"))
	t.Logf("close: %v", g.close(ctx))
	next := e.start(t, ctx, build)
	next.sh(t, ctx, "head -c 64M /dev/urandom > /works && sync")
}

// TestLateLossKeepsTheSandbox has the disk refuse writes that leave the guest
// only once the capture has begun, after its first check of the disk. The
// guest runs on in place, with its filesystem thawed, and is captured once the
// volume has room and the data is written again: no served Firecracker trips
// over the error of the writes that were replaced.
func TestLateLossKeepsTheSandbox(t *testing.T) { //nolint:paralleltest // fills a volume
	type variant struct {
		version string
		opts    []sandbox.PauseOption
	}
	variants := map[string]variant{
		"filesystem-only pause": {featureflags.DefaultFirecrackerVersion, []sandbox.PauseOption{sandbox.WithFilesystemSnapshot()}},
	}
	versions, err := featureflags.FirecrackerVersionsFallback(featureflags.FirecrackerVersionMap, os.Getenv(featureflags.FirecrackerVersionsEnv))
	require.NoError(t, err)
	for line, version := range versions {
		variants["pause on "+line] = variant{version: version}
	}
	for name, v := range variants { //nolint:paralleltest // see above
		t.Run(name, func(t *testing.T) {
			e, ctx := newCacheEnv(t, smallCacheSize, v.version)
			// The guest syncs inside the capture, which moves the loss there.
			e.source.Update(e.source.Flag(featureflags.ReclaimConfigFlag.Key()).ValueForAll(
				ldvalue.ObjectBuild().Set("sync", ldvalue.Int(20000)).Build()))
			g := e.start(t, ctx, e.template(t, ctx, "full-cache", v.version))
			// The guest's kernel zeroes inode tables in the background and never
			// writes a lost one again, so that has to stop first.
			g.sh(t, ctx, "mount -o remount,noinit_itable / && sync; echo 400000000 > /proc/sys/vm/dirty_background_bytes; echo 400000000 > /proc/sys/vm/dirty_bytes; echo 60000 > /proc/sys/vm/dirty_expire_centisecs")
			require.NoError(t, g.CheckDiskStored(ctx))
			ballast, err := os.Create(filepath.Join(e.small, "ballast"))
			require.NoError(t, err)
			defer ballast.Close()
			require.NoError(t, unix.Fallocate(int(ballast.Fd()), 0, 0, (e.freeMiB(t)-48)*mib))

			g.sh(t, ctx, "head -c 128M /dev/urandom > /dev/shm/x; cat /dev/shm/x > /late")
			require.NoError(t, g.CheckDiskStored(ctx), "nothing is lost when the capture begins")
			_, err = g.pause(ctx, v.opts...)
			t.Logf("%s: %v", name, err)
			require.ErrorIs(t, err, sandbox.ErrDiskWritesLost)
			require.NotErrorIs(t, err, sandbox.ErrSandboxLost)

			require.NoError(t, os.Remove(ballast.Name()))
			require.NoError(t, ballast.Close())
			before := g.sh(t, ctx, "cat /proc/uptime | cut -d. -f1")
			t.Logf("the guest ran on at uptime %s s", before)
			// In place: a lost block that the guest only frees stays lost.
			sum := g.sh(t, ctx, "dd if=/dev/shm/x of=/late bs=1M conv=notrunc,fsync status=none && rm /dev/shm/x && sync && sha256sum /late")
			paused, err := g.pause(ctx, v.opts...)
			require.NoError(t, err, "the disk is whole again")
			require.NoError(t, g.close(ctx))
			next := e.start(t, ctx, paused)
			require.Equal(t, sum, next.sh(t, ctx, "sha256sum /late"))
		})
	}
}

// fillCache leaves the cache volume no room but for free bytes, the volume's
// reserve for root included.
func (e *cacheEnv) fillCache(t *testing.T, free int64) (empty func()) {
	t.Helper()
	ballast, err := os.Create(filepath.Join(e.small, "ballast"))
	require.NoError(t, err)
	t.Cleanup(func() { ballast.Close() })
	size := int64(0)
	for step := 64 * mib; step >= 4096; {
		if err := unix.Fallocate(int(ballast.Fd()), 0, size, step); err != nil {
			require.ErrorIs(t, err, unix.ENOSPC)
			step /= 2

			continue
		}
		size += step
	}
	require.NoError(t, ballast.Truncate(size-free))

	return func() { require.NoError(t, os.Remove(ballast.Name())); require.NoError(t, ballast.Close()) }
}

// TestLossRepairedBeforeTheFirstCheck has the disk refuse writes and store
// them again before anything asks whether it holds them all. Firecracker's
// descriptor still carries the error, and its snapshot must not trip over it.
func TestLossRepairedBeforeTheFirstCheck(t *testing.T) { //nolint:paralleltest // fills a volume and drops the host's caches
	e, ctx := newCacheEnv(t, smallCacheSize)
	first := e.start(t, ctx, e.template(t, ctx, "full-cache", featureflags.DefaultFirecrackerVersion))
	first.sh(t, ctx, "head -c 32M /dev/urandom > /late && head -c 32M /dev/urandom > /dev/shm/x && sync")
	build, err := first.pause(ctx)
	require.NoError(t, err)
	require.NoError(t, first.close(ctx))

	// The resumed guest writes over blocks its filesystem has and its new cache
	// does not. The filesystem is frozen meanwhile, or the full volume loses
	// blocks of its journal too, which only the journal writes again.
	g := e.start(t, ctx, build)
	g.sh(t, ctx, `cp /bin/dd /dev/shm/ && filefrag -v -b4096 /late | tr -d .: | awk '$1 ~ /^[0-9]+$/ {print "/dev/shm/dd if=/dev/shm/x of=/dev/vda bs=4k oflag=direct conv=notrunc status=none skip=" $2, "seek=" $4, "count=" $6}' > /dev/shm/overwrite && test -s /dev/shm/overwrite && fsfreeze -f /`)
	e.dropHostCaches(t)
	empty := e.fillCache(t, 0)
	const overwrite = "sh -e /dev/shm/overwrite"
	g.sh(t, ctx, overwrite)
	e.dropHostCaches(t)
	require.Positive(t, g.lostFiles(t, ctx, "/late"), "the disk refused the file")
	empty()
	g.sh(t, ctx, overwrite)
	e.dropHostCaches(t)
	g.sh(t, ctx, "fsfreeze -u /")

	paused, err := g.pause(ctx)
	if err != nil {
		require.ErrorIs(t, err, sandbox.ErrDiskWritesLost)
		t.Logf("the first check still reports the error of the replaced writes: %v", err)
		paused, err = g.pause(ctx)
	}
	require.NoError(t, err)
	require.NoError(t, g.close(ctx))
	e.start(t, ctx, paused).sh(t, ctx, "cmp /dev/shm/x /late")
}

// lostFiles counts the files of which some block does not read back.
func (g *cacheGuest) lostFiles(t *testing.T, ctx context.Context, files string) int {
	t.Helper()
	out := g.sh(t, ctx, "echo 3 > /proc/sys/vm/drop_caches; n=0; for f in "+files+"; do dd if=$f of=/dev/null bs=1M iflag=direct status=none 2>/dev/null || n=$((n+1)); done; echo $n")
	n, err := strconv.Atoi(out)
	require.NoError(t, err, out)

	return n
}

// TestHeldWritesStayWithThePausedGuest pauses the guest on a full volume while
// Firecracker holds its writes back for the drive's rate limit. No check of the
// disk can see them, so nothing may perform them until the guest runs again:
// the snapshot carries them, and its guest has them stored.
func TestHeldWritesStayWithThePausedGuest(t *testing.T) { //nolint:paralleltest // fills a volume
	versions, err := featureflags.FirecrackerVersionsFallback(featureflags.FirecrackerVersionMap, os.Getenv(featureflags.FirecrackerVersionsEnv))
	require.NoError(t, err)
	for line, version := range versions { //nolint:paralleltest // see above
		t.Run(line, func(t *testing.T) {
			e, ctx := newCacheEnv(t, smallCacheSize, version)
			// Replaces, at the resume, the limit the snapshot carries.
			e.source.Update(e.source.Flag(featureflags.BlockDriveThrottleConfig.Key()).ValueForAll(ldvalue.Parse([]byte(
				`{"ops":{"bucketSize":1000000,"oneTimeBurst":0,"refillTimeMs":1000},"bandwidth":{"bucketSize":-1,"oneTimeBurst":0,"refillTimeMs":1000}}`))))
			g := e.start(t, ctx, e.template(t, ctx, "full-cache", version))
			g.sh(t, ctx, "mount -o remount,noinit_itable / && fallocate -l 16M /late && head -c 16M /dev/urandom > /dev/shm/x && cp /bin/dd /bin/sleep /dev/shm/ && cat $(grep -o '/[^ ]*$' /proc/$$/maps | sort -u) > /dev/null && sync")
			require.NoError(t, g.CheckDiskStored(ctx))
			empty := e.fillCache(t, 0)

			// One request per refill, and the read takes one. Other requests of the
			// guest can come first, so the wait covers several refills. Its
			// programs and the shell are in memory: loading them would be held too.
			g.limitDrive(t, ctx, `{"ops":{"size":1,"refill_time":20000}}`)
			held := g.sh(t, ctx, `cd /dev/shm
(./dd if=/dev/vda of=/dev/null bs=4k count=1 iflag=direct && : > read-done; ./dd if=x of=/late bs=1M oflag=direct conv=notrunc) > out 2>&1 &
echo $! > pid
for ((i = 0; i < 1500; i++)); do
	read -r _ writes < /sys/block/vda/inflight
	[ -e read-done ] && [ "$writes" != 0 ] && break
	./sleep 0.1
done
[ -e read-done ] && echo "done $writes" || echo "waiting $writes"`)
			t.Logf("the read, and the writes in flight: %s", held)
			require.Equal(t, "done", strings.Fields(held)[0], "the read took a request")
			require.NotEqual(t, "0", strings.Fields(held)[1], "writes are held")
			require.NoError(t, g.CheckDiskStored(ctx), "the writes have not reached the disk")

			paused, err := g.pause(ctx)
			require.NoError(t, err, "no write reached the full disk")
			empty()
			require.NoError(t, g.close(ctx))
			sums := e.start(t, ctx, paused).sh(t, ctx, "while [ -e /proc/$(cat /dev/shm/pid) ]; do sleep 0.1; done; grep -v copied /dev/shm/out | xargs; echo 3 > /proc/sys/vm/drop_caches; sha256sum < /dev/shm/x; sha256sum < /late")
			lines := strings.Split(sums, "\n")
			require.Len(t, lines, 3, sums)
			require.Equal(t, "1+0 records in 1+0 records out 16+0 records in 16+0 records out", lines[0])
			require.Equal(t, lines[1], lines[2], "the writes the guest had under way are stored")
		})
	}
}

// limitDrive sets the rate limiter of the running VM's drive.
func (g *cacheGuest) limitDrive(t *testing.T, ctx context.Context, limiter string) {
	t.Helper()
	sockets, err := filepath.Glob(filepath.Join(os.TempDir(), "fc-"+g.Runtime.SandboxID+"-*.sock"))
	require.NoError(t, err)
	require.Len(t, sockets, 1)
	client := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", sockets[0])
	}}}
	defer client.CloseIdleConnections()
	drive := g.Config.FirecrackerConfig.RootfsDriveIDOrDefault()
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, "http://localhost/drives/"+drive, strings.NewReader(`{"drive_id":"`+drive+`","rate_limiter":`+limiter+`}`))
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
}
