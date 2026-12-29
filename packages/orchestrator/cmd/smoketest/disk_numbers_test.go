//go:build linux

package smoketest

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

// guestDiskWorkloads each time one write pattern, in microseconds. The caches
// are written back before each, so none pays for the one before it. Each has to
// leave count files of size bytes.
var guestDiskWorkloads = []struct {
	name, command string
	files         string
	count, size   int
}{
	{"first write, 512 MiB direct", "dd if=/dev/shm/r of=/bench/a bs=1M count=512 iflag=fullblock oflag=direct status=none", "/bench/a", 1, 512 << 20},
	{"rewrite, 512 MiB direct", "dd if=/dev/shm/r of=/bench/a bs=1M count=512 iflag=fullblock oflag=direct conv=notrunc status=none", "/bench/a", 1, 512 << 20},
	{"first write, 512 MiB buffered and one fsync", "dd if=/dev/shm/r of=/bench/b bs=1M count=512 iflag=fullblock conv=fsync status=none", "/bench/b", 1, 512 << 20},
	{"2000 appends of 4 KiB, each synced", "dd if=/dev/shm/r of=/bench/c bs=4k count=2000 iflag=fullblock oflag=dsync status=none", "/bench/c", 1, 2000 * 4096},
	{"2000 rewrites of 4 KiB, each synced", "dd if=/dev/shm/r of=/bench/c bs=4k count=2000 iflag=fullblock oflag=dsync conv=notrunc status=none", "/bench/c", 1, 2000 * 4096},
	{"300 new files of 16 KiB, each synced", "for i in $(seq 300); do dd if=/dev/shm/r of=/bench/f$i bs=16k count=1 iflag=fullblock conv=fsync status=none; done", "/bench/f*", 300, 16 << 10},
	{"3000 new files of 4 KiB, no sync", `mkdir /bench/many; p=$(</dev/shm/4k); for i in $(seq 3000); do printf %s "$p" > /bench/many/$i; done`, "/bench/many/*", 3000, 4096},
}

// guestDiskSetup leaves a pipe that repeats 64 MiB of random bytes, so nothing
// is stored as a hole. Its writer outlives readers that stop early.
const guestDiskSetup = `set -e -o pipefail; mkdir /bench; mkfifo /dev/shm/r
head -c 64M /dev/urandom > /dev/shm/x; head -c 3072 /dev/urandom | base64 -w0 > /dev/shm/4k
[ "$(stat -c %s /dev/shm/x /dev/shm/4k | xargs)" = "67108864 4096" ]
(set +e; while :; do cat /dev/shm/x /dev/shm/x /dev/shm/x /dev/shm/x /dev/shm/x /dev/shm/x /dev/shm/x /dev/shm/x > /dev/shm/r; done) > /dev/null 2>&1 &
sleep 0.1`

// requireFiles fails unless exactly count files of size bytes match the pattern.
func (g *cacheGuest) requireFiles(t *testing.T, ctx context.Context, files string, count, size int) {
	t.Helper()
	require.Equal(t, fmt.Sprintf("%d %d", count, size), g.sh(t, ctx, "set -o pipefail; stat -c %s "+files+" | sort | uniq -c | xargs"), "number and size of %s", files)
}

// TestGuestDiskNumbers prints how long write patterns take in a guest, one line
// per sample. SMOKE_DISK_NUMBERS is a comma-separated list of plain and flush
// (a guest whose disk takes flushes).
func TestGuestDiskNumbers(t *testing.T) { //nolint:paralleltest // measures
	guests := os.Getenv("SMOKE_DISK_NUMBERS")
	if guests == "" {
		t.Skip("SMOKE_DISK_NUMBERS is not set")
	}
	e, ctx := newCacheEnv(t, 0)
	for round := range 2 {
		for kind := range strings.SplitSeq(guests, ",") {
			build := e.buildPlain
			if kind == "flush" {
				build = e.buildFlushing
			}
			g := e.start(t, ctx, build(t, ctx, featureflags.DefaultFirecrackerVersion))
			g.sh(t, ctx, guestDiskSetup)
			for _, w := range guestDiskWorkloads {
				out := g.sh(t, ctx, fmt.Sprintf("set -e; sync; sleep 0.5; s=$(date +%%s%%N); %s; e=$(date +%%s%%N); echo $(((e-s)/1000))", w.command))
				g.requireFiles(t, ctx, w.files, w.count, w.size)
				fmt.Printf("NUMBER\t%s\t%d\t%s\t%s\n", kind, round, w.name, strings.TrimSpace(out))
			}
			g.sh(t, ctx, "dd if=/dev/shm/r of=/bench/d bs=1M count=256 iflag=fullblock oflag=direct status=none")
			g.requireFiles(t, ctx, "/bench/d", 1, 256<<20)
			start := time.Now()
			_, err := g.pause(ctx)
			require.NoError(t, err)
			fmt.Printf("NUMBER\t%s\t%d\t%s\t%d\n", kind, round, "pause after the workloads above and 256 MiB of direct writes", time.Since(start).Microseconds())
			require.NoError(t, g.close(ctx))
		}
	}
}
