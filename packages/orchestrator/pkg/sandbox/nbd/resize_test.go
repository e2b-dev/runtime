//go:build linux

package nbd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd/testutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

const templateByte = 0xA5

// templateDevice answers every read, also one past its end, with templateByte,
// so any read of a grown tail that reaches the template shows.
type templateDevice struct{ *testutils.ZeroDevice }

func (templateDevice) ReadAt(_ context.Context, p []byte, _ int64) (int, error) {
	for i := range p {
		p[i] = templateByte
	}

	return len(p), nil
}

func directBuffer(t *testing.T, size int) []byte {
	t.Helper()
	b, err := unix.Mmap(-1, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	require.NoError(t, err)
	t.Cleanup(func() { _ = unix.Munmap(b) })

	return b
}

func openResizeMount(t *testing.T, ff *featureflags.Client, size int64) (*DirectPathMount, *block.Overlay, uint32) {
	t.Helper()
	if os.Geteuid() != 0 {
		t.Skip("kernel NBD requires root")
	}
	zero, err := testutils.NewZeroDevice(size, header.RootfsBlockSize)
	require.NoError(t, err)
	cache, err := block.NewCache(size, header.RootfsBlockSize, filepath.Join(t.TempDir(), "rootfs.cow"), false)
	require.NoError(t, err)
	overlay := block.NewOverlay(templateDevice{zero}, cache)
	t.Cleanup(func() { _ = overlay.Close() })
	mnt, idx, _ := openIoctlMountOn(t, NewDirectPathMount(overlay, newPartitionedPool(t), ff, logger.L()))

	return mnt, overlay, idx
}

func eachAttachInterface(t *testing.T, run func(t *testing.T, ff *featureflags.Client)) {
	t.Helper()
	t.Run("netlink", func(t *testing.T) {
		t.Parallel()
		ff, err := featureflags.NewClient("", "", "")
		require.NoError(t, err)
		run(t, ff)
	})
	t.Run("ioctl", func(t *testing.T) {
		t.Parallel()
		run(t, ioctlTestFlags(t, 4))
	})
}

// The device grows several times while writers and readers keep it busy: no
// request fails, no byte written before or during a resize is lost, and the
// tail reads as zeroes, not as the template, until it is written.
func TestResizeConnectedDeviceUnderIO(t *testing.T) {
	t.Parallel()

	eachAttachInterface(t, func(t *testing.T, ff *featureflags.Client) {
		t.Helper()
		const (
			mib     = int64(1 << 20)
			start   = 64 * mib
			workers = 4
			ioSize  = 64 << 10
		)
		mnt, overlay, idx := openResizeMount(t, ff, start)
		path := GetDevicePath(idx)
		require.Equal(t, mnt.ioctlSession != nil, ff.BoolFlag(t.Context(), featureflags.NBDAttachViaIoctlFlag))
		require.NotContains(t, sysfsAttr(t, idx, "size"), " ")

		stop := make(chan struct{})
		var wg sync.WaitGroup
		var ops atomic.Int64
		for w := range workers {
			buf, back := directBuffer(t, ioSize), directBuffer(t, ioSize)
			f, err := os.OpenFile(path, os.O_RDWR|unix.O_DIRECT, 0)
			require.NoError(t, err)
			wg.Go(func() {
				defer f.Close()
				region := start / workers
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					off := int64(w)*region + rand.Int64N(region/ioSize)*ioSize
					for j := range buf {
						buf[j] = byte(i + j + w + 1)
					}
					if _, err := f.WriteAt(buf, off); !assert.NoError(t, err, "write in flight during a resize") {
						return
					}
					if _, err := f.ReadAt(back, off); !assert.NoError(t, err, "read in flight during a resize") {
						return
					}
					if !assert.True(t, bytes.Equal(buf, back), "data changed at %d", off) {
						return
					}
					ops.Add(2)
				}
			})
		}
		time.Sleep(200 * time.Millisecond)

		size := start
		for _, next := range []int64{65 * mib, 128 * mib, 512 * mib, 1024 * mib} {
			before := ops.Load()
			t0 := time.Now()
			require.NoError(t, overlay.Grow(t.Context(), next))
			grown := time.Now()
			require.NoError(t, mnt.Resize(t.Context(), next))
			resized := time.Now()

			got, err := mnt.DeviceSize()
			require.NoError(t, err)
			require.Equal(t, next, got)
			fresh, err := os.Open(path)
			require.NoError(t, err)
			end, err := fresh.Seek(0, io.SeekEnd)
			require.NoError(t, err)
			require.NoError(t, fresh.Close())
			require.Equal(t, next, end, "a fresh descriptor sees the new end")
			time.Sleep(100 * time.Millisecond)
			t.Logf("%d -> %d MiB: cache %s, device %s, sysfs size %s sectors, %d requests completed around it",
				size/mib, next/mib, grown.Sub(t0), resized.Sub(grown), sysfsAttr(t, idx, "size"), ops.Load()-before)
			require.Greater(t, ops.Load(), before, "I/O kept running")

			f, err := os.OpenFile(path, os.O_RDWR|unix.O_DIRECT, 0)
			require.NoError(t, err)
			chunk := directBuffer(t, int(mib))
			for off := size; off < next; off += mib {
				_, err := f.ReadAt(chunk, off)
				require.NoError(t, err)
				require.True(t, header.IsZero(chunk), "the new tail is not zero at %d", off)
			}
			page := directBuffer(t, 4096)
			for _, off := range []int64{size, next - 4096} {
				for i := range page {
					page[i] = 0x5A
				}
				_, err := f.WriteAt(page, off)
				require.NoError(t, err)
				clear(page)
				_, err = f.ReadAt(page, off)
				require.NoError(t, err)
				require.Equal(t, bytes.Repeat([]byte{0x5A}, 4096), page)
				_, err = f.WriteAt(make([]byte, 4096), off) // unaligned memory is fine for the reset below
				if err != nil {
					clear(page)
					_, err = f.WriteAt(page, off)
				}
				require.NoError(t, err)
			}
			_, err = f.ReadAt(page, next)
			require.ErrorIs(t, err, io.EOF, "nothing past the new end")
			require.NoError(t, f.Close())
			size = next
		}
		close(stop)
		wg.Wait()
		t.Logf("%d requests completed without an error", ops.Load())
		require.NoError(t, mnt.Flush(t.Context()))
	})
}

func TestResizeRefusesWhatItCannotServe(t *testing.T) {
	t.Parallel()

	eachAttachInterface(t, func(t *testing.T, ff *featureflags.Client) {
		t.Helper()
		const start = 8 << 20
		mnt, overlay, _ := openResizeMount(t, ff, start)

		require.NoError(t, mnt.Resize(t.Context(), start), "the current size is a no-op")
		require.Error(t, mnt.Resize(t.Context(), start-4096), "a shrink")
		require.Error(t, mnt.Resize(t.Context(), 2*start), "a size the backend does not serve yet")
		require.NoError(t, overlay.Grow(t.Context(), 2*start))
		require.Error(t, mnt.Resize(t.Context(), 2*start-512), "a partial block")

		got, err := mnt.DeviceSize()
		require.NoError(t, err)
		require.EqualValues(t, start, got, "a refusal changes nothing")
	})
}

// A kernel that answers a reconfigure without applying the size must not pass
// for one that resized the device.
func TestResizeReportsAKernelThatIgnoresTheSize(t *testing.T) {
	t.Parallel()

	ff, err := featureflags.NewClient("", "", "")
	require.NoError(t, err)
	mnt, overlay, _ := openResizeMount(t, ff, 8<<20)
	require.NoError(t, overlay.Grow(t.Context(), 16<<20))
	mnt.ops.netlinkResize = func(uint32, uint64) error { return nil }
	require.ErrorContains(t, mnt.Resize(t.Context(), 16<<20), "the kernel reports")

	refused := errors.New("refused")
	mnt.ops.netlinkResize = func(uint32, uint64) error { return refused }
	require.ErrorIs(t, mnt.Resize(t.Context(), 16<<20), refused)
}
