//go:build linux

package block

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func sealedMemfd(t *testing.T, size, unusedTail int64) (*Memfd, int) {
	t.Helper()
	fd, err := unix.MemfdCreate("release-test", unix.MFD_ALLOW_SEALING)
	require.NoError(t, err)
	require.NoError(t, unix.Ftruncate(fd, size))
	_, err = unix.FcntlInt(uintptr(fd), unix.F_ADD_SEALS, unix.F_SEAL_SHRINK|unix.F_SEAL_GROW|unix.F_SEAL_SEAL)
	require.NoError(t, err)
	m, err := NewFromFdPrefix(fd, unusedTail)
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	m.Seal()

	return m, fd
}

func allocatedBytes(t *testing.T, fd int) int64 {
	t.Helper()
	var st unix.Stat_t
	require.NoError(t, unix.Fstat(fd, &st))

	return st.Blocks * 512
}

// A file sealed as Firecracker seals its guest memory still lets Release punch the unplugged
// ranges, and keeps its size.
func TestMemfdReleaseOnASealedFile(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	m, fd := sealedMemfd(t, 64*mib, 0)
	require.ErrorIs(t, unix.Ftruncate(fd, 32*mib), unix.EPERM, "the seal refuses shortening")

	require.NoError(t, unix.Fallocate(fd, 0, 32*mib, 8*mib))
	released, err := m.Release(t.Context(), []Range{{Start: 32 * mib, Size: 32 * mib}, {Start: 60 * mib, Size: 8 * mib}})
	require.NoError(t, err)
	assert.Equal(t, 36*mib, released, "the second range is clipped at the end of the mapping")

	var st unix.Stat_t
	require.NoError(t, unix.Fstat(fd, &st))
	assert.Equal(t, 64*mib, st.Size, "the size is kept")
	assert.Zero(t, allocatedBytes(t, fd), "no page is left allocated")
}

// The tail this process never mapped holds no reservation, so Release leaves it alone rather
// than allocate free pages there.
func TestMemfdReleaseStopsAtTheMapping(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	m, fd := sealedMemfd(t, 512*mib, 256*mib)
	require.NoError(t, unix.Fallocate(fd, 0, 384*mib, 2*mib))

	released, err := m.Release(t.Context(), []Range{{Start: 128 * mib, Size: 384 * mib}})
	require.NoError(t, err)
	assert.Equal(t, 128*mib, released)
	assert.Equal(t, 2*mib, allocatedBytes(t, fd), "the page in the unmapped tail is untouched")
}

func TestMemfdReleaseStopsOnCancelAndClose(t *testing.T) {
	t.Parallel()
	const mib = int64(1) << 20
	m, _ := sealedMemfd(t, 512*mib, 0)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	released, err := m.Release(ctx, []Range{{Start: 0, Size: 512 * mib}})
	require.ErrorIs(t, err, context.Canceled)
	assert.Zero(t, released)

	require.NoError(t, m.Close())
	_, err = m.Release(t.Context(), []Range{{Start: 0, Size: 128 * mib}})
	require.ErrorIs(t, err, ErrMemfdClosed)
}

// On a file of huge pages each page is allocated and punched on its own, so a page the guest's
// unplug already discarded borrows one page from the node's pool at most.
//
//nolint:paralleltest // replaces the package's fallocate call and release step
func TestMemfdReleaseGoesOnePageAtATime(t *testing.T) {
	const mib = int64(1) << 20
	var allocs []int64
	fallocateCall = func(fd int, mode uint32, off, size int64) error {
		if mode == 0 {
			allocs = append(allocs, size)
		}

		return unix.Fallocate(fd, mode, off, size)
	}
	step := releaseStep
	releaseStep = func(int) int64 { return 32 * mib }
	t.Cleanup(func() {
		fallocateCall = unix.Fallocate
		releaseStep = step
	})

	m, fd := sealedMemfd(t, 256*mib, 0)
	released, err := m.Release(t.Context(), []Range{{Start: 128 * mib, Size: 128 * mib}})
	require.NoError(t, err)
	assert.Equal(t, 128*mib, released)
	assert.Zero(t, allocatedBytes(t, fd))
	assert.Equal(t, []int64{32 * mib, 32 * mib, 32 * mib, 32 * mib}, allocs)
}

// A signal interrupting an allocation or a punch, as the Go runtime's preemption signal does while
// the kernel allocates huge pages, is retried: the release still gives back every range.
//
//nolint:paralleltest // replaces the package's fallocate call
func TestMemfdReleaseRetriesInterruptedFallocate(t *testing.T) {
	const mib = int64(1) << 20
	interrupted := map[uint32]int{}
	calls := 0
	fallocateCall = func(fd int, mode uint32, off, size int64) error {
		calls++
		if interrupted[mode] < 2 {
			interrupted[mode]++

			return unix.EINTR
		}

		return unix.Fallocate(fd, mode, off, size)
	}
	t.Cleanup(func() { fallocateCall = unix.Fallocate })

	m, fd := sealedMemfd(t, 512*mib, 0)
	released, err := m.Release(t.Context(), []Range{{Start: 256 * mib, Size: 128 * mib}})
	require.NoError(t, err)
	assert.Equal(t, 128*mib, released)
	assert.Zero(t, allocatedBytes(t, fd))
	assert.Equal(t, 2, interrupted[0], "the allocation was retried")
	assert.Equal(t, 2, interrupted[unix.FALLOC_FL_PUNCH_HOLE|unix.FALLOC_FL_KEEP_SIZE], "the punch was retried")
	assert.Equal(t, 6, calls)
}
