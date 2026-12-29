//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd/testutils"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

func budgetWith(available int64) *diskBudget {
	b := newDiskBudget()
	b.available = func(string) (int64, error) { return available, nil }
	b.retained = func() int64 { return 0 }

	return b
}

func TestDiskBudget(t *testing.T) {
	t.Parallel()
	const gib = int64(1) << 30
	b := budgetWith(11 * gib)

	_, err := b.admit("", "a", 10*gib+4096)
	require.ErrorIs(t, err, ErrNoDiskSpace, "the reserve stays free")
	_, err = b.admit("", "a", 6*gib)
	require.NoError(t, err)
	_, err = b.admit("", "b", 4*gib+4096)
	require.ErrorIs(t, err, ErrNoDiskSpace)
	settle, err := b.admit("", "b", 4*gib)
	require.NoError(t, err)

	settleRepeat, err := b.admit("", "a", 6*gib)
	require.NoError(t, err, "a repeated grow does not count its own disk twice")
	settleRepeat(false)
	_, err = b.admit("", "c", 4096)
	require.ErrorIs(t, err, ErrNoDiskSpace, "an undone repeat leaves the first promise")

	settle(false)
	_, err = b.admit("", "c", 4*gib)
	require.NoError(t, err)
	b.release("c")

	settleLate, err := b.admit("", "a", 7*gib)
	require.NoError(t, err)
	b.release("a")
	settleLate(false)
	require.Empty(t, b.promises, "an undo after the release brings no promise back")

	settleOld, err := b.admit("", "a", 4*gib)
	require.NoError(t, err)
	_, err = b.admit("", "a", 5*gib)
	require.NoError(t, err)
	settleOld(false)
	require.Equal(t, 5*gib, b.promises["a"].size(), "an undo is of its own admission only")
	b.release("a")

	b.retained = func() int64 { return maxRetainedDevices }
	_, err = b.admit("", "d", 4096)
	require.ErrorIs(t, err, ErrNoDiskSpace, "a node whose devices are stuck grows no more")
	b.retained = func() int64 { return 0 }
	failure := errors.New("statfs")
	b.available = func(string) (int64, error) { return 0, failure }
	_, err = b.admit("", "d", 4096)
	require.ErrorIs(t, err, failure)
}

// While admissions of one disk overlap, the disk counts for the largest that is
// open or kept, whatever the order in which they are made and settled.
func TestDiskBudgetUndoesInAnyOrder(t *testing.T) {
	t.Parallel()
	const gib = int64(1) << 30
	for name, sizes := range map[string][]int64{
		"smaller, then larger": {gib, 3 * gib},
		"larger, then smaller": {3 * gib, gib},
		"equal":                {2 * gib, 2 * gib},
		"three that grow":      {gib, 2 * gib, 3 * gib},
		"the largest between":  {gib, 3 * gib, 2 * gib},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, order := range orders(len(sizes)) {
				for kept := range 1 << len(sizes) {
					b := budgetWith(11 * gib)
					var settles []func(bool)
					counted := slices.Clone(sizes)
					for i, size := range sizes {
						settle, err := b.admit("", "a", size)
						require.NoError(t, err)
						settles = append(settles, settle)
						requireCounted(t, b, slices.Max(sizes[:i+1]), "admitted %d", i)
					}
					for _, i := range order {
						keep := kept>>i&1 == 1
						settles[i](keep)
						if !keep {
							counted[i] = 0
						}
						requireCounted(t, b, slices.Max(counted), "order %v, kept %b, settled %d", order, kept, i)
					}
				}
			}
		})
	}
}

func orders(n int) [][]int {
	if n == 0 {
		return [][]int{nil}
	}
	var all [][]int
	for _, order := range orders(n - 1) {
		for at := range n {
			all = append(all, slices.Insert(slices.Clone(order), at, n-1))
		}
	}

	return all
}

// requireCounted checks what another disk can still get on a volume with 10 GiB
// to give.
func requireCounted(t *testing.T, b *diskBudget, want int64, step string, args ...any) {
	t.Helper()
	const gib = int64(1) << 30
	step = fmt.Sprintf(step, args...)
	_, err := b.admit("", "b", 10*gib-want+4096)
	require.ErrorIs(t, err, ErrNoDiskSpace, step)
	settle, err := b.admit("", "b", 10*gib-want)
	require.NoError(t, err, step)
	settle(false)
}

func TestDiskBudgetForgetsWhatCannotCountAgain(t *testing.T) {
	t.Parallel()
	b := budgetWith(1 << 50)
	admit := func(size int64) func(bool) {
		settle, err := b.admit("", "a", size)
		require.NoError(t, err)

		return settle
	}
	for i := range int64(1000) {
		larger, smaller, equal := admit((i+3)*growMiB), admit((i+1)*growMiB), admit((i+1)*growMiB)
		smaller(true)
		larger(false)
		equal(i%2 == 0)
	}
	require.Equal(t, 1000*growMiB, b.promises["a"].kept)
	require.Empty(t, b.promises["a"].open)

	beforeTheRelease := admit(2000 * growMiB)
	b.release("a")
	require.Empty(t, b.promises)
	admit(growMiB)(true)
	beforeTheRelease(true)
	require.Equal(t, growMiB, b.promises["a"].size())
}

func TestDiskBudgetReadsTheCacheVolume(t *testing.T) {
	t.Parallel()
	b := newDiskBudget()
	b.retained = func() int64 { return 0 }
	dir := t.TempDir()

	_, err := b.admit(dir+"/missing", "a", 1<<60)
	require.ErrorIs(t, err, os.ErrNotExist)
	_, err = b.admit(dir, "a", 1<<60)
	require.ErrorIs(t, err, ErrNoDiskSpace)
	require.Empty(t, b.promises)
}

func TestAvailableBytesCountsFragments(t *testing.T) {
	t.Parallel()
	st := unix.Statfs_t{Bavail: 3 << 18, Bsize: 1 << 20, Frsize: 4096}
	require.Equal(t, int64(3)<<30, availableBytes(st))
}

// The number read is the volume's free space in bytes, and admit refuses at it.
// Other processes write to the volume too, so all of this has to agree, to 1 MiB,
// in one of many short attempts. A wrong number agrees in none.
func TestDiskBudgetReadsTheFreeSpace(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		b := newDiskBudget()
		b.retained = func() int64 { return 0 }

		var st unix.Statfs_t
		require.NoError(c, unix.Statfs(dir, &st))
		free := int64(st.Bavail) * st.Frsize // POSIX counts f_bavail in fragments

		read, err := volumeAvailable(dir)
		require.NoError(c, err)
		require.InDelta(c, free, read, float64(growMiB))

		_, err = b.admit(dir, "a", free-diskBudgetReserve-growMiB)
		require.NoError(c, err, "just below the free space")
		_, err = b.admit(dir, "a", free-diskBudgetReserve+growMiB)
		require.ErrorIs(c, err, ErrNoDiskSpace, "just above the free space")
	}, 10*time.Second, time.Millisecond)
}

// A disk that wrote its 6 GiB and then discards them can write them again. The
// free space is read before the discard, in the middle of the admission.
func TestDiskBudgetCountsWhatADiscardGivesBack(t *testing.T) {
	t.Parallel()
	const gib = int64(1) << 30
	b := budgetWith(11 * gib)
	_, err := b.admit("", "a", 6*gib)
	require.NoError(t, err)
	written := 6 * gib
	b.available = func(string) (int64, error) {
		free := 11*gib - written
		written = 0

		return free, nil
	}
	_, err = b.admit("", "b", 4*gib)
	require.ErrorIs(t, err, ErrNoDiskSpace)
	_, err = b.admit("", "b", 5*gib)
	require.ErrorIs(t, err, ErrNoDiskSpace, "both could be written in full")
	_, err = b.admit("", "b", 4*gib)
	require.NoError(t, err)
}

type fakeRetiring struct {
	rootfs.Provider

	retired  chan struct{}
	retained bool
}

func (f *fakeRetiring) Retired() <-chan struct{} { return f.retired }
func (f *fakeRetiring) DeviceRetained() bool     { return f.retained }

// Between a reboot in place and the boot after it no other disk gets the space,
// and a boot that fails gives it back only once the disk is closed.
func TestDiskPromiseFollowsTheDisk(t *testing.T) {
	t.Parallel()
	f := &Factory{diskBudget: budgetWith(diskBudgetReserve + 8*growMiB)}
	disk := &fakeRetiring{retired: make(chan struct{}), retained: true}
	planeClosed := make(chan struct{})
	first, plane := newHandover(func(context.Context) error { return nil }), newHandover(func(context.Context) error {
		close(planeClosed)

		return nil
	})
	f.retireDisk("disk", disk, first, plane)
	_, err := f.diskBudget.admit("", "disk", 8*growMiB)
	require.NoError(t, err)
	requireNoSpace := func(when string) {
		_, err := f.diskBudget.admit("", "other", growMiB)
		require.ErrorIs(t, err, ErrNoDiskSpace, when)
	}

	release, ok := first.take()
	require.True(t, ok)
	releasePlane, ok := plane.take()
	require.True(t, ok)
	require.NoError(t, first.run(t.Context()))
	requireNoSpace("the disk was handed over, and nobody has it yet")

	second := newHandover(release)
	requireNoSpace("the next lifecycle has it")
	require.NoError(t, second.run(t.Context()))
	require.NoError(t, releasePlane(t.Context()))
	requireNoSpace("the boot failed and its device is still in use")
	select {
	case <-planeClosed:
		require.Fail(t, "the plane was closed under the disk")
	default:
	}

	close(disk.retired)
	<-planeClosed
	require.Eventually(t, func() bool {
		_, err := f.diskBudget.admit("", "other", growMiB)

		return err == nil
	}, 5*time.Second, time.Millisecond)
}

// The cleanup of a sandbox whose grow or tool does not return, with a real
// device: its network slot goes back promptly, and the plane, the space and the
// device wait for the holder.
func TestCleanupGoesOnWithoutAHeldDevice(t *testing.T) {
	t.Parallel()
	for name, late := range map[string]error{"it ends late": nil, "it fails late": errors.New("late")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			pool := startedDevicePool(t)
			if pool == nil {
				t.Skip("requires root and the nbd module")
			}
			base, err := testutils.NewZeroDevice(4*growMiB, header.RootfsBlockSize)
			require.NoError(t, err)
			flags, err := featureflags.NewClient("", "", "")
			require.NoError(t, err)
			disk, err := rootfs.NewNBDProvider(t.Context(), base, t.TempDir()+"/rootfs.cow", pool, flags, logger.NewNopLogger())
			require.NoError(t, err)
			f := &Factory{diskBudget: budgetWith(1 << 50)}
			id := uuid.NewString()
			_, err = f.diskBudget.admit("", id, 8*growMiB)
			require.NoError(t, err)

			cleanup := NewCleanup()
			networkReleased, planeReleased := make(chan struct{}), make(chan struct{})
			cleanup.Add(t.Context(), func(context.Context) error {
				close(networkReleased)

				return nil
			})
			plane := newHandover(func(context.Context) error {
				close(planeReleased)

				return nil
			})
			cleanup.Add(t.Context(), plane.run)
			release := newHandover(nil)
			startRootfsProviderVia(t.Context(), t.Context(), cleanup, disk, release, logger.NewNopLogger())
			f.retireDisk(id, disk, release, plane)

			holding, letGo, let := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			go func() {
				let <- disk.HoldDevice(t.Context(), func(string) (bool, error) {
					close(holding)
					<-letGo

					return true, late
				})
			}()
			<-holding
			start := time.Now()
			require.Error(t, cleanup.Run(t.Context()), "the device that stays is reported")
			require.Less(t, time.Since(start), 10*time.Second)
			<-networkReleased
			require.True(t, disk.DeviceRetained())
			select {
			case <-planeReleased:
				require.Fail(t, "the plane was closed under the disk")
			case <-disk.Retired():
				require.Fail(t, "the device was closed under its holder")
			default:
			}
			f.diskBudget.mu.Lock()
			require.Len(t, f.diskBudget.promises, 1)
			f.diskBudget.mu.Unlock()

			close(letGo)
			require.ErrorIs(t, <-let, late)
			<-disk.Retired()
			<-planeReleased
			require.Eventually(t, func() bool {
				f.diskBudget.mu.Lock()
				defer f.diskBudget.mu.Unlock()

				return len(f.diskBudget.promises) == 0
			}, 5*time.Second, time.Millisecond)
		})
	}
}
