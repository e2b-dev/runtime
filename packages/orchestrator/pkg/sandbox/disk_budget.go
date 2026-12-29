//go:build linux

package sandbox

import (
	"errors"
	"fmt"
	"slices"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
)

// ErrNoDiskSpace refuses a grow the node's cache volume cannot back.
var ErrNoDiskSpace = errors.New("the node has no space for the larger disk")

// diskBudgetReserve is what a grow leaves free on the cache volume.
const diskBudgetReserve = int64(1) << 30

// maxRetainedDevices is how many devices that a grow did not give back a node
// may have and still grow disks. More of them mean that its kernel or its
// storage is stuck, and the node wants draining and a restart.
const maxRetainedDevices = 4

// diskBudget decides whether the volume that holds the writable caches can back
// a larger disk. A cache is a sparse file, so a volume that is too small shows
// only when a guest's write is already acknowledged, and then as lost data.
//
// The rule: diskBudgetReserve stays free on the volume even if this disk, and
// every disk grown before on this node, still writes all of its size. What a
// disk has written already is not subtracted, although the volume's free space
// is less by it too: a discard or a fold gives such blocks back at any time, and
// the disk may write them again. So the rule refuses early rather than late.
//
// It is a check at admission and not a quota. Disks that never grew are not
// counted, as nothing counts them today, and neither is what snapshots, memory
// and other users of the volume will write. They can still fill it afterwards.
type diskBudget struct {
	// available and retained are replaced in tests.
	available func(dir string) (int64, error)
	retained  func() int64

	mu sync.Mutex
	// promises are the sizes of the grown disks by diskID, which a disk keeps
	// when a reboot in place gives it to another lifecycle.
	promises map[string]*diskPromise
}

// diskPromise is what one disk counts for: the largest of its admissions that
// are open or were kept.
type diskPromise struct {
	kept int64
	open []int64
}

func (p *diskPromise) size() int64 {
	size := p.kept
	for _, admitted := range p.open {
		size = max(size, admitted)
	}

	return size
}

func newDiskBudget() *diskBudget {
	return &diskBudget{available: volumeAvailable, retained: rootfs.RetainedDevices, promises: map[string]*diskPromise{}}
}

// checkDevices refuses a grow on a node that has maxRetainedDevices. It reserves
// nothing: grows that passed it at the same time can go over that number.
func (b *diskBudget) checkDevices() error {
	if n := b.retained(); n >= maxRetainedDevices {
		return fmt.Errorf("%w: %d devices are still with grows that did not end", ErrNoDiskSpace, n)
	}

	return nil
}

// admit records that the disk may reach size bytes on the volume of dir, or
// refuses with ErrNoDiskSpace. The caller calls settle once: to keep the
// promise until the release of the disk, or to take back this admission. After a
// release it does nothing.
func (b *diskBudget) admit(dir, diskID string, size int64) (settle func(keep bool), err error) {
	if err := b.checkDevices(); err != nil {
		return nil, err
	}
	available, err := b.available(dir) // without the lock, which a stop takes too
	if err != nil {
		return nil, fmt.Errorf("free space of the cache volume: %w", err)
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	mine := b.promises[diskID]
	if mine == nil {
		mine = &diskPromise{}
	}
	free := available - diskBudgetReserve - max(size, mine.size())
	for id, promised := range b.promises {
		if id != diskID {
			free -= promised.size()
		}
	}
	if free < 0 {
		return nil, fmt.Errorf("%w: %d MiB are free, %d MiB too few for this and the disks grown before", ErrNoDiskSpace, available>>20, (-free+(1<<20)-1)>>20)
	}

	mine.open = append(mine.open, size)
	b.promises[diskID] = mine

	return func(keep bool) {
		b.mu.Lock()
		defer b.mu.Unlock()
		if b.promises[diskID] != mine {
			return
		}
		i := slices.Index(mine.open, size) // of equal ones any will do
		mine.open = slices.Delete(mine.open, i, i+1)
		if keep {
			mine.kept = max(mine.kept, size)
		}
		if mine.size() == 0 {
			delete(b.promises, diskID)
		}
	}, nil
}

// release forgets a disk whose cache is closed.
func (b *diskBudget) release(diskID string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.promises, diskID)
}

func volumeAvailable(dir string) (int64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(dir, &st); err != nil {
		return 0, fmt.Errorf("statfs %s: %w", dir, err)
	}

	return availableBytes(st), nil
}

// f_bavail counts fragments. ext4 and XFS have them as large as a block, but a
// FUSE filesystem may say another size for each.
func availableBytes(st unix.Statfs_t) int64 {
	return int64(st.Bavail) * st.Frsize
}
