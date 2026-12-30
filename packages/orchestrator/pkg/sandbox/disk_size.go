//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

var errDiskSizeUnknown = errors.New("the rootfs does not report its size")

// DiskSizeMB is the size the root disk has on the host, in MiB, whether or not
// the guest's filesystem fills it. It takes no lock and does no I/O, answers
// after the sandbox stopped, and shows a grow's size before the grow returns.
//
// false means that the size is not known, or not final: a grow may still change
// it, also after the sandbox ended if a system call of the grow is stuck. The
// value is then the last size known, 0 if there is none.
func (s *Sandbox) DiskSizeMB() (int64, bool) {
	// In this order, because a grow stores the size before it clears the mark.
	changing := s.diskSizeChanging.Load()
	size := s.diskSize.Load()

	return size >> 20, size > 0 && !changing
}

// AllocatedDiskMB is DiskSizeMB for a sum over sandboxes: the last size known,
// or the size the sandbox was asked for where its disk never told one.
func (s *Sandbox) AllocatedDiskMB() int64 {
	if sizeMB, _ := s.DiskSizeMB(); sizeMB > 0 {
		return sizeMB
	}

	return s.Config.totalDiskSizeMB()
}

// LateGrowForTest is a grow that outlived its caller, for tests in other
// packages. It ends when end is called with the size of the disk.
func (s *Sandbox) LateGrowForTest(ctx context.Context) (end func(size int64), err error) {
	if err := s.diskSizeMu.LockWithContext(ctx); err != nil {
		return nil, err
	}

	return func(size int64) {
		s.diskSize.Store(size)
		s.settleLateGrow(ctx, nil)
	}, nil
}

// SettleDiskSizeForTest ends a grow at size bytes, for tests in other packages.
func (s *Sandbox) SettleDiskSizeForTest(ctx context.Context, size int64) error {
	s.diskSize.Store(size)

	return s.settleDiskConfigInTurn(ctx)
}

// SetDiskSizeForTest is for tests in other packages.
func (s *Sandbox) SetDiskSizeForTest(size int64, changing bool) {
	s.diskSize.Store(size)
	s.diskSizeChanging.Store(changing)
}

// recordInitialDiskSize sets the size a new sandbox starts with: its disk's,
// or its template's where the disk cannot say.
func (s *Sandbox) recordInitialDiskSize(ctx context.Context) {
	var size int64
	err := errDiskSizeUnknown
	if sizer, ok := s.rootfs.(rootfs.Sizer); ok {
		size, err = sizer.Size(ctx)
	}
	if err != nil {
		var device block.ReadonlyDevice
		if device, err = s.Template.Rootfs(ctx); err == nil {
			size, err = device.Size(ctx)
		}
	}
	if err != nil {
		s.log().Warn(ctx, "the size of the root disk is not known", zap.Error(err))

		return
	}
	s.diskSize.Store(size)
}

// atCurrentDiskSize returns the header a snapshot of the disk is composed
// over: the template's, at the size the disk has now. Every pause path takes
// its header from here, so none can record the template's size for a disk that
// has grown. The grown tail is mapped by the diff itself, which holds each of
// its blocks as written or as empty.
func atCurrentDiskSize(ctx context.Context, original *header.Header, disk rootfs.Provider) (*header.Header, error) {
	sizer, ok := disk.(rootfs.Sizer)
	if !ok {
		return original, nil
	}
	size, err := sizer.Size(ctx)
	if err != nil {
		return nil, fmt.Errorf("get current rootfs size: %w", err)
	}

	return original.Resized(uint64(size)), nil
}
