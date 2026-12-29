//go:build linux

package sandbox

import (
	"context"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

// retiringRootfs is a provider whose Close can return before its disk is closed.
type retiringRootfs interface {
	Retired() <-chan struct{}
	DeviceRetained() bool
}

// retireDisk ties to the disk what must last as long as it: its promise in the
// node's budget, and the data plane that serves it. Both follow the disk's own
// release, into another lifecycle's cleanup too, and for a device that Close
// left with its holder both wait until that returns. The cleanup does not.
func (f *Factory) retireDisk(diskID string, disk rootfs.Provider, disksRelease, planeRelease *handover) {
	retiring, ok := disk.(retiringRootfs)
	disksRelease.wrap(func(release func(context.Context) error) func(context.Context) error {
		return func(ctx context.Context) error {
			err := release(ctx)
			if ok {
				afterRetired(retiring, func() { f.diskBudget.release(diskID) })
			} else {
				f.diskBudget.release(diskID)
			}

			return err
		}
	})
	if !ok {
		return
	}
	planeRelease.wrap(func(release func(context.Context) error) func(context.Context) error {
		return func(ctx context.Context) error {
			if !retiring.DeviceRetained() {
				return release(ctx)
			}
			afterRetired(retiring, func() {
				if err := release(context.WithoutCancel(ctx)); err != nil {
					logger.L().Error(ctx, "closing the data plane of a disk that was retired late", zap.Error(err))
				}
			})

			return nil
		}
	})
}

// afterRetired calls f once the disk is closed: now, or later without waiting.
func afterRetired(disk retiringRootfs, f func()) {
	select {
	case <-disk.Retired():
		f()
	default:
		go func() {
			<-disk.Retired()
			f()
		}()
	}
}
