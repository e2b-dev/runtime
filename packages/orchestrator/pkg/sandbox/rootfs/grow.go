//go:build linux

package rootfs

import (
	"context"
	"errors"
	"fmt"
	"math"

	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

var (
	// ErrGrowNotSupported is returned for a disk or an attachment that cannot
	// change size while it is attached.
	ErrGrowNotSupported = errors.New("the rootfs cannot grow while attached")
	// ErrShrink refuses a size below the disk's current one.
	ErrShrink = errors.New("a disk only grows")
	// ErrInvalidSize refuses a size no disk can have.
	ErrInvalidSize = errors.New("not a size a disk can have")
)

// maxDiskSize is what the block tracker of the writable cache can address.
const maxDiskSize = int64(math.MaxUint32) * header.RootfsBlockSize

// CheckGrowth reports whether a disk of current bytes may grow to size bytes.
// The size it has is allowed, and nothing to do.
func CheckGrowth(current, size int64) error {
	switch {
	case size <= 0 || size%header.RootfsBlockSize != 0 || size > maxDiskSize:
		return fmt.Errorf("%w: %d bytes", ErrInvalidSize, size)
	case size < current:
		return fmt.Errorf("%w: from %d to %d bytes", ErrShrink, current, size)
	}

	return nil
}

// errDeviceHeld refuses a grow while another one, a tool or a capture has the
// device, and a capture while a grow has it.
var errDeviceHeld = errors.New("the rootfs device is in use by another operation")

type contextPather interface {
	PathWithContext(ctx context.Context) (string, error)
}

// PathWithContext is Path, and gives up when ctx ends before the device is ready.
func (p *AttachedDisk) PathWithContext(ctx context.Context) (string, error) {
	if a, ok := p.attachment.(contextPather); ok {
		return a.PathWithContext(ctx)
	}

	return p.Path()
}

// HoldDevice runs use with the device kept attached: a Close meanwhile waits
// for a moment, and then retires the device once use returned. release false
// means whatever used the device could not be shown to have ended. The device
// then stays attached and out of the pool for the life of this process, since
// the next sandbox's disk could end up behind it.
func (p *AttachedDisk) HoldDevice(ctx context.Context, use func(path string) (release bool, err error)) error {
	path, err := p.PathWithContext(ctx)
	if err != nil {
		return err
	}
	if !p.growMu.TryLock() {
		return errDeviceHeld
	}
	release := false
	defer func() {
		if release {
			p.growMu.Unlock()
		}
	}()
	if p.custody.Load() != diskAvailable {
		release = true

		return p.unavailable()
	}
	release, err = use(path)
	if !release {
		p.logger.Error(ctx, "a tool on the rootfs device could not be shown to have ended; the device is kept", zap.String("device_path", path), zap.Error(err))
	}

	return err
}

type resizableAttachment interface {
	Resize(ctx context.Context, size int64) error
	DeviceSize() (int64, error)
}

// Grow extends the disk to size bytes in total, first the bytes behind the
// device and then the device, so no request can reach past what the disk
// stores. A disk that already has the size is left alone, which makes a retry
// safe. If the device does not take the size, the disk goes back to the
// device's: the two never differ when Grow returns, unless the device cannot
// say its size, and then the disk stays the larger one.
//
// The end of ctx cannot interrupt a system call, but no step starts after it.
// applied, unless nil, gets the size the disk has when the grow is over, while
// the grow still has the device: a Close that returned without errDeviceHeld
// comes after it. It is not called for a disk that is being closed.
//
// The device may be in use meanwhile. Whoever reads its size only on open, as
// Firecracker does, has to open it again to see the growth.
func (p *AttachedDisk) Grow(ctx context.Context, size int64, applied func(size int64)) error {
	return telemetry.Observe0(ctx, tracer, "cow-grow", func(ctx context.Context) error {
		telemetry.SetAttributes(ctx, attribute.Int64("rootfs.size", size))
		disk, diskOK := p.disk.(growableDisk)
		attachment, attachmentOK := p.attachment.(resizableAttachment)
		if !diskOK || !attachmentOK {
			return ErrGrowNotSupported
		}
		if _, err := p.PathWithContext(ctx); err != nil {
			return fmt.Errorf("wait for the device: %w", err)
		}

		if !p.growMu.TryLock() {
			return errDeviceHeld
		}
		defer p.growMu.Unlock()
		if !p.captureMu.TryLock() {
			return errDeviceHeld
		}
		defer p.captureMu.Unlock()
		if p.custody.Load() != diskAvailable {
			return p.unavailable()
		}
		if applied != nil {
			defer func() {
				if now, err := disk.Size(context.WithoutCancel(ctx)); err == nil {
					applied(now)
				}
			}()
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		current, err := disk.Size(ctx)
		if err != nil {
			return fmt.Errorf("disk size: %w", err)
		}
		if err := CheckGrowth(current, size); err != nil {
			return err
		}
		if err := disk.Grow(ctx, size); err != nil {
			return fmt.Errorf("grow disk: %w", err)
		}
		if err = ctx.Err(); err == nil {
			err = attachment.Resize(ctx, size)
		}
		if err == nil {
			return nil
		}
		err = fmt.Errorf("grow device: %w", err)
		if deviceSize, sizeErr := attachment.DeviceSize(); sizeErr != nil {
			err = errors.Join(err, sizeErr)
		} else if undoErr := disk.UndoGrow(deviceSize); undoErr != nil {
			err = errors.Join(err, undoErr)
		}

		return err
	})
}
