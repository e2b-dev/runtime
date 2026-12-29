//go:build linux

package nbd

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/Merovius/nbd/nbdnl"
	"github.com/mdlayher/netlink"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// nbdAttrSizeBytes is NBD_ATTR_SIZE_BYTES (include/uapi/linux/nbd-netlink.h).
// The kernel takes it in a reconfigure message; nbdnl has no option for it.
const nbdAttrSizeBytes = 2

// DeviceSize asks the kernel for the size of the connected device in bytes.
func (d *DirectPathMount) DeviceSize() (int64, error) {
	if d.deviceFile == nil {
		return 0, errors.New("no NBD device open")
	}

	return blockDeviceSize(d.deviceFile)
}

// Resize grows the connected device to size bytes in place, through the
// interface it was attached with, and confirms the size the kernel then
// reports. The backend must already serve size. Requests in flight carry on. A
// device that already has the size is left alone. After an error DeviceSize
// tells whether the kernel took the new size.
//
// The caller must keep Close and Flush out for the duration.
func (d *DirectPathMount) Resize(ctx context.Context, size int64) error {
	return telemetry.Observe0(ctx, tracer, "direct-path-mount-resize", func(ctx context.Context) error {
		telemetry.SetAttributes(ctx,
			attribute.Int64("nbd.device_index", int64(d.deviceIndex)),
			attribute.Int64("nbd.device_size", size),
		)

		current, err := d.DeviceSize()
		if err != nil {
			return err
		}
		if size == current {
			return nil
		}
		if size < current || size%int64(d.blockSize) != 0 {
			return fmt.Errorf("resize NBD device %d from %d to %d bytes: only growth by whole %d-byte blocks is supported",
				d.deviceIndex, current, size, d.blockSize)
		}
		backend, err := d.Backend.Size(ctx)
		if err != nil {
			return fmt.Errorf("backend size: %w", err)
		}
		if backend < size {
			return fmt.Errorf("resize NBD device %d to %d bytes: the backend serves only %d", d.deviceIndex, size, backend)
		}

		if err := ctx.Err(); err != nil {
			return err
		}
		if d.ioctlSession != nil {
			err = resizeIoctl(d.deviceFile, uint64(size), d.blockSize)
		} else {
			err = d.ops.netlinkResize(d.deviceIndex, uint64(size))
		}
		if err != nil {
			return fmt.Errorf("resize NBD device %d to %d bytes: %w", d.deviceIndex, size, err)
		}

		// The kernel ignores what it does not know, so a kernel that cannot
		// resize a connected device may still answer without an error.
		got, err := d.DeviceSize()
		if err != nil {
			return err
		}
		if got != size {
			return fmt.Errorf("resize NBD device %d to %d bytes: the kernel reports %d", d.deviceIndex, size, got)
		}

		return nil
	})
}

// resizeNetlink sends a reconfigure message with the size attribute. The
// absent timeouts and the empty socket list leave the connection as it is.
func resizeNetlink(index uint32, size uint64) error {
	return nbdnl.Reconfigure(index, nil, 0, 0, func(e *netlink.AttributeEncoder) {
		e.Uint64(nbdAttrSizeBytes, size)
	})
}

// resizeIoctl sets the size of a device whose session is parked in NBD_DO_IT.
// Only NBD_SET_SOCK is tied to the thread that set the device up.
func resizeIoctl(device *os.File, size, blockSize uint64) error {
	return controlDevice(device, func(fd uintptr) error {
		return nbdIoctl(fd, nbdIoctlSetSizeBlocks, uintptr(size/blockSize))
	})
}

func blockDeviceSize(device *os.File) (size int64, err error) {
	err = controlDevice(device, func(fd uintptr) error {
		// The kernel writes 64 bits, the width of an int on every platform this runs on.
		n, err := unix.IoctlGetInt(int(fd), unix.BLKGETSIZE64)
		if err != nil {
			return fmt.Errorf("BLKGETSIZE64: %w", err)
		}
		size = int64(n)

		return nil
	})

	return size, err
}

// controlDevice runs f on the descriptor and keeps it from being closed, and
// its number from being reused, meanwhile.
func controlDevice(device *os.File, f func(fd uintptr) error) error {
	conn, err := device.SyscallConn()
	if err != nil {
		return err
	}
	var opErr error
	if err := conn.Control(func(fd uintptr) { opErr = f(fd) }); err != nil {
		return err
	}

	return opErr
}
