//go:build linux

package fsgrow

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
)

// ext4IocResizeFS is EXT4_IOC_RESIZE_FS, _IOW('f', 16, __u64), which
// x/sys/unix does not export. Its argument points to the new size in
// filesystem blocks.
const ext4IocResizeFS = 0x40086610

const (
	// deviceWait bounds the wait for the guest kernel to take the size the
	// host gave the device.
	deviceWait   = 5 * time.Second
	shortestPoll = time.Millisecond
	longestPoll  = 250 * time.Millisecond
)

func New() Grower {
	return Grower{resize: resizeIoctl, deviceSize: deviceSize, deviceWait: deviceWait}
}

// Grower grows a mounted filesystem through the kernel's ext4 resize ioctl.
type Grower struct {
	resize     func(fd int, blocks uint64) error
	deviceSize func(fd int) (uint64, error)
	deviceWait time.Duration
}

// Grow extends the filesystem to the size its device has once that is at least
// minBytes. A filesystem that fills its device is left as it is. The kernel's call
// cannot be interrupted; ctx ends the waits around it.
func (g Grower) Grow(ctx context.Context, mountpoint string, minBytes uint64) (Result, error) {
	var r Result
	f, err := os.Open(mountpoint)
	if err != nil {
		return r, fmt.Errorf("open %s: %w", mountpoint, err)
	}
	defer f.Close()
	fd := int(f.Fd())

	var st unix.Statfs_t
	if err := unix.Fstatfs(fd, &st); err != nil {
		return r, fmt.Errorf("statfs %s: %w", mountpoint, err)
	}
	if st.Type != unix.EXT4_SUPER_MAGIC {
		return r, fmt.Errorf("%w: %s is not ext4 (magic 0x%x)", ErrUnsupported, mountpoint, st.Type)
	}
	blockSize := uint64(st.Bsize)
	r.FreeBefore = st.Bavail * blockSize

	if r.Device, err = g.waitForDevice(ctx, fd, minBytes); err != nil {
		return r, err
	}
	if err := g.resizeWhenIdle(ctx, fd, r.Device/blockSize); err != nil {
		return r, fmt.Errorf("resize %s to %d blocks: %w", mountpoint, r.Device/blockSize, err)
	}

	if err := unix.Fstatfs(fd, &st); err != nil {
		return r, fmt.Errorf("statfs %s: %w", mountpoint, err)
	}
	r.Filesystem = st.Blocks * blockSize
	r.Free = st.Bavail * blockSize
	r.Reserved = (st.Bfree - min(st.Bavail, st.Bfree)) * blockSize

	return r, nil
}

func (g Grower) waitForDevice(ctx context.Context, fd int, minBytes uint64) (uint64, error) {
	deadline := time.Now().Add(g.deviceWait)
	for wait := shortestPoll; ; wait = min(2*wait, longestPoll) {
		size, err := g.deviceSize(fd)
		if err != nil {
			return 0, err
		}
		if size >= minBytes {
			return size, nil
		}
		if time.Now().After(deadline) {
			return 0, fmt.Errorf("%w: it has %d of %d bytes", ErrDeviceTooSmall, size, minBytes)
		}
		if err := sleep(ctx, wait); err != nil {
			return 0, err
		}
	}
}

// resizeWhenIdle waits out a resize that is running already: a pause can cut
// into one, which then goes on after the resume, next to the retry.
func (g Grower) resizeWhenIdle(ctx context.Context, fd int, blocks uint64) error {
	for wait := shortestPoll; ; wait = min(2*wait, longestPoll) {
		err := g.resize(fd, blocks)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, unix.EBUSY):
			if sleepErr := sleep(ctx, wait); sleepErr != nil {
				return errors.Join(err, sleepErr)
			}
		// In turn: an ext4 feature the kernel does not resize, no such call, a
		// read-only mount, and errors on record, which e2fsck has to clear.
		case errors.Is(err, unix.EOPNOTSUPP), errors.Is(err, unix.ENOTTY), errors.Is(err, unix.EROFS), errors.Is(err, unix.EPERM):
			return fmt.Errorf("%w: %w", ErrUnsupported, err)
		default:
			return err
		}
	}
}

func resizeIoctl(fd int, blocks uint64) error {
	for {
		_, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), ext4IocResizeFS, uintptr(unsafe.Pointer(&blocks)))
		switch errno {
		case 0:
			return nil
		case unix.EINTR:
		default:
			return errno
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// deviceSize reads the size from sysfs, so it needs no device node.
func deviceSize(fd int) (uint64, error) {
	var st unix.Stat_t
	if err := unix.Fstat(fd, &st); err != nil {
		return 0, fmt.Errorf("stat: %w", err)
	}
	path := fmt.Sprintf("/sys/dev/block/%d:%d/size", unix.Major(st.Dev), unix.Minor(st.Dev))
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("size of the backing device: %w", err)
	}
	sectors, err := strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", path, err)
	}

	return sectors * 512, nil
}
