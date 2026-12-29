// Package fsgrow grows a mounted ext4 filesystem to fill the device it is on.
// The orchestrator uses it after it made a running sandbox's root disk larger.
package fsgrow

import "errors"

var (
	// ErrUnsupported means the kernel cannot grow this filesystem while it is
	// mounted: it is not ext4, has a feature the kernel does not resize, is
	// mounted read-only, or has errors on record. Nothing was changed.
	ErrUnsupported = errors.New("the filesystem cannot grow while it is mounted")
	// ErrDeviceTooSmall means the device did not reach the size asked for in
	// time. Nothing was changed.
	ErrDeviceTooSmall = errors.New("the device does not have the size yet")
)

// Result describes the filesystem after a grow, in bytes.
type Result struct {
	Device     uint64
	Filesystem uint64
	FreeBefore uint64
	Free       uint64
	// Reserved is the free space only root can use. The kernel grows it in
	// proportion to the filesystem.
	Reserved uint64
}
