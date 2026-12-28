//go:build linux

package rootfs

import (
	"context"
	"errors"
)

var errNoSize = errors.New("the rootfs disk does not report its size")

// Sizer is implemented by a provider whose disk can have outgrown its template.
type Sizer interface {
	Size(ctx context.Context) (int64, error)
}

// Size is the size the disk has now: what a snapshot of it must record.
func (p *AttachedDisk) Size(ctx context.Context) (int64, error) {
	disk, ok := p.disk.(Sizer)
	if !ok {
		return 0, errNoSize
	}

	return disk.Size(ctx)
}
