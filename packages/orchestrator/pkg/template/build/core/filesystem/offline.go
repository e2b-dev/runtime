//go:build linux

package filesystem

import (
	"context"
	"fmt"
)

// FillDisk extends a checked filesystem to the size of its disk and keeps the
// number of blocks reserved for root, which resize2fs would grow in proportion.
func (o Offline) FillDisk(ctx context.Context) error {
	header, err := o.header(ctx)
	if err != nil {
		return err
	}
	if _, err := o.output(ctx, "resize2fs", o.Path); err != nil {
		return err
	}
	// With sparse_super2, resize2fs 1.47.0 can mark a block of a file as free
	// next to the backup it moves. Repaired before anything can be written there.
	if err := o.Check(ctx, true); err != nil {
		return fmt.Errorf("check after resize2fs: %w", err)
	}
	_, err = o.output(ctx, "tune2fs", "-r", header["Reserved block count"], o.Path)

	return err
}
