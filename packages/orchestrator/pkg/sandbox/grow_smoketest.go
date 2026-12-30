//go:build linux && diskgrow

package sandbox

import "context"

// GrowDiskForTest is GrowDisk with atDrive in front of the step that tells
// Firecracker, for tests in other packages that cut a grow off between its
// halves. An error of atDrive ends the grow there.
func (s *Sandbox) GrowDiskForTest(ctx context.Context, size int64, atDrive func() error) (DiskGrowth, error) {
	return s.growDiskInTurn(ctx, interruptedDrive{s.process, atDrive}, size)
}

type interruptedDrive struct {
	growableDrive

	atDrive func() error
}

func (d interruptedDrive) RefreshRootfsDrive(ctx context.Context) error {
	if err := d.atDrive(); err != nil {
		return err
	}

	return d.growableDrive.RefreshRootfsDrive(ctx)
}
