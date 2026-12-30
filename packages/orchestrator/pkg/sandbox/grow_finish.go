//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	// finishGrowTimeout bounds what a start waits for the filesystem.
	finishGrowTimeout = 10 * time.Second
	// finishProbeTimeout bounds what an ordinary start, which has nothing to
	// finish, waits to learn that.
	finishProbeTimeout = time.Second
	// finishGrowMargin is what it leaves of the start's own time.
	finishGrowMargin = 5 * time.Second
)

// finishProbes bounds the reads that starts have left behind on this node.
var finishProbes = semaphore.NewWeighted(16)

var errTooManyProbes = errors.New("too many disks do not answer")

// finishDiskGrow makes the filesystem fill the disk of a sandbox that started
// from a snapshot taken in the middle of a grow, or whose guest reset in one. It
// runs once envd has answered.
//
// It is an attempt. The sandbox works with the smaller filesystem too, so a
// failure, or no time or no free probe to look, is logged and does not fail the
// start. The guest then has less room than its disk. Nothing tries again before
// GrowDisk is called at the same size or a next start, except after an upgrade
// of an envd that was too old (FinishDiskGrowAfterUpgrade): that a sandbox runs,
// or how large its disk is, does not say that its filesystem fills it.
func (s *Sandbox) finishDiskGrow(ctx context.Context) {
	s.finishDiskGrowOn(ctx, s.process)
}

// FinishDiskGrowAfterUpgrade is finishDiskGrow once more, for a start that
// replaced its envd, which was from, after envd had answered. An envd too old to
// grow the filesystem is the one reason for a failure that the upgrade removes.
// A boot from a filesystem snapshot runs the envd of its disk, which can be older
// than the one that grew the disk before.
func (s *Sandbox) FinishDiskGrowAfterUpgrade(ctx context.Context, from string) {
	s.finishDiskGrowAfterUpgradeOn(ctx, s.process, from)
}

func (s *Sandbox) finishDiskGrowAfterUpgradeOn(ctx context.Context, drive growableDrive, from string) {
	if ok, err := utils.IsGTEVersion(from, utils.MinEnvdVersionForFsGrow); (err == nil && ok) || s.diskFilled.Load() {
		return
	}
	s.finishDiskGrowOn(ctx, drive)
}

func (s *Sandbox) finishDiskGrowOn(ctx context.Context, drive growableDrive) {
	if !diskGrowthEnabled(ctx, s.featureFlags, s.Runtime, s.Config) {
		return
	}
	timeout := finishGrowTimeout
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(deadline)-finishGrowMargin)
	}
	if timeout <= 0 {
		s.log().Warn(ctx, "whether the filesystem fills the root disk is not known: no time left to look")

		return
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// The snapshot's superblock can be older than the filesystem, whose journal
	// may hold a resize, and never newer. Then the grow finds nothing to do.
	filesystem, ok, err := s.templateFilesystemSize(ctx)
	if err != nil {
		s.log().Warn(ctx, "whether the filesystem fills the root disk is not known", zap.Error(err))

		return
	}
	size := s.diskSize.Load()
	if !ok || filesystem >= size {
		s.diskFilled.Store(true)

		return
	}

	g, err := s.growDiskInTurn(ctx, drive, size)
	fields := []zap.Field{
		zap.Int64("disk_size_bytes", size),
		zap.Int64("filesystem_size_before_bytes", filesystem),
		zap.String("grow_stage", string(g.Stage)),
	}
	if err != nil {
		s.log().Warn(ctx, "the filesystem of the root disk is still smaller than the disk", append(fields, zap.Error(err))...)

		return
	}
	s.diskFilled.Store(true)
	s.log().Info(ctx, "finished a grow of the root disk at the start", fields...)
}

// templateFilesystemSize reads the superblock in the snapshot the sandbox started
// from. The read may be a copy from a mapped file, which waits for its storage
// and ignores ctx, so the start leaves it behind when its time is over. Nothing
// is taken from under it: a cache unmaps its file only after its readers.
func (s *Sandbox) templateFilesystemSize(ctx context.Context) (int64, bool, error) {
	if !finishProbes.TryAcquire(1) {
		return 0, false, errTooManyProbes
	}
	ctx, cancel := context.WithTimeout(ctx, finishProbeTimeout)
	defer cancel()
	var size int64
	var ok bool
	returned, err := callWithin(ctx, 0, func() error {
		defer finishProbes.Release(1)
		device, err := s.Template.Rootfs(ctx)
		if err != nil {
			return err
		}
		size, ok, err = rootfs.Ext4Size(ctx, device)

		return err
	}, func(error) {})
	if !returned {
		return 0, false, fmt.Errorf("the disk did not answer: %w", err)
	}

	return size, ok, err
}
