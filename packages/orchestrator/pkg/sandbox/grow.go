//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/envd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/fc/models"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

var (
	// ErrDiskBeingCaptured refuses a grow while a snapshot of the disk is taken.
	// Nothing was changed; the call can be repeated soon.
	ErrDiskBeingCaptured = errors.New("the root disk is being captured; retry the grow later")

	// ErrGrowNeedsRestart refuses a live grow of a disk that cannot grow while
	// its sandbox runs. The disk was not changed.
	ErrGrowNeedsRestart = errors.New("the root disk can only grow with a restart")

	// ErrDiskGrowthDisabled refuses every grow while the sandbox-disk-growth flag
	// is off. Nothing was changed.
	ErrDiskGrowthDisabled = errors.New("growing root disks is switched off")

	errGrowUnresolved = errors.New("a grow of the root disk has not returned")
)

type growableRootfs interface {
	rootfs.Sizer
	Grow(ctx context.Context, size int64, applied func(size int64)) error
}

type growableDrive interface {
	RootfsIoEngine(ctx context.Context) (string, error)
	RefreshRootfsDrive(ctx context.Context) error
}

// DiskGrowthStage is the last step of a grow that is complete.
type DiskGrowthStage string

const (
	// DiskGrowthNone: the disk has the size it had.
	DiskGrowthNone DiskGrowthStage = "none"
	// DiskGrowthHost: the disk on the host is larger, and so is the next
	// snapshot. The guest does not see it. Next to an error the device may not
	// have the size, if it could not say which one it has.
	DiskGrowthHost DiskGrowthStage = "host"
	// DiskGrowthDrive: the guest was told the size of its drive.
	DiskGrowthDrive DiskGrowthStage = "drive"
	// DiskGrowthFilesystem: the guest's filesystem fills the disk.
	DiskGrowthFilesystem DiskGrowthStage = "filesystem"
)

// DiskGrowth is how far a grow came. It holds as well next to an error.
type DiskGrowth struct {
	// SizeBytes is the size the disk has on the host after the call.
	SizeBytes int64
	Stage     DiskGrowthStage
	// Host, Drive and Guest are how long each step took.
	Host, Drive, Guest time.Duration
	// Filesystem is what the guest reported about its filesystem, the free
	// space it gained and what the kernel reserves for root included. It is the
	// guest's word.
	Filesystem envd.FsGrowResult
}

const (
	// growHostTimeout bounds how long a caller waits for the host's half.
	growHostTimeout = 10 * time.Second
	// growProbeTimeout bounds asking the guest whether it can grow at all.
	growProbeTimeout = 10 * time.Second
	// growGuestTimeout bounds the guest's half, and nothing shorter does.
	growGuestTimeout = time.Minute
)

// diskGrowthEnabled is the switch of everything that grows a root disk. The
// template option only decides which disks can grow while mounted.
func diskGrowthEnabled(ctx context.Context, flags *featureflags.Client, runtime sandboxtypes.RuntimeMetadata, config *Config) bool {
	return flags != nil && flags.BoolFlag(ctx, featureflags.SandboxDiskGrowthFlag, sandboxLDContext(runtime, config))
}

// GrowDisk extends the root disk of the running sandbox to size bytes in
// total: the disk and its device on the host, then the drive Firecracker
// shows the guest, then the guest's filesystem through its envd.
//
// A size at or below the disk's stands for the size the disk has: the call then
// makes the filesystem fill the disk, and the result tells the actual size. A
// disk never shrinks.
//
// The disk is safe to pause at every step, because a snapshot records the size
// the disk has and a filesystem smaller than its disk is valid. After an error
// the same call, repeated, finishes the job, on this sandbox or on one started
// from its snapshot: each step skips or repeats what is done already. A start
// from such a snapshot tries to finish it as well.
//
// ErrDiskGrowthDisabled, ErrGrowNeedsRestart, ErrDiskBeingCaptured,
// ErrNoDiskSpace, rootfs.ErrInvalidSize and rootfs.ErrGrowNotSupported mean
// that the disk was not changed. The filesystem may have been, if it was
// smaller than the disk: asking the guest whether it can grow makes it fill
// what the guest has already. After any other error the result tells how far it
// came.
//
// Grows run one at a time. A stop refuses the host's half and cancels the
// guest's; a pause freezes the guest's with the guest.
func (s *Sandbox) GrowDisk(ctx context.Context, size int64) (g DiskGrowth, err error) {
	return s.growDiskInTurn(ctx, s.process, size)
}

func (s *Sandbox) growDiskInTurn(ctx context.Context, drive growableDrive, size int64) (DiskGrowth, error) {
	return telemetry.Observe1(ctx, tracer, "sandbox-grow-disk", func(ctx context.Context) (DiskGrowth, error) {
		telemetry.SetAttributes(ctx, attribute.Int64("rootfs.size", size))
		if !diskGrowthEnabled(ctx, s.featureFlags, s.Runtime, s.Config) {
			return s.noDiskGrowth(), ErrDiskGrowthDisabled
		}
		if err := s.growMu.LockWithContext(ctx); err != nil {
			return s.noDiskGrowth(), fmt.Errorf("wait for another grow: %w", err)
		}
		defer s.growMu.Unlock()

		g, err := s.growDisk(ctx, drive, size)
		telemetry.SetAttributes(ctx,
			attribute.String("rootfs.grow_stage", string(g.Stage)),
			attribute.Int64("rootfs.size_applied", g.SizeBytes),
		)

		return g, err
	})
}

func (s *Sandbox) growDisk(ctx context.Context, drive growableDrive, size int64) (DiskGrowth, error) {
	g := s.noDiskGrowth()
	disk, ok := s.rootfs.(growableRootfs)
	if !ok {
		return g, rootfs.ErrGrowNotSupported
	}
	if err := rootfs.CheckGrowth(0, size); err != nil {
		return g, err
	}

	// Asked before the disk changes, because a refusal afterwards would leave a
	// larger disk behind that only a restart can use. The call grows the
	// filesystem to the size the guest has for the device now: nothing to do,
	// except after a grow that was cut short.
	if !s.envdSupportsFsGrow(ctx) {
		return g, fmt.Errorf("%w: envd %s cannot grow the filesystem", ErrGrowNeedsRestart, s.envdGateVersion())
	}
	if _, err := s.growGuest(ctx, growProbeTimeout, 0); errors.Is(err, errGuestCannotGrow) {
		return g, fmt.Errorf("%w: %w", ErrGrowNeedsRestart, err)
	} else if err != nil {
		return g, fmt.Errorf("ask the guest whether its filesystem can grow: %w", err)
	}

	g, err := s.growHost(ctx, disk, drive, size)
	if err != nil {
		return g, err
	}

	start := time.Now()
	g.Filesystem, err = s.growGuest(ctx, growGuestTimeout, g.SizeBytes)
	g.Guest = time.Since(start)
	if err != nil {
		return g, fmt.Errorf("grow guest filesystem: %w", err)
	}
	g.Stage = DiskGrowthFilesystem

	return g, nil
}

func (s *Sandbox) noDiskGrowth() DiskGrowth {
	return DiskGrowth{SizeBytes: s.diskSize.Load(), Stage: DiskGrowthNone}
}

// growGuest is the guest's half of GrowDisk. It holds no lock, so a guest that
// takes its time keeps neither a pause nor a kill waiting.
func (s *Sandbox) growGuest(ctx context.Context, timeout time.Duration, minBytes int64) (result envd.FsGrowResult, err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	err = s.updateAdmission.guestOps.run(ctx, func(ctx context.Context) error {
		var err error
		result, err = s.callEnvdFsGrow(ctx, minBytes)

		return err
	})

	return result, err
}

// growHost is the host's half of GrowDisk. It runs as the sandbox's update, for
// growHostTimeout at most, and ends early when a teardown begins, so that a kill
// does not wait for a Firecracker that does not answer.
func (s *Sandbox) growHost(ctx context.Context, disk growableRootfs, drive growableDrive, size int64) (DiskGrowth, error) {
	ctx, cancel := context.WithTimeout(ctx, growHostTimeout)
	defer cancel()
	stop := s.cancelOnClose(cancel)
	defer stop()

	g := s.noDiskGrowth()
	err := s.runUpdate(ctx, func() error { return s.growDrive(ctx, disk, drive, size, &g) })
	g.SizeBytes = s.diskSize.Load()

	return g, err
}

func (s *Sandbox) cancelOnClose(cancel context.CancelFunc) (stop func()) {
	done := make(chan struct{})
	go func() {
		select {
		case <-s.updateAdmission.closedSignal():
			cancel()
		case <-done:
		}
	}()

	return func() { close(done) }
}

func (s *Sandbox) growDrive(ctx context.Context, disk growableRootfs, drive growableDrive, size int64, g *DiskGrowth) error {
	// An in-place checkpoint does not close the update admission, so the lock
	// is what keeps the size still while a pause reads it. Refused, not waited
	// for: a pause that fails can close the sandbox, and Close waits for the
	// update this runs in.
	if !s.diskSizeMu.TryLock() {
		return ErrDiskBeingCaptured
	}
	held := true
	defer func() {
		if held {
			s.diskSizeMu.Unlock()
		}
	}()

	// Refreshing the drive makes Firecracker replace the Async engine's ring
	// without waiting for the requests in it, which the guest then never gets back.
	engine, err := drive.RootfsIoEngine(ctx)
	if err != nil {
		return err
	}
	if engine != models.DriveIoEngineSync {
		return fmt.Errorf("%w: its io engine is %s", ErrGrowNeedsRestart, engine)
	}

	size = max(size, s.diskSize.Load()) // still while diskSizeMu is held
	start := time.Now()
	returned, err := s.growDevice(ctx, disk, size)
	g.Host = time.Since(start)
	if !returned {
		held = false // growDevice's, until its system call ends

		return err
	}
	s.settleDiskConfig()
	if s.diskSize.Load() >= size {
		g.Stage = DiskGrowthHost
	}
	if err != nil {
		return fmt.Errorf("grow rootfs: %w", err)
	}

	start = time.Now()
	if err := drive.RefreshRootfsDrive(ctx); err != nil {
		return err
	}
	g.Drive = time.Since(start)
	g.Stage = DiskGrowthDrive

	return nil
}

// growDeviceGrace is how long growDevice waits, after its context ended, for
// the grow to notice.
const growDeviceGrace = time.Second

// growDevice grows the disk and its device, if the node has the space, and
// records the size they have then.
//
// All of it makes system calls that nothing can interrupt. If one does not
// return, returned is false and the grow keeps diskSizeMu and the device until
// it does: a pause gives up with its own context, a guest that resets is not
// booted again on the disk, and a teardown leaves the device out of the pool
// (rootfs.AttachedDisk.Close), so that no other sandbox gets it. DiskSizeMB
// reports no settled size meanwhile, and the final one after.
func (s *Sandbox) growDevice(ctx context.Context, disk growableRootfs, size int64) (returned bool, err error) {
	s.diskSizeChanging.Store(true)
	returned, err = callWithin(ctx, growDeviceGrace, func() error {
		// The grow clears it with the size, before a Close can return.
		defer s.diskSizeChanging.Store(false)
		settle := func(bool) {}
		// A grow that is only finished takes no space the disk does not have.
		if size > s.diskSize.Load() {
			var err error
			if settle, err = s.admitDiskSize(size); err != nil {
				return err
			}
		}
		// A disk is retired only after the callers of its grows gave up. Its
		// release has then cleared the promise, and nothing clears one made later.
		if err := ctx.Err(); err != nil {
			settle(false)

			return err
		}
		err := disk.Grow(ctx, size, func(now int64) {
			s.diskSize.Store(now)
			s.diskSizeChanging.Store(false)
		})
		settle(s.diskSize.Load() >= size)

		return err
	}, func(err error) {
		s.settleLateGrow(context.WithoutCancel(ctx), err)
	})
	if !returned {
		return false, fmt.Errorf("%w, and keeps the disk until it does: %w", errGrowUnresolved, err)
	}

	return true, err
}

// settleLateGrow does for a grow that outlived its caller what the caller could
// not: the configuration and the record of an ended sandbox get the final size.
func (s *Sandbox) settleLateGrow(ctx context.Context, err error) {
	s.log().Warn(ctx, "a grow of the root disk returned after its time", zap.Int64("disk_size_bytes", s.diskSize.Load()), zap.Error(err))
	if lockErr := s.settleDiskConfigInTurn(ctx); lockErr != nil {
		s.log().Error(ctx, "the size of the root disk is not in its configuration", zap.Error(lockErr))
	}
	if s.sandboxes != nil {
		s.sandboxes.settleEndedDisk(s)
	}
	s.diskSizeMu.Unlock()
}

func (s *Sandbox) admitDiskSize(size int64) (settle func(keep bool), err error) {
	if s.diskBudget == nil {
		return nil, fmt.Errorf("%w: this sandbox has no disk budget", rootfs.ErrGrowNotSupported)
	}

	return s.diskBudget.admit(s.config.StorageConfig.SandboxCacheDir, s.diskID, size)
}

// settleDiskConfigInTurn is settleDiskConfig for a caller outside an update. It
// also works on a sandbox that admits no update any more.
func (s *Sandbox) settleDiskConfigInTurn(ctx context.Context) error {
	if err := s.updateMu.LockWithContext(ctx); err != nil {
		return err
	}
	defer s.updateMu.Unlock()
	s.settleDiskConfig()

	return nil
}

// settleDiskConfig puts the size the disk has into the configuration that a
// checkpoint's resume, a migration or a reboot of this sandbox starts from. It
// runs under the update lock. A size that is not known replaces none.
func (s *Sandbox) settleDiskConfig() {
	sizeMB := s.diskSize.Load() >> 20
	if sizeMB == 0 || s.Config.TotalDiskSizeMB == sizeMB {
		return
	}
	s.Config.setTotalDiskSizeMB(sizeMB)
	s.editStoredConfig(func(stored *orchestrator.SandboxConfig) { stored.TotalDiskSizeMb = sizeMB })
}

// WaitForDiskGrow waits for a grow that outlived its caller. Such a grow is no
// update any more, so Map.BeginMigration does not wait for it. After that call no
// grow begins, and once this one returns the configuration has the size that a
// checkpoint will have.
func (s *Sandbox) WaitForDiskGrow(ctx context.Context) error {
	if err := s.diskSizeMu.LockWithContext(ctx); err != nil {
		return fmt.Errorf("%w: %w", errGrowUnresolved, err)
	}
	s.diskSizeMu.Unlock()

	return nil
}

// lockSettledDisk takes diskSizeMu from a grow that is all but over, and refuses
// the disk of one that is not.
func (s *Sandbox) lockSettledDisk(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, growDeviceGrace)
	defer cancel()
	if err := s.diskSizeMu.LockWithContext(ctx); err != nil {
		return fmt.Errorf("%w: %w", errGrowUnresolved, err)
	}

	return nil
}
