//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/filesystem"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	// maxOfflineGrows is how many disks a node grows before a boot at once. Each
	// runs tools that may read a whole filesystem.
	maxOfflineGrows = 2
	// growOfflineTimeout bounds one such job as a whole, from the check of the
	// node's space on, with the waits for the device and for its turn. A start
	// that has less time sets the bound.
	growOfflineTimeout = 5 * time.Minute
)

var (
	// ErrGrowNeedsFilesystemSnapshot refuses to grow the disk before a start that
	// is not a boot from a filesystem-only snapshot. Nothing was changed.
	ErrGrowNeedsFilesystemSnapshot = errors.New("a disk grows before a start only from a filesystem-only snapshot")

	errGrowNeedsNewOverlay = errors.New("a disk grows before a boot only on a new overlay over its snapshot")
)

// RebootSandboxGrown is RebootSandbox for a filesystem-only snapshot whose root
// disk, and the ext4 filesystem on it, first grow to rootDiskBytes in total. It
// is how a filesystem that its kernel does not grow while mounted gets larger.
// Sandbox.DiskSizeMB tells the size applied. Unlike GrowDisk it refuses a size
// below the disk's: a start that needs none is RebootSandbox. At the size the disk has already,
// the filesystem still grows to fill it, which finishes a grow that was cut off.
//
// The grow runs on this start's own overlay. If it fails, or ctx ends, the start
// fails, the overlay is thrown away and the snapshot is as it was, so the caller
// can start it again without the grow. The size is an input of this start only:
// nothing stores it, and no later start repeats it.
//
// Three waits are bounded, whatever a system call or a tool does:
//   - the grow with its tools, by ctx or growOfflineTimeout if that is sooner,
//     and one second more;
//   - in the cleanup of a start that failed, a device that is still being
//     opened, by two seconds;
//   - in the same cleanup, a device that a grow or a tool still holds, by two
//     seconds.
//
// What did not end keeps its device and its space until it does, and a tool that
// may still run keeps its turn for the life of this process. The rest of that
// cleanup has no common bound: closing an open device that nobody holds flushes
// it first, for as long as its storage takes. So the call as a whole can return
// later than ctx and these waits.
//
// ErrDiskGrowthDisabled, ErrGrowNeedsFilesystemSnapshot, ErrNoDiskSpace,
// rootfs.ErrShrink and rootfs.ErrInvalidSize say why the disk cannot grow like
// this at all. rootfs.ErrToolNotStarted says that this node cannot do it: its
// image has to provide e2fsck, resize2fs, tune2fs and dumpe2fs in /usr/sbin, and
// a shell in /bin/sh, as the jail sees them. It does not say that nothing was
// done: the tools before the missing one, and the grow, changed the overlay.
// ErrNoGrowTurn says that this node grows no disk before a start any more.
// IMPORTANT: You must Close() the sandbox after you are done with it.
func (f *Factory) RebootSandboxGrown(
	ctx context.Context,
	t template.Template,
	config *Config,
	runtime sandboxtypes.RuntimeMetadata,
	endAt time.Time,
	apiConfigToStore *orchestrator.SandboxConfig,
	deferMarkRunning bool,
	recordRecovery func(rootfs.RecoverOutcome),
	rootDiskBytes int64,
	procOpts ...func(*fc.ProcessOptions),
) (*Sandbox, error) {
	if !diskGrowthEnabled(ctx, f.featureFlags, runtime, config) {
		return nil, ErrDiskGrowthDisabled
	}
	disk, err := t.Rootfs(ctx)
	if err != nil {
		return nil, fmt.Errorf("get template rootfs: %w", err)
	}
	size, err := disk.Size(ctx)
	if err != nil {
		return nil, fmt.Errorf("get template rootfs size: %w", err)
	}
	if err := rootfs.CheckGrowth(size, rootDiskBytes); err != nil {
		return nil, err
	}
	meta, err := t.Metadata()
	if err != nil {
		return nil, fmt.Errorf("get template metadata: %w", err)
	}
	if !meta.IsFilesystemOnly() {
		return nil, ErrGrowNeedsFilesystemSnapshot
	}

	config = config.Clone()
	config.TotalDiskSizeMB = rootDiskBytes >> 20
	if apiConfigToStore != nil {
		apiConfigToStore = proto.CloneOf(apiConfigToStore)
		apiConfigToStore.TotalDiskSizeMb = config.TotalDiskSizeMB
	}

	return f.rebootSandbox(ctx, t, config, runtime, endAt, apiConfigToStore, deferMarkRunning, false, recordRecovery, "", 0, rootDiskBytes, procOpts...)
}

// growOffline grows the root disk of a sandbox that has not booted, and its
// filesystem, to size: the template build's way.
func (f *Factory) growOffline(ctx context.Context, provider rootfs.Provider, diskID string, size int64) error {
	disk, ok := provider.(offlineDisk)
	if !ok {
		return rootfs.ErrGrowNotSupported
	}

	return f.growOfflineWith(ctx, disk, diskID, size, rootfs.RunJailedTool)
}

func (f *Factory) growOfflineWith(ctx context.Context, disk offlineDisk, diskID string, size int64, run jailedTool) error {
	return telemetry.Observe0(ctx, tracer, "grow-disk-offline", func(ctx context.Context) error {
		telemetry.SetAttributes(ctx, attribute.Int64("rootfs.size", size))
		ctx, cancel := context.WithTimeout(ctx, growOfflineTimeout)
		defer cancel()
		returned, err := callWithin(ctx, growDeviceGrace, func() error {
			current, err := disk.Size(ctx)
			if err != nil {
				return err
			}
			if err := rootfs.CheckGrowth(current, size); err != nil {
				return err
			}
			if err := f.offlineGrows.check(); err != nil {
				return err
			}
			// Also at the size the disk has already: the overlay is new, and its size
			// is the most that the tools can write. So a node with less room than
			// that refuses such a start too.
			settle, err := f.diskBudget.admit(f.config.StorageConfig.SandboxCacheDir, diskID, size)
			if err != nil {
				return err
			}
			// From here the promise ends with the disk (retireDisk). A start that
			// gave up before may have closed it already.
			if err := ctx.Err(); err != nil {
				settle(false)

				return err
			}
			settle(true)
			if err := f.offlineGrows.take(ctx); err != nil {
				return err
			}
			ended := true
			defer func() {
				// The turn bounds the tools and not the calls here, so a tool that
				// may still run keeps it as long as it keeps the device: for the
				// life of this process.
				if ended {
					f.offlineGrows.release()
				} else {
					f.offlineGrows.retain()
				}
			}()

			return growOfflineDisk(ctx, disk, size, func(ctx context.Context, devicePath string, in io.Reader, out io.Writer, name string, args ...string) (bool, error) {
				toolEnded, err := run(ctx, devicePath, in, out, name, args...)
				ended = ended && toolEnded

				return toolEnded, err
			})
		}, func(err error) {
			logger.L().Warn(context.WithoutCancel(ctx), "a grow before a boot returned after its start had failed", zap.Error(err))
		})
		if !returned {
			return fmt.Errorf("%w: %w", errGrowUnresolved, err)
		}

		return err
	})
}

type offlineDisk interface {
	growableRootfs
	PathWithContext(ctx context.Context) (string, error)
	HoldDevice(ctx context.Context, use func(path string) (release bool, err error)) error
}

type jailedTool func(ctx context.Context, devicePath string, in io.Reader, out io.Writer, name string, args ...string) (ended bool, err error)

func growOfflineDisk(ctx context.Context, disk offlineDisk, size int64, run jailedTool) error {
	path, err := disk.PathWithContext(ctx)
	if err != nil {
		return err
	}
	// The tenant wrote every byte these tools parse.
	fs := filesystem.Offline{Path: path, Run: func(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) error {
		return disk.HoldDevice(ctx, func(path string) (bool, error) { return run(ctx, path, in, out, name, args...) })
	}}
	// The disk may hold a journal to replay; resize2fs wants a checked filesystem.
	if err := fs.Check(ctx, true); err != nil {
		return fmt.Errorf("check before the grow: %w", err)
	}
	if err := disk.Grow(ctx, size, nil); err != nil {
		return err
	}
	if err := fs.FillDisk(ctx); err != nil {
		return err
	}
	if err := fs.Check(ctx, false); err != nil {
		return fmt.Errorf("check after the grow: %w", err)
	}

	return nil
}
