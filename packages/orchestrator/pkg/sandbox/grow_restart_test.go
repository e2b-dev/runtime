//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/cgroup"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd/testutils"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

func TestGrowBeforeABootNeedsAFilesystemSnapshot(t *testing.T) {
	t.Parallel()
	on := growFlags(t, true)
	for name, tt := range map[string]struct {
		flags *featureflags.Client
		size  int64
		want  error
	}{
		"a smaller disk":            {on, growMiB, rootfs.ErrShrink},
		"a size no disk has":        {on, 4*growMiB + 1, rootfs.ErrInvalidSize},
		"a guest in memory":         {on, 8 * growMiB, ErrGrowNeedsFilesystemSnapshot},
		"growth is switched off":    {growFlags(t, false), 8 * growMiB, ErrDiskGrowthDisabled},
		"a node without any switch": {nil, 8 * growMiB, ErrDiskGrowthDisabled},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := &Factory{featureFlags: tt.flags}
			_, err := f.RebootSandboxGrown(t.Context(), growTemplate{size: 4 * growMiB}, &Config{}, sandboxtypes.RuntimeMetadata{}, time.Now(), nil, false, nil, tt.size)
			require.ErrorIs(t, err, tt.want)
		})
	}
}

// The overlay a reboot in place hands over, and one that exists already, hold
// writes no snapshot has.
func TestGrowBeforeABootNeedsANewOverlay(t *testing.T) {
	t.Parallel()
	f := &Factory{}
	for name, tc := range map[string]struct {
		cachePath string
		option    CreateOption
	}{
		"handed over": {option: func(o *createOptions) { o.handedOver = &handedOver{} }},
		"existing":    {cachePath: "/existing.cow", option: func(*createOptions) {}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := f.CreateSandbox(t.Context(), &Config{Vcpu: 1, RamMB: 128}, sandboxtypes.RuntimeMetadata{}, growTemplate{}, time.Minute, tc.cachePath, fc.ProcessOptions{}, nil, tc.option, withRootDiskBytes(8*growMiB))
			require.ErrorIs(t, err, errGrowNeedsNewOverlay)
		})
	}
}

// One size too many, or a node without space, is refused before any tool runs.
func TestGrowOfflineChecksFirst(t *testing.T) {
	t.Parallel()
	disk := &fakeOfflineDisk{fakeGrowRootfs: newFakeGrowRootfs(4 * growMiB)}
	f := &Factory{diskBudget: budgetWith(0), offlineGrows: newGrowTurns(1)}
	require.ErrorIs(t, f.growOffline(t.Context(), disk, "a", growMiB), rootfs.ErrShrink)
	require.ErrorIs(t, f.growOffline(t.Context(), disk, "a", -1), rootfs.ErrInvalidSize)
	require.ErrorIs(t, f.growOffline(t.Context(), disk, "a", 8*growMiB), ErrNoDiskSpace)
	require.ErrorIs(t, f.growOffline(t.Context(), nil, "a", 8*growMiB), rootfs.ErrGrowNotSupported)

	f.diskBudget = budgetWith(1 << 50)
	require.NoError(t, f.offlineGrows.take(t.Context()))
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, f.growOffline(ctx, disk, "a", 8*growMiB), context.DeadlineExceeded)
	require.Zero(t, disk.grows.Load())
}

// A grow that was cut off leaves a filesystem smaller than its disk. The same
// size again runs every step.
func TestGrowOfflineAtTheSameSizeFillsTheDisk(t *testing.T) {
	t.Parallel()
	disk := &fakeOfflineDisk{fakeGrowRootfs: newFakeGrowRootfs(8 * growMiB)}
	var tools []string
	err := growOfflineDisk(t.Context(), disk, 8*growMiB, func(_ context.Context, _ string, _ io.Reader, out io.Writer, name string, _ ...string) (bool, error) {
		tools = append(tools, name)
		_, _ = io.WriteString(out, "Reserved block count:     7\n")

		return true, nil
	})
	require.NoError(t, err)
	require.Contains(t, tools, "resize2fs")
	require.Equal(t, 8*growMiB, disk.size.Load())
}

// A start that only fills the disk it has counts for the whole disk, until that
// disk is closed.
func TestGrowOfflineAtTheSameSizeIsChargedTheDisk(t *testing.T) {
	t.Parallel()
	const size = 8 * growMiB
	for name, tc := range map[string]struct {
		room int64
		want error
	}{
		"room for the disk": {room: size},
		"one MiB too few":   {room: size - growMiB, want: ErrNoDiskSpace},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := &Factory{diskBudget: budgetWith(diskBudgetReserve + tc.room), offlineGrows: newGrowTurns(1)}
			disk := &fakeOfflineDisk{fakeGrowRootfs: newFakeGrowRootfs(size)}
			release := newHandover(func(context.Context) error { return nil })
			f.retireDisk("a", disk, release, newHandover(func(context.Context) error { return nil }))
			ran := false
			err := f.growOfflineWith(t.Context(), disk, "a", size, func(_ context.Context, _ string, _ io.Reader, out io.Writer, _ string, _ ...string) (bool, error) {
				ran = true
				_, _ = io.WriteString(out, "Reserved block count:     7\n")

				return true, nil
			})
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.want == nil, ran)
			if tc.want != nil {
				require.Empty(t, f.diskBudget.promises)

				return
			}
			_, err = f.diskBudget.admit("", "b", growMiB)
			require.ErrorIs(t, err, ErrNoDiskSpace, "the first disk has all of the room")
			require.NoError(t, release.run(t.Context()))
			_, err = f.diskBudget.admit("", "b", size)
			require.NoError(t, err, "its room is back")
		})
	}
}

// On a node without e2fsck the start is refused at the first check, by name,
// before the disk grows.
func TestGrowOfflineWithoutTheFirstToolDoesNotGrow(t *testing.T) {
	t.Parallel()
	disk := &fakeOfflineDisk{fakeGrowRootfs: newFakeGrowRootfs(4 * growMiB)}
	f := &Factory{diskBudget: budgetWith(1 << 50), offlineGrows: newGrowTurns(1)}
	runs := 0
	err := f.growOfflineWith(t.Context(), disk, "a", 8*growMiB, func(context.Context, string, io.Reader, io.Writer, string, ...string) (bool, error) {
		runs++

		return true, rootfs.ErrToolNotStarted
	})
	require.ErrorIs(t, err, rootfs.ErrToolNotStarted)
	require.Equal(t, 1, runs)
	require.Zero(t, disk.grows.Load())
	require.Equal(t, 4*growMiB, disk.size.Load())
	require.False(t, disk.kept, "the device goes back")
	require.Len(t, f.offlineGrows.free, 1)
}

// The turns bound the tools, so one that may still run keeps its turn. When all
// are gone a start is refused at once, and may go to another node.
func TestAToolThatMayStillRunKeepsItsTurn(t *testing.T) {
	t.Parallel()
	f := &Factory{diskBudget: budgetWith(1 << 50), offlineGrows: newGrowTurns(maxOfflineGrows)}
	stuck := errors.New("the stop did not work")
	grow := func(run jailedTool) (*fakeOfflineDisk, error) {
		disk := &fakeOfflineDisk{fakeGrowRootfs: newFakeGrowRootfs(4 * growMiB)}

		return disk, f.growOfflineWith(t.Context(), disk, uuid.NewString(), 8*growMiB, run)
	}
	for i := range maxOfflineGrows {
		require.Len(t, f.offlineGrows.free, maxOfflineGrows-i)
		disk, err := grow(func(context.Context, string, io.Reader, io.Writer, string, ...string) (bool, error) {
			return false, stuck
		})
		require.ErrorIs(t, err, stuck)
		require.True(t, disk.kept)
	}
	require.Empty(t, f.offlineGrows.free)
	require.GreaterOrEqual(t, observedRetainedTurns(t), int64(maxOfflineGrows), "other tests retain turns too")

	disk, err := grow(func(context.Context, string, io.Reader, io.Writer, string, ...string) (bool, error) {
		require.Fail(t, "one tool more than the node may run")

		return true, nil
	})
	require.ErrorIs(t, err, ErrNoGrowTurn)
	require.NotErrorIs(t, err, ErrNoDiskSpace)
	require.Zero(t, disk.grows.Load())
	require.Len(t, f.diskBudget.promises, maxOfflineGrows)
}

func observedRetainedTurns(t *testing.T) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, testMetricReader.Collect(t.Context(), &rm))
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "orchestrator.disk_grow.turns.retained" {
				gauge, ok := m.Data.(metricdata.Gauge[int64])
				require.True(t, ok)
				require.Len(t, gauge.DataPoints, 1)

				return gauge.DataPoints[0].Value
			}
		}
	}
	require.Fail(t, "the gauge is not observed")

	return 0
}

// A start that waits for its turn while the last ones are lost does not wait
// for a turn that cannot come. While one is left it goes on waiting.
func TestAWaitingGrowIsRefusedWhenTheLastTurnIsLost(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := &Factory{diskBudget: budgetWith(1 << 50), offlineGrows: newGrowTurns(maxOfflineGrows)}
		stuck := errors.New("the stop did not work")
		start := func(run jailedTool) (*fakeOfflineDisk, chan error) {
			disk := &fakeOfflineDisk{fakeGrowRootfs: newFakeGrowRootfs(4 * growMiB)}
			done := make(chan error, 1)
			go func() { done <- f.growOfflineWith(t.Context(), disk, uuid.NewString(), 8*growMiB, run) }()
			synctest.Wait()

			return disk, done
		}
		var ends [maxOfflineGrows]chan struct{}
		var running [maxOfflineGrows]chan error
		for i := range ends {
			ends[i] = make(chan struct{})
			_, running[i] = start(func(context.Context, string, io.Reader, io.Writer, string, ...string) (bool, error) {
				<-ends[i]

				return false, stuck
			})
		}
		disk, waiting := start(func(context.Context, string, io.Reader, io.Writer, string, ...string) (bool, error) {
			assert.Fail(t, "one tool more than the node may run")

			return true, nil
		})

		began := time.Now()
		for i := range ends {
			require.Empty(t, waiting, "a turn is left")
			close(ends[i])
			require.ErrorIs(t, <-running[i], stuck)
			synctest.Wait()
		}
		require.ErrorIs(t, <-waiting, ErrNoGrowTurn)
		require.Zero(t, time.Since(began), "it is told at once")
		require.Zero(t, disk.grows.Load())
	})
}

// The refusal of the first tool through the real runner, with a launcher that ends as an e2fsck does
// that repaired the filesystem, and a service manager that may not answer.
func TestGrowOfflineStopsWhenTheLauncherFails(t *testing.T) { //nolint:paralleltest // sets PATH
	if _, err := os.Stat("/sys/fs/cgroup/cgroup.controllers"); err != nil {
		t.Skip("requires the unified cgroup hierarchy")
	}
	path := os.Getenv("PATH")
	for _, launcher := range []int{1, 2, 3} { //nolint:paralleltest // sets PATH
		for _, stop := range []int{5, 1} { //nolint:paralleltest // sets PATH
			t.Run(fmt.Sprintf("the launcher ends with %d, the stop with %d", launcher, stop), func(t *testing.T) {
				dir := t.TempDir()
				for name, status := range map[string]int{"systemd-run": launcher, "systemctl": stop} {
					require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(fmt.Sprintf("#!/bin/sh\nexit %d\n", status)), 0o700))
				}
				t.Setenv("PATH", dir+":"+path)
				disk := &fakeOfflineDisk{fakeGrowRootfs: newFakeGrowRootfs(4 * growMiB)}
				err := growOfflineDisk(t.Context(), disk, 8*growMiB, rootfs.RunJailedTool)
				require.ErrorIs(t, err, rootfs.ErrToolNotStarted)
				require.Zero(t, disk.grows.Load())
				require.Equal(t, stop == 1, disk.kept, "the device stays when the stop is not proven")
				if stop == 1 {
					require.ErrorContains(t, err, "systemctl stop")
				}
			})
		}
	}
}

type fakeOfflineDisk struct {
	*fakeGrowRootfs

	kept bool
	path func(ctx context.Context) (string, error)
}

func (f *fakeOfflineDisk) PathWithContext(ctx context.Context) (string, error) {
	if f.path != nil {
		return f.path(ctx)
	}

	return "/dev/nbd0", nil
}

func (f *fakeOfflineDisk) HoldDevice(_ context.Context, use func(string) (bool, error)) error {
	release, err := use("/dev/nbd0")
	f.kept = f.kept || !release

	return err
}

func TestGrowOfflineStopsAtTheFirstFailure(t *testing.T) {
	t.Parallel()
	want := []string{"e2fsck -f -p", "grow", "dumpe2fs -h", "resize2fs", "e2fsck -f -p", "tune2fs -r 7", "e2fsck -f -n"}
	failure := errors.New("the tool failed")
	// failAt len(want) is the run without a failure.
	for failAt := range len(want) + 1 {
		disk := &fakeOfflineDisk{fakeGrowRootfs: newFakeGrowRootfs(4 * growMiB)}
		var steps []string
		step := func(name string) error {
			steps = append(steps, name)
			if len(steps) == failAt+1 {
				return failure
			}

			return nil
		}
		disk.grow = func(context.Context) error { return step("grow") }
		run := func(_ context.Context, device string, _ io.Reader, out io.Writer, name string, args ...string) (bool, error) {
			require.Equal(t, device, args[len(args)-1])
			_, _ = io.WriteString(out, "Reserved block count:     7\n")
			err := step(strings.Join(append([]string{name}, args[:len(args)-1]...), " "))

			return err == nil, err
		}
		err := growOfflineDisk(t.Context(), disk, 8*growMiB, run)
		if failAt == len(want) {
			require.NoError(t, err)
			require.Equal(t, want, steps)
			require.Equal(t, 8*growMiB, disk.size.Load())

			continue
		}
		require.ErrorIs(t, err, failure)
		require.Equal(t, want[:failAt+1], steps, "nothing runs after a failure")
		require.Equal(t, want[failAt] != "grow", disk.kept, "a tool that may still run keeps the device")
	}
}

// The time of the start covers all of the grow. Whatever does not return, the
// start fails with its context. The step keeps its turn until it ends, and
// nothing runs after it.
func TestGrowOfflineEndsWithItsStart(t *testing.T) {
	t.Parallel()
	for _, stalled := range []string{"space", "device", "e2fsck", "grow", "resize2fs"} {
		t.Run(stalled, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var steps []string
				release := make(chan struct{})
				step := func(name string) {
					steps = append(steps, name)
					if name == stalled {
						<-release
					}
				}
				disk := &fakeOfflineDisk{fakeGrowRootfs: newFakeGrowRootfs(4 * growMiB)}
				disk.path = func(context.Context) (string, error) {
					step("device")

					return "/dev/nbd0", nil
				}
				disk.grow = func(ctx context.Context) error {
					step("grow")

					return ctx.Err()
				}
				run := func(ctx context.Context, _ string, _ io.Reader, out io.Writer, name string, _ ...string) (bool, error) {
					if err := ctx.Err(); err != nil {
						return true, err
					}
					step(name)
					_, _ = io.WriteString(out, "Reserved block count:     7\n")

					return true, ctx.Err()
				}
				f := &Factory{diskBudget: budgetWith(1 << 50), offlineGrows: newGrowTurns(1)}
				f.diskBudget.available = func(string) (int64, error) {
					step("space")

					return 1 << 50, nil
				}

				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				start := time.Now()
				err := f.growOfflineWith(ctx, disk, "a", 8*growMiB, run)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.ErrorIs(t, err, errGrowUnresolved)
				require.Equal(t, 30*time.Second+growDeviceGrace, time.Since(start))
				require.Equal(t, stalled == "space", len(f.offlineGrows.free) == 1, "its turn is still taken")

				synctest.Wait()
				before := len(steps)
				close(release)
				synctest.Wait()
				require.Len(t, f.offlineGrows.free, 1)
				require.LessOrEqual(t, len(steps), before+1, "%v", steps)
				require.Equal(t, stalled != "space", len(f.diskBudget.promises) == 1, "the promise ends with the disk, and one made too late at once")
			})
		})
	}
}

type stuckDisk struct {
	block.ReadonlyDevice

	reading chan struct{}
	letGo   chan struct{}
	once    sync.Once
}

func (d *stuckDisk) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	d.once.Do(func() { close(d.reading) })
	<-d.letGo

	return d.ReadonlyDevice.ReadAt(ctx, p, off)
}

type stuckDiskTemplate struct {
	bootTemplate

	disk *stuckDisk
}

func (t stuckDiskTemplate) Rootfs(context.Context) (block.ReadonlyDevice, error) { return t.disk, nil }

type startedProvider struct {
	rootfs.Provider

	started atomic.Bool
}

func (p *startedProvider) Start(context.Context) error {
	p.started.Store(true)

	return errors.New("started")
}

func (p *startedProvider) Close(context.Context) error { return nil }

func (p *startedProvider) Size(context.Context) (int64, error) {
	return 0, errors.New("asked for its size")
}

// Only a start that grows its disk is refused by the count of retained devices,
// and it touches neither a disk nor the network.
func TestAStartWithAGrowIsRefusedBeforeItsDeviceOpens(t *testing.T) {
	t.Parallel()
	base, err := testutils.NewZeroDevice(growMiB, header.RootfsBlockSize)
	require.NoError(t, err)
	for name, grow := range map[string]bool{"with a larger disk": true, "without one": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			provider := &startedProvider{}
			plane := &testPlane{log: &eventLog{}, rootfs: func() (rootfs.Provider, bool, error) { return provider, true, nil }}
			slots := &factoryNetworkPool{slot: testMapSandbox(t, "pool").Slot}
			f := NewFactory(t.Context(), cfg.BuilderConfig{StorageConfig: storage.Config{SandboxCacheDir: t.TempDir()}},
				slots, nil, growFlags(t, true), nil, cgroup.NewNoopManager(), nil, nil, NewSandboxesMap()).WithDataPlane(plane)
			f.diskBudget = budgetWith(1 << 50)
			f.diskBudget.retained = func() int64 { return maxRetainedDevices }
			var opts []CreateOption
			if grow {
				opts = append(opts, withRootDiskBytes(8*growMiB))
			}
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			runtime := sandboxtypes.RuntimeMetadata{SandboxID: uuid.NewString(), ExecutionID: uuid.NewString()}
			_, err := f.CreateSandbox(ctx, NewConfig(Config{Vcpu: 1}), runtime, stuckDiskTemplate{disk: &stuckDisk{ReadonlyDevice: base}}, time.Minute, "", fc.ProcessOptions{}, nil, opts...)
			cancel()
			require.Error(t, err)
			require.Equal(t, grow, errors.Is(err, ErrNoDiskSpace), err)
			if grow {
				require.False(t, provider.started.Load())
				require.Zero(t, plane.forSandbox)
				require.Zero(t, slots.returns)
				require.Empty(t, f.diskBudget.promises)
			} else {
				require.Equal(t, 1, plane.forSandbox)
				require.Eventually(t, provider.started.Load, time.Second, time.Millisecond)
			}
		})
	}
}

// A start that grows its disk fails in time also when the kernel is still
// opening the device, through the constructor's own cleanup: the network slot
// goes back at once, and the plane, the promise and the device wait for the open.
func TestAStartWithAGrowLeavesAStuckOpen(t *testing.T) { //nolint:paralleltest // compares the node's count of retained devices
	pool := startedDevicePool(t)
	if pool == nil {
		t.Skip("requires root and the nbd module")
	}
	base, err := testutils.NewZeroDevice(growMiB, header.RootfsBlockSize)
	require.NoError(t, err)
	disk := &stuckDisk{ReadonlyDevice: base, reading: make(chan struct{}), letGo: make(chan struct{})}
	letGo := sync.OnceFunc(func() { close(disk.letGo) })
	defer letGo()
	events := &eventLog{}
	plane := &testPlane{log: events, rootfs: func() (rootfs.Provider, bool, error) { return nil, false, nil }}
	slots := &factoryNetworkPool{slot: testMapSandbox(t, "pool").Slot}
	f := NewFactory(t.Context(), cfg.BuilderConfig{StorageConfig: storage.Config{SandboxCacheDir: t.TempDir()}},
		slots, pool, growFlags(t, true), nil, cgroup.NewNoopManager(), nil, nil, NewSandboxesMap()).WithDataPlane(plane)
	f.diskBudget = budgetWith(1 << 50)
	promises := func() int {
		f.diskBudget.mu.Lock()
		defer f.diskBudget.mu.Unlock()

		return len(f.diskBudget.promises)
	}
	retained := rootfs.RetainedDevices()

	const startTime = 3 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), startTime)
	defer cancel()
	start := time.Now()
	runtime := sandboxtypes.RuntimeMetadata{SandboxID: uuid.NewString(), ExecutionID: uuid.NewString()}
	_, err = f.CreateSandbox(ctx, NewConfig(Config{Vcpu: 1}), runtime, stuckDiskTemplate{disk: disk}, time.Minute, "", fc.ProcessOptions{}, nil, withRootDiskBytes(8*growMiB))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	took := time.Since(start)
	t.Logf("the start failed after %s: %v", took, err)
	<-disk.reading
	require.Less(t, took, startTime+5*time.Second)
	require.Equal(t, 1, slots.returns, "the network slot went back")
	require.Equal(t, retained+1, rootfs.RetainedDevices())
	require.Equal(t, 1, promises())
	require.NotContains(t, events.list(), "plane.close")

	// With that one the node has as many as it may. The next start is refused
	// before it opens a device, which would get stuck like the first.
	f.diskBudget.retained = func() int64 { return maxRetainedDevices - 1 + rootfs.RetainedDevices() - retained }
	next := &stuckDisk{ReadonlyDevice: base, reading: make(chan struct{}), letGo: disk.letGo}
	_, err = f.CreateSandbox(t.Context(), NewConfig(Config{Vcpu: 1}), runtime, stuckDiskTemplate{disk: next}, time.Minute, "", fc.ProcessOptions{}, nil, withRootDiskBytes(8*growMiB))
	require.ErrorIs(t, err, ErrNoDiskSpace)
	select {
	case <-next.reading:
		require.Fail(t, "the refused start opened a device")
	default:
	}
	require.Equal(t, retained+1, rootfs.RetainedDevices())
	require.Equal(t, 1, plane.forSandbox)

	letGo()
	require.Eventually(t, func() bool {
		return promises() == 0 && rootfs.RetainedDevices() == retained && slices.Contains(events.list(), "plane.close")
	}, 30*time.Second, 10*time.Millisecond)
}
