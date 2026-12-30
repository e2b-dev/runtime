//go:build linux

package sandbox

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/fc/models"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const growMiB = int64(1) << 20

type fakeGrowRootfs struct {
	rootfs.Provider

	size  atomic.Int64
	grows atomic.Int32
	grow  func(ctx context.Context) error
	after func()
}

func newFakeGrowRootfs(size int64) *fakeGrowRootfs {
	f := &fakeGrowRootfs{}
	f.size.Store(size)

	return f
}

func (f *fakeGrowRootfs) Size(context.Context) (int64, error) { return f.size.Load(), nil }

func (f *fakeGrowRootfs) Grow(ctx context.Context, size int64, applied func(int64)) error {
	f.grows.Add(1)
	if applied != nil {
		defer func() {
			applied(f.size.Load())
			if f.after != nil {
				f.after()
			}
		}()
	}
	if f.grow != nil {
		if err := f.grow(ctx); err != nil {
			return err
		}
	}
	f.size.Store(size)

	return nil
}

type fakeGrowDrive struct {
	engine    string
	refreshes atomic.Int32
	refresh   func(ctx context.Context) error
}

func (f *fakeGrowDrive) RootfsIoEngine(context.Context) (string, error) { return f.engine, nil }

func (f *fakeGrowDrive) RefreshRootfsDrive(ctx context.Context) error {
	f.refreshes.Add(1)
	if f.refresh != nil {
		return f.refresh(ctx)
	}

	return nil
}

func syncDrive() *fakeGrowDrive { return &fakeGrowDrive{engine: models.DriveIoEngineSync} }

type growTemplate struct {
	template.Template

	size       int64
	filesystem int64
	meta       metadata.Template
}

func (g growTemplate) Metadata() (metadata.Template, error) { return g.meta, nil }

func (g growTemplate) Rootfs(context.Context) (block.ReadonlyDevice, error) {
	data := make([]byte, g.size)
	if g.filesystem != 0 {
		superblock := data[1024:]
		binary.LittleEndian.PutUint32(superblock[0x4:], uint32(g.filesystem/4096))
		binary.LittleEndian.PutUint32(superblock[0x18:], 2)
		binary.LittleEndian.PutUint16(superblock[0x38:], 0xEF53)
	}

	return &inPlaceRODevice{data: data}, nil
}

func growEnvd(t *testing.T, status func(minBytes string) int) (url string, requests *atomic.Int32) {
	t.Helper()
	requests = &atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		assert.Equal(t, "/fsgrow", r.URL.Path)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.NotEmpty(t, r.Header.Get("X-Access-Token"), "the route is authenticated")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status(r.URL.Query().Get("minBytes")))
		_, _ = w.Write([]byte(`{"deviceBytes":8388608,"filesystemBytes":8388608,"freeBytes":4096,"gainedBytes":2048,"reservedBytes":1024}`))
	}))
	t.Cleanup(srv.Close)

	return srv.URL, requests
}

func alwaysOK(string) int { return http.StatusOK }

func newGrowSandbox(t *testing.T, envdURL string, disk rootfs.Provider) *Sandbox {
	t.Helper()
	s := newFsFreezeSandbox(t, envdURL)
	s.Config.Envd.Version = utils.MinEnvdVersionForFsGrow
	s.Config = NewConfig(*s.Config)
	s.Config.TotalDiskSizeMB = 4
	s.APIStoredConfig = &orchestrator.SandboxConfig{TotalDiskSizeMb: 4}
	s.Resources = &Resources{rootfs: disk}
	s.LifecycleID = uuid.NewString()
	s.diskID = s.LifecycleID
	s.cleanup = NewCleanup()
	s.updateAdmission.initialize()
	s.diskBudget = budgetWith(1 << 50)
	s.featureFlags = growFlags(t, true)
	s.recordInitialDiskSize(t.Context())

	return s
}

func growFlags(t *testing.T, on bool) *featureflags.Client {
	t.Helper()
	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.SandboxDiskGrowthFlag.Key()).BooleanFlag().VariationForAll(on))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

	return flags
}

func requireNothingGrown(t *testing.T, s *Sandbox, disk *fakeGrowRootfs, g DiskGrowth) {
	t.Helper()
	require.Equal(t, DiskGrowthNone, g.Stage)
	require.Equal(t, 4*growMiB, g.SizeBytes)
	require.Zero(t, disk.grows.Load())
	require.EqualValues(t, 4, s.Config.TotalDiskSizeMB)
	require.Empty(t, s.diskBudget.promises)
	mb, ok := s.DiskSizeMB()
	require.True(t, ok)
	require.EqualValues(t, 4, mb)
}

func TestGrowDiskReportsSizeStageAndTheGuestsAnswer(t *testing.T) {
	t.Parallel()
	url, requests := growEnvd(t, alwaysOK)
	disk, drive := newFakeGrowRootfs(4*growMiB), syncDrive()
	s := newGrowSandbox(t, url, disk)
	before := s.APIStoredConfig

	g, err := s.growDisk(t.Context(), drive, 8*growMiB)
	require.NoError(t, err)
	require.Equal(t, DiskGrowthFilesystem, g.Stage)
	require.Equal(t, 8*growMiB, g.SizeBytes)
	require.EqualValues(t, 1024, g.Filesystem.ReservedBytes)
	require.EqualValues(t, 2048, g.Filesystem.GainedBytes)
	require.EqualValues(t, 2, requests.Load(), "asked first, then told")
	require.EqualValues(t, 8, s.Config.TotalDiskSizeMB)
	require.EqualValues(t, 8, s.APIStoredConfig.GetTotalDiskSizeMb())
	require.EqualValues(t, 4, before.GetTotalDiskSizeMb(), "a config somebody may be reading is not written")

	require.NoError(t, s.Close(t.Context()))
	mb, ok := s.DiskSizeMB()
	require.True(t, ok, "the size outlives the sandbox")
	require.EqualValues(t, 8, mb)
}

func TestGrowDiskRefusalsChangeNothing(t *testing.T) {
	t.Parallel()
	const size = 8 * growMiB
	for _, tc := range []struct {
		name    string
		size    int64
		status  int
		prepare func(s *Sandbox, drive *fakeGrowDrive)
		want    error
	}{
		{name: "the filesystem cannot grow mounted", size: size, status: http.StatusUnprocessableEntity, want: ErrGrowNeedsRestart},
		{name: "envd without the route", size: size, status: http.StatusOK, want: ErrGrowNeedsRestart, prepare: func(s *Sandbox, _ *fakeGrowDrive) {
			s.Config.Envd.Version = "0.14.0"
		}},
		{name: "async io engine", size: size, status: http.StatusOK, want: ErrGrowNeedsRestart, prepare: func(_ *Sandbox, drive *fakeGrowDrive) {
			drive.engine = models.DriveIoEngineAsync
		}},
		{name: "no space on the node", size: size, status: http.StatusOK, want: ErrNoDiskSpace, prepare: func(s *Sandbox, _ *fakeGrowDrive) {
			s.diskBudget.available = func(string) (int64, error) { return diskBudgetReserve + size - 1, nil }
		}},
		{name: "being captured", size: size, status: http.StatusOK, want: ErrDiskBeingCaptured, prepare: func(s *Sandbox, _ *fakeGrowDrive) {
			_ = s.diskSizeMu.TryLock()
		}},
		{name: "no size", size: 0, status: http.StatusOK, want: rootfs.ErrInvalidSize},
		{name: "part of a block", size: size + 512, status: http.StatusOK, want: rootfs.ErrInvalidSize},
		{name: "past what the cache can track", size: 1 << 60, status: http.StatusOK, want: rootfs.ErrInvalidSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			url, _ := growEnvd(t, func(string) int { return tc.status })
			disk, drive := newFakeGrowRootfs(4*growMiB), syncDrive()
			s := newGrowSandbox(t, url, disk)
			if tc.prepare != nil {
				tc.prepare(s, drive)
			}
			g, err := s.growDisk(t.Context(), drive, tc.size)
			require.ErrorIs(t, err, tc.want)
			requireNothingGrown(t, s, disk, g)
			require.Zero(t, drive.refreshes.Load())
		})
	}
}

// After the host's half a refusal of the guest is an unfinished grow. "Needs a
// restart" would say that nothing was changed.
func TestGrowDiskAfterTheHostsHalf(t *testing.T) {
	t.Parallel()

	t.Run("the drive refresh fails", func(t *testing.T) {
		t.Parallel()
		url, requests := growEnvd(t, alwaysOK)
		disk, drive := newFakeGrowRootfs(4*growMiB), syncDrive()
		failure := errors.New("firecracker said no")
		drive.refresh = func(context.Context) error { return failure }
		s := newGrowSandbox(t, url, disk)

		g, err := s.growDisk(t.Context(), drive, 8*growMiB)
		require.ErrorIs(t, err, failure)
		require.Equal(t, DiskGrowthHost, g.Stage)
		require.Equal(t, 8*growMiB, g.SizeBytes)
		require.EqualValues(t, 1, requests.Load(), "the guest is not told of a size it cannot see")

		drive.refresh = nil
		g, err = s.growDisk(t.Context(), drive, 8*growMiB)
		require.NoError(t, err, "the same call finishes the job")
		require.Equal(t, DiskGrowthFilesystem, g.Stage)
	})

	t.Run("the guest refuses", func(t *testing.T) {
		t.Parallel()
		url, _ := growEnvd(t, func(minBytes string) int {
			if minBytes == "0" {
				return http.StatusOK
			}

			return http.StatusUnprocessableEntity
		})
		s := newGrowSandbox(t, url, newFakeGrowRootfs(4*growMiB))
		g, err := s.growDisk(t.Context(), syncDrive(), 8*growMiB)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrGrowNeedsRestart)
		require.Equal(t, DiskGrowthDrive, g.Stage)
		require.Equal(t, 8*growMiB, g.SizeBytes)
	})

	t.Run("the disk on the host does not grow", func(t *testing.T) {
		t.Parallel()
		url, _ := growEnvd(t, alwaysOK)
		disk, drive := newFakeGrowRootfs(4*growMiB), syncDrive()
		failure := errors.New("the kernel said no")
		disk.grow = func(context.Context) error { return failure }
		s := newGrowSandbox(t, url, disk)
		g, err := s.growDisk(t.Context(), drive, 8*growMiB)
		require.ErrorIs(t, err, failure)
		require.Equal(t, DiskGrowthNone, g.Stage)
		require.Equal(t, 4*growMiB, g.SizeBytes)
		require.Empty(t, s.diskBudget.promises, "space for a disk that did not grow is given back")
		require.Zero(t, drive.refreshes.Load())
	})

	t.Run("a disk of unknown size does not grow", func(t *testing.T) {
		t.Parallel()
		disk := newFakeGrowRootfs(0)
		disk.grow = func(context.Context) error { return errors.New("the kernel said no") }
		s := newGrowSandbox(t, "", disk)
		_, err := s.growHost(t.Context(), disk, syncDrive(), 8*growMiB)
		require.Error(t, err)
		require.EqualValues(t, 4, s.Config.TotalDiskSizeMB, "zero is no size")
		require.EqualValues(t, 4, s.APIStoredConfig.GetTotalDiskSizeMb())
	})
}

// A guest that never answers must not delay a kill, and its call must be over
// when the network slot goes back: here the address then belongs to a second
// sandbox, which must not see one request of the first.
func TestCloseEndsTheGuestCallBeforeTheSlotIsReused(t *testing.T) {
	t.Parallel()
	for _, hangs := range []string{"0", "8388608"} {
		t.Run("minBytes="+hangs, func(t *testing.T) {
			t.Parallel()
			var reused atomic.Bool
			var toSecondOccupant atomic.Int32
			inGuest, clientGone := make(chan struct{}), make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if reused.Load() {
					toSecondOccupant.Add(1)
				}
				if r.URL.Query().Get("minBytes") != hangs {
					_, _ = w.Write([]byte(`{}`))

					return
				}
				close(inGuest)
				<-r.Context().Done()
				close(clientGone)
			}))
			t.Cleanup(srv.Close)

			s := newGrowSandbox(t, srv.URL, newFakeGrowRootfs(4*growMiB))
			var returned atomic.Bool
			s.cleanup.Add(t.Context(), func(context.Context) error {
				assert.True(t, returned.Load(), "the slot is released while a call to the guest runs")
				reused.Store(true)

				return nil
			})
			grown := make(chan error, 1)
			go func() {
				// What run joins is the operation, so the flag is set inside one.
				err := s.updateAdmission.guestOps.run(t.Context(), func(ctx context.Context) error {
					defer returned.Store(true)
					_, err := s.growDisk(ctx, syncDrive(), 8*growMiB)

					return err
				})
				grown <- err
			}()
			<-inGuest
			start := time.Now()
			require.NoError(t, s.Close(t.Context()))
			require.Less(t, time.Since(start), 5*time.Second, "the guest does not delay the kill")
			require.ErrorIs(t, <-grown, ErrSandboxUpdateClosed)
			<-clientGone

			_, err := s.growDisk(t.Context(), syncDrive(), 16*growMiB)
			require.ErrorIs(t, err, ErrSandboxUpdateClosed)
			require.Zero(t, toSecondOccupant.Load())
		})
	}
}

// The same between the two halves: the sandbox closes, and its address goes to
// another one, after the host's half returned and before the guest is called.
func TestGrowStoppedBetweenItsHalvesCallsNobody(t *testing.T) {
	t.Parallel()
	url, requests := growEnvd(t, alwaysOK)
	disk := newFakeGrowRootfs(4 * growMiB)
	s := newGrowSandbox(t, url, disk)
	g, err := s.growHost(t.Context(), disk, syncDrive(), 8*growMiB)
	require.NoError(t, err)
	require.Equal(t, DiskGrowthDrive, g.Stage)

	require.NoError(t, s.Close(t.Context()))
	_, err = s.growGuest(t.Context(), growGuestTimeout, 8*growMiB)
	require.ErrorIs(t, err, ErrSandboxUpdateClosed)
	require.Zero(t, requests.Load())
}

func TestGuestOpsJoinWaitsForTheOperation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var ops guestOps
		entered, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- ops.run(t.Context(), func(ctx context.Context) error {
				close(entered)
				<-ctx.Done()
				<-release

				return ctx.Err()
			})
		}()
		<-entered
		joined := make(chan struct{})
		go func() { ops.stopAndJoin(); close(joined) }()
		synctest.Wait()
		select {
		case <-joined:
			require.Fail(t, "joined while the operation runs")
		default:
		}
		close(release)
		<-joined
		require.ErrorIs(t, <-done, ErrSandboxUpdateClosed)
		require.ErrorIs(t, ops.run(t.Context(), func(context.Context) error {
			assert.Fail(t, "an operation started after the stop")

			return nil
		}), ErrSandboxUpdateClosed)
	})
}

// Two grows that are admitted at once cannot have the same space.
func TestDiskBudgetConcurrentAdmission(t *testing.T) {
	t.Parallel()
	b := budgetWith(0)
	var measuring sync.WaitGroup
	measuring.Add(2)
	b.available = func(string) (int64, error) {
		measuring.Done()
		measuring.Wait() // both have read the free space, neither has a promise

		return diskBudgetReserve + 8*growMiB, nil
	}
	errs := make(chan error, 2)
	for _, id := range []string{"a", "b"} {
		go func() {
			_, err := b.admit("", id, 8*growMiB)
			errs <- err
		}()
	}
	first, second := <-errs, <-errs
	require.NotEqual(t, first == nil, second == nil, "%v, %v", first, second)
	require.ErrorIs(t, errors.Join(first, second), ErrNoDiskSpace)
}

func TestQueuedGrowGivesUpWithItsCaller(t *testing.T) {
	t.Parallel()
	disk := newFakeGrowRootfs(4 * growMiB)
	s := newGrowSandbox(t, "http://127.0.0.1:0", disk)

	require.True(t, s.growMu.TryLock())
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	g, err := s.GrowDisk(ctx, 8*growMiB)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	requireNothingGrown(t, s, disk, g)

	require.True(t, s.updateMu.TryLock())
	ctx, cancel = context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	g, err = s.growHost(ctx, disk, syncDrive(), 8*growMiB)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	requireNothingGrown(t, s, disk, g)
}

func TestKillDoesNotWaitForAHungFirecracker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		disk, drive := newFakeGrowRootfs(4*growMiB), syncDrive()
		s := newGrowSandbox(t, "", disk)
		inRefresh := make(chan struct{})
		drive.refresh = func(ctx context.Context) error {
			close(inRefresh)
			<-ctx.Done()

			return ctx.Err()
		}
		grown := make(chan error, 1)
		go func() {
			_, err := s.growHost(t.Context(), disk, drive, 8*growMiB)
			grown <- err
		}()
		<-inRefresh
		start := time.Now()
		require.NoError(t, s.Close(t.Context()))
		require.Zero(t, time.Since(start))
		require.ErrorIs(t, <-grown, context.Canceled)
	})
}

// A system call that does not return keeps the disk's size locked, and nobody
// else waiting: the caller gets its answer, a pause gives up with its own
// context, a kill goes on.
func TestStuckHostGrowKeepsOnlyTheDisk(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
		want int64
	}{
		{name: "it succeeds late", want: 8},
		{name: "it goes back late", err: errors.New("the kernel refused"), want: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				disk := newFakeGrowRootfs(4 * growMiB)
				stuck := make(chan error)
				disk.grow = func(context.Context) error { return <-stuck }
				s := newGrowSandbox(t, "", disk)
				s.sandboxes, s.Slot = NewSandboxesMap(), testMapSandbox(t, "slot").Slot
				require.NoError(t, s.sandboxes.MarkRunning(t.Context(), s))

				start := time.Now()
				_, err := s.growHost(t.Context(), disk, syncDrive(), 8*growMiB)
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, growHostTimeout+growDeviceGrace, time.Since(start))

				pause, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				require.ErrorIs(t, s.diskSizeMu.LockWithContext(pause), context.DeadlineExceeded, "no snapshot of a disk whose size may change")
				require.NoError(t, s.RunUpdate(func() error { return nil }), "other updates go on")
				mb, settled := s.DiskSizeMB()
				require.False(t, settled, "the grow may still land")
				require.EqualValues(t, 4, mb)
				require.True(t, s.sandboxes.MarkStopping(t.Context(), s.Runtime.SandboxID, s.LifecycleID))
				require.NoError(t, s.Close(t.Context()))
				requireFinalDisk(t, s.sandboxes, s, time.Now(), 0)
				_, err = s.takeForReboot(t.Context())
				require.ErrorIs(t, err, errGrowUnresolved, "no guest on a disk whose size may change")
				s.sandboxes.AddEnded(s, fc.GuestEvent(""), time.Now())
				require.Zero(t, s.sandboxes.EndedItems(time.Now())[0].DiskSizeMB, "not known yet")

				stuck <- tc.err
				synctest.Wait()
				mb, settled = s.DiskSizeMB()
				require.True(t, settled)
				require.Equal(t, tc.want, mb, "the size it had in the end")
				require.Equal(t, tc.want, s.sandboxes.EndedItems(time.Now())[0].DiskSizeMB)
				requireFinalDisk(t, s.sandboxes, s, time.Now(), tc.want)
				require.Equal(t, tc.want, s.Config.TotalDiskSizeMB)
				require.Equal(t, tc.want, s.APIStoredConfig.GetTotalDiskSizeMb())
				require.Equal(t, tc.err == nil, len(s.diskBudget.promises) == 1)
				require.True(t, s.diskSizeMu.TryLock())
			})
		})
	}
}

// A pause that begins while the disk grows gets the size the grow ends with.
func TestCaptureWaitsForARunningGrow(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		disk := newFakeGrowRootfs(4 * growMiB)
		inGrow, release := make(chan struct{}), make(chan struct{})
		disk.grow = func(context.Context) error {
			close(inGrow)
			<-release

			return nil
		}
		s := newGrowSandbox(t, "", disk)
		grown := make(chan error, 1)
		go func() {
			_, err := s.growHost(t.Context(), disk, syncDrive(), 8*growMiB)
			grown <- err
		}()
		<-inGrow

		template, err := header.NewHeader(header.NewTemplateMetadata(uuid.New(), header.RootfsBlockSize, uint64(4*growMiB)), nil)
		require.NoError(t, err)
		captured := make(chan uint64, 1)
		go func() {
			assert.NoError(t, s.diskSizeMu.LockWithContext(t.Context()))
			defer s.diskSizeMu.Unlock()
			h, err := atCurrentDiskSize(t.Context(), template, disk)
			assert.NoError(t, err)
			captured <- h.Metadata.Size
		}()
		synctest.Wait()
		require.Empty(t, captured, "the size is still changing")
		close(release)
		require.EqualValues(t, 8*growMiB, <-captured)
		require.NoError(t, <-grown)
		require.EqualValues(t, 4*growMiB, template.Metadata.Size, "the template's header is not touched")
	})
}

// A size at or below the disk's asks for a filesystem that fills it, and the
// answer is the size the disk has.
func TestGrowDiskAtOrBelowItsSizeFinishesTheFilesystem(t *testing.T) {
	t.Parallel()
	for name, size := range map[string]int64{"below its size": growMiB, "at its size": 4 * growMiB} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var asked []string
			url, _ := growEnvd(t, func(minBytes string) int {
				asked = append(asked, minBytes)

				return http.StatusOK
			})
			disk, drive := newFakeGrowRootfs(4*growMiB), syncDrive()
			s := newGrowSandbox(t, url, disk)
			g, err := s.growDiskInTurn(t.Context(), drive, size)
			require.NoError(t, err)
			require.Equal(t, DiskGrowthFilesystem, g.Stage)
			require.Equal(t, 4*growMiB, g.SizeBytes)
			require.Equal(t, 4*growMiB, disk.size.Load())
			require.EqualValues(t, 1, drive.refreshes.Load(), "the guest may not have seen the size")
			require.Equal(t, []string{"0", "4194304"}, asked)
		})
	}
}

// The disk has its size, so a volume that filled up meanwhile is no reason to
// leave the filesystem behind.
func TestAFullVolumeDoesNotKeepAGrowFromBeingFinished(t *testing.T) {
	t.Parallel()
	url, _ := growEnvd(t, alwaysOK)
	disk, drive := newFakeGrowRootfs(8*growMiB), syncDrive()
	s := newGrowSandbox(t, url, disk)
	s.diskBudget = budgetWith(0)
	g, err := s.growDiskInTurn(t.Context(), drive, 8*growMiB)
	require.NoError(t, err)
	require.Equal(t, DiskGrowthFilesystem, g.Stage)
	require.EqualValues(t, 1, drive.refreshes.Load())
	require.Empty(t, s.diskBudget.promises)

	_, err = s.growDiskInTurn(t.Context(), drive, 12*growMiB)
	require.ErrorIs(t, err, ErrNoDiskSpace)
	require.Equal(t, 8*growMiB, disk.size.Load())
}

// Every start that completes what its guest owes after a resume or a boot, that
// of a migrated guest included, finishes a grow that was cut off too. So does
// whoever replaces an envd that was too old for it.
func TestEveryStartFinishesAGrow(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("*.go")
	require.NoError(t, err)
	server, err := filepath.Glob("../server/*.go")
	require.NoError(t, err)
	files = append(files, server...)
	callers := map[string][]string{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && !slices.Contains(callers[sel.Sel.Name], fn.Name.Name) {
					callers[sel.Sel.Name] = append(callers[sel.Sel.Name], fn.Name.Name)
				}

				return true
			})
		}
	}
	require.NotEmpty(t, callers["completeMemoryResize"])
	require.ElementsMatch(t, callers["completeMemoryResize"], callers["finishDiskGrow"])
	require.NotEmpty(t, callers["CallEnvdUpgrade"])
	require.Equal(t, callers["CallEnvdUpgrade"], callers["FinishDiskGrowAfterUpgrade"])
}

func TestDiskGrowthIsSwitchedOff(t *testing.T) {
	t.Parallel()
	url, requests := growEnvd(t, alwaysOK)
	disk := newFakeGrowRootfs(4 * growMiB)
	s := newGrowSandbox(t, url, disk)
	s.Template = growTemplate{size: 4 * growMiB, filesystem: growMiB}
	for name, flags := range map[string]*featureflags.Client{"off": growFlags(t, false), "no client": nil} {
		s.featureFlags = flags
		g, err := s.GrowDisk(t.Context(), 8*growMiB)
		require.ErrorIs(t, err, ErrDiskGrowthDisabled, name)
		requireNothingGrown(t, s, disk, g)
		s.finishDiskGrow(t.Context())
	}
	require.Zero(t, requests.Load(), "the guest is not asked either")
}

// A snapshot of a grow that was cut off has a filesystem smaller than its disk.
// An ordinary start finishes it. If that fails the start goes on, and a request
// for the size the disk has finishes it.
func TestAStartFinishesAGrow(t *testing.T) {
	t.Parallel()
	var broken atomic.Bool
	url, requests := growEnvd(t, func(minBytes string) int {
		if broken.Load() && minBytes != "0" {
			return http.StatusInternalServerError
		}

		return http.StatusOK
	})
	disk, drive := newFakeGrowRootfs(8*growMiB), syncDrive()
	s := newGrowSandbox(t, url, disk)

	s.Template = growTemplate{size: 8 * growMiB, filesystem: 8 * growMiB}
	s.finishDiskGrowOn(t.Context(), drive)
	require.Zero(t, requests.Load(), "a filesystem that fills its disk costs no call")

	s.Template = growTemplate{size: 8 * growMiB, filesystem: 4 * growMiB}
	late, cancel := context.WithTimeout(t.Context(), finishGrowMargin/2)
	defer cancel()
	s.finishDiskGrowOn(late, drive)
	require.Zero(t, requests.Load(), "a start that has no time left keeps it")

	broken.Store(true)
	s.finishDiskGrowOn(t.Context(), drive)
	require.EqualValues(t, 2, requests.Load())
	require.EqualValues(t, 1, drive.refreshes.Load(), "the guest is shown the size first")

	broken.Store(false)
	g, err := s.growDiskInTurn(t.Context(), drive, 8*growMiB)
	require.NoError(t, err)
	require.Equal(t, DiskGrowthFilesystem, g.Stage)
	require.Equal(t, 8*growMiB, g.SizeBytes)
}

// The guest's half has a budget longer than the timeout of the client other
// calls to envd share.
func TestGrowWaitsLongerThanOtherEnvdCalls(t *testing.T) {
	t.Parallel()
	if testing.Short() {
		t.Skip("waits longer than the shared client's timeout")
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(sandboxHttpClient.Timeout + time.Second)
		_, _ = w.Write([]byte(`{"filesystemBytes":8388608}`))
	}))
	t.Cleanup(srv.Close)
	s := newGrowSandbox(t, srv.URL, newFakeGrowRootfs(4*growMiB))
	result, err := s.growGuest(t.Context(), growGuestTimeout, 0)
	require.NoError(t, err)
	require.Equal(t, 8*growMiB, result.FilesystemBytes)
}

// The node's metrics read every sandbox's disk size while one of them grows.
func TestDiskSizeIsReadDuringAGrow(t *testing.T) {
	t.Parallel()
	url, _ := growEnvd(t, alwaysOK)
	s := newGrowSandbox(t, url, newFakeGrowRootfs(4*growMiB))
	done := make(chan struct{})
	var reader sync.WaitGroup
	reader.Go(func() {
		for last := int64(4); ; {
			mb, _ := s.DiskSizeMB()
			assert.GreaterOrEqual(t, mb, last)
			last = mb
			select {
			case <-done:
				return
			default:
			}
		}
	})
	for size := 5 * growMiB; size <= 16*growMiB; size += growMiB {
		_, err := s.growDiskInTurn(t.Context(), syncDrive(), size)
		require.NoError(t, err)
	}
	close(done)
	reader.Wait()
	mb, settled := s.DiskSizeMB()
	require.True(t, settled)
	require.EqualValues(t, 16, mb)
}

// A grow that outlived its caller has told the size and is not over: its undo of
// the promise, the configuration and the ended record are still to come. The
// next lifecycle gets the disk after them, so none of them hits what it wrote.
func TestRebootWaitsForTheEndOfALateGrow(t *testing.T) {
	t.Parallel()
	for name, late := range map[string]error{"it succeeds": nil, "it goes back": errors.New("the kernel refused")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				disk := newFakeGrowRootfs(4 * growMiB)
				stuck, told, end := make(chan error), make(chan struct{}), make(chan struct{})
				disk.grow = func(context.Context) error { return <-stuck }
				disk.after = func() {
					close(told)
					<-end
				}
				old := newGrowSandbox(t, "", disk)
				old.sandboxes = NewSandboxesMap()
				keep := func(context.Context) error { return nil }
				old.slotRelease, old.rootfsRelease = newHandover(keep), newHandover(keep)
				old.Slot = testMapSandbox(t, "slot").Slot
				old.networkRelease = func(context.Context, string) error { return nil }
				_, err := old.growHost(t.Context(), disk, syncDrive(), 8*growMiB)
				require.ErrorIs(t, err, errGrowUnresolved)
				require.NoError(t, old.Close(t.Context()))

				stuck <- late
				<-told
				_, settled := old.DiskSizeMB()
				require.True(t, settled, "the size is known, and the grow not over")
				_, err = old.takeForReboot(t.Context())
				require.ErrorIs(t, err, errGrowUnresolved)

				taken := make(chan *handedOver, 1)
				go func() {
					h, err := old.takeForReboot(t.Context())
					assert.NoError(t, err)
					taken <- h
				}()
				synctest.Wait()
				require.Empty(t, taken)
				close(end)
				h := <-taken
				require.NotNil(t, h)
				synctest.Wait()

				disk.grow, disk.after = nil, nil
				next := newGrowSandbox(t, "", h.rootfs)
				next.Metadata, next.diskID, next.diskBudget, next.sandboxes = old.Metadata, h.diskID, old.diskBudget, old.sandboxes
				_, err = next.growHost(t.Context(), disk, syncDrive(), 16*growMiB)
				require.NoError(t, err)
				next.sandboxes.AddEnded(next, fc.GuestEvent(""), time.Now())

				// What the old lifecycle could still do, had it the disk.
				old.sandboxes.settleEndedDisk(old)
				require.False(t, old.diskSizeMu.TryLock(), "it can change the disk no more")
				require.EqualValues(t, 16, next.sandboxes.EndedItems(time.Now())[0].DiskSizeMB)
				require.EqualValues(t, 16, next.Config.TotalDiskSizeMB)
				require.Len(t, next.diskBudget.promises, 1)
				require.Equal(t, 16*growMiB, next.diskBudget.promises[h.diskID].size())
			})
		})
	}
}

// The question for the node's free space may be answered after the sandbox is
// gone and its disk is retired. Nothing would ever clear a promise made then.
func TestLateAdmissionLeavesNoPromise(t *testing.T) {
	t.Parallel()
	for _, size := range []int64{5 * growMiB, 8 * growMiB} {
		t.Run(fmt.Sprintf("%d MiB", size/growMiB), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				disk := newFakeGrowRootfs(4 * growMiB)
				s := newGrowSandbox(t, "", disk)
				answer := make(chan struct{})
				s.diskBudget.available = func(string) (int64, error) {
					<-answer

					return 1 << 50, nil
				}
				retired := &fakeRetiring{retired: make(chan struct{})}
				release := newHandover(func(context.Context) error {
					close(retired.retired)

					return nil
				})
				(&Factory{diskBudget: s.diskBudget}).retireDisk(s.diskID, retired, release, newHandover(func(context.Context) error { return nil }))
				s.cleanup.Add(t.Context(), release.run)

				_, err := s.growHost(t.Context(), disk, syncDrive(), size)
				require.ErrorIs(t, err, errGrowUnresolved)
				require.NoError(t, s.Close(t.Context()))
				<-retired.retired
				close(answer)
				synctest.Wait()
				require.Empty(t, s.diskBudget.promises)
				require.Zero(t, disk.grows.Load(), "nobody waits for the grow any more")
				require.True(t, s.diskSizeMu.TryLock())
			})
		})
	}
}

// A filesystem boot can run an envd that is too old to finish the grow. The start
// tries again once it has replaced that envd, and only then.
func TestAStartFinishesAGrowAfterAnEnvdUpgrade(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		from       string
		filesystem int64
		requests   int32
	}{
		"an envd that was too old":          {from: "0.14.0", filesystem: 4 * growMiB, requests: 2},
		"a filesystem that fills its disk":  {from: "0.14.0", filesystem: 8 * growMiB},
		"an envd that could grow it before": {from: utils.MinEnvdVersionForFsGrow, filesystem: 4 * growMiB},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var broken atomic.Bool
			url, requests := growEnvd(t, func(string) int {
				if broken.Load() {
					return http.StatusInternalServerError
				}

				return http.StatusOK
			})
			drive := syncDrive()
			s := newGrowSandbox(t, url, newFakeGrowRootfs(8*growMiB))
			s.Config.Envd.Version = tc.from
			s.Template = growTemplate{size: 8 * growMiB, filesystem: tc.filesystem}
			broken.Store(true)
			s.finishDiskGrowOn(t.Context(), drive)
			broken.Store(false)
			before := requests.Load()

			s.MarkEnvdDelivered("0.16.0")
			s.finishDiskGrowAfterUpgradeOn(t.Context(), drive, tc.from)
			require.Equal(t, tc.requests, requests.Load()-before)
			require.Equal(t, tc.from != utils.MinEnvdVersionForFsGrow, s.diskFilled.Load())
			s.finishDiskGrowAfterUpgradeOn(t.Context(), drive, tc.from)
			require.Equal(t, tc.requests, requests.Load()-before, "a filled disk is left alone")
		})
	}
}

type slowTemplate struct {
	growTemplate

	letGo <-chan struct{}
	read  chan<- struct{}
}

type slowDisk struct {
	block.ReadonlyDevice

	t slowTemplate
}

func (s slowTemplate) Rootfs(ctx context.Context) (block.ReadonlyDevice, error) {
	disk, err := s.growTemplate.Rootfs(ctx)

	return slowDisk{disk, s}, err
}

func (d slowDisk) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	<-d.t.letGo
	n, err := d.ReadonlyDevice.ReadAt(ctx, p, off)
	d.t.read <- struct{}{}

	return n, err
}

// The look at the snapshot's filesystem holds no start up. It ends on its own.
// While many of them are stuck, starts do without.
func TestAStartLeavesAStuckReadBehind(t *testing.T) { //nolint:paralleltest // uses up the node's probes
	synctest.Test(t, func(t *testing.T) {
		disk, drive := newFakeGrowRootfs(8*growMiB), syncDrive()
		s := newGrowSandbox(t, "http://127.0.0.1:1", disk)
		letGo, read := make(chan struct{}), make(chan struct{}, 100)
		s.Template = slowTemplate{growTemplate{size: 8 * growMiB, filesystem: 4 * growMiB}, letGo, read}
		probes := 0
		for ; finishProbes.TryAcquire(1); probes++ {
			finishProbes.Release(1)
			start := time.Now()
			s.finishDiskGrowOn(t.Context(), drive)
			require.Equal(t, finishProbeTimeout, time.Since(start))
		}
		require.Equal(t, 16, probes)
		start := time.Now()
		s.finishDiskGrowOn(t.Context(), drive)
		require.Zero(t, time.Since(start))
		require.NoError(t, s.Close(t.Context()), "nor does it hold a stop up")
		require.Empty(t, read)

		close(letGo)
		synctest.Wait()
		require.Len(t, read, probes, "each read ended on a disk that was still there")
		require.True(t, finishProbes.TryAcquire(16))
		finishProbes.Release(16)
		require.Zero(t, disk.grows.Load())
	})
}
