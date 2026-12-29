//go:build linux

package server

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	testMiB = int64(1) << 20
	testGiB = int64(1) << 30
)

func diskAdmissionFlags(t *testing.T, headroomMiB int, more ...func(*ldtestdata.TestDataSource)) *featureflags.Client {
	t.Helper()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.PauseAdmissionDiskHeadroomMiB.Key()).ValueForAll(ldvalue.Int(headroomMiB)))
	for _, m := range more {
		m(td)
	}

	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	return ff
}

// diskAdmissionTestServer is admissionTestServer with the dedup pre-flight off,
// the disk headroom set, the build filesystem's free space fixed, and template
// storage elsewhere.
func diskAdmissionTestServer(t *testing.T, headroomMiB int, available int64) *Server {
	t.Helper()

	s := admissionTestServer(t, nil)
	s.featureFlags = diskAdmissionFlags(t, headroomMiB)
	s.buildDisk = &buildDisk{
		available:     func() (int64, error) { return available, nil },
		storageShares: func() bool { return false },
	}

	return s
}

// diskAdmissionSandbox is admissionTestSandbox with a guest memory size; it has
// no rootfs, so the estimate is memory plus the snapfile allowance.
func diskAdmissionSandbox(t *testing.T, sandboxID string, slotIdx int, ramMB int64) *sandbox.Sandbox {
	t.Helper()

	slot, err := network.NewSlot("test", slotIdx, network.Config{}, network.NoopEgressProxy{})
	require.NoError(t, err)

	return &sandbox.Sandbox{
		LifecycleID: "lifecycle-1",
		Metadata: &sandbox.Metadata{
			Config: sandbox.NewConfig(sandbox.Config{
				RamMB:             ramMB,
				Envd:              sandbox.EnvdMetadata{Version: "9.9.9"},
				FirecrackerConfig: fc.Config{FirecrackerVersion: "v1.14.1", KernelVersion: "vmlinux-6.1"},
			}),
			Runtime: sandboxtypes.RuntimeMetadata{SandboxID: sandboxID},
		},
		Resources: &sandbox.Resources{Slot: slot},
		Template:  admissionTestTemplate{memfile: &admissionRODevice{durable: utils.NewSetOnce[*header.Header](), waiting: make(chan struct{})}},
	}
}

// A capture the build filesystem cannot hold is refused with ResourceExhausted
// BEFORE MarkStopping: the sandbox stays live, unmarked, with no stop reason,
// and nothing is reserved for it.
func TestPause_DiskAdmissionRefusesBeforeMarkStopping(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 1024, 1*testGiB)
	sbx := diskAdmissionSandbox(t, "sbx-disk-refuse", 21, 2048)
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	_, pauseErr := s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-disk-refuse"})

	st, ok := status.FromError(pauseErr)
	require.True(t, ok)
	assert.Equal(t, codes.ResourceExhausted, st.Code())
	assert.Contains(t, st.Message(), "disk")

	_, live := s.sandboxFactory.Sandboxes.Get("sbx-disk-refuse")
	assert.True(t, live, "a refused pause must leave the sandbox live")
	assert.Equal(t, sandbox.StopReasonCrashed, sbx.GetStopReason(), "no stop reason may be set by a refusal")
	assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), "sbx-disk-refuse", "lifecycle-1"), "a refused pause must leave the sandbox unmarked")
	assert.Zero(t, s.buildDisk.reserved.Load(), "a refused pause reserves nothing")
}

// A capture that fits is admitted, proceeds into the destructive path, and
// holds its estimate reserved until its upload ends (the fake template parks
// the pause before that, so the reservation is still held here).
func TestPause_DiskAdmissionAdmitsAndReservesTheCapture(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 1024, 10*testGiB)
	sbx := diskAdmissionSandbox(t, "sbx-disk-admit", 22, 1024)
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	go func() {
		_, _ = s.Pause(context.WithoutCancel(t.Context()), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-disk-admit"})
	}()

	require.Eventually(t, func() bool {
		_, live := s.sandboxFactory.Sandboxes.Get("sbx-disk-admit")

		return !live
	}, 5*time.Second, 5*time.Millisecond, "an admitted pause must proceed to MarkStopping")
	assert.Equal(t, 1*testGiB+pauseSnapfileAllowance, s.buildDisk.reserved.Load(), "the admitted pause holds its estimate while the capture is being written")
}

// Pauses already admitted count against the free space the next one sees;
// releasing a reservation more than once releases it once.
func TestAdmitPauseDisk_CountsAdmittedPausesAndReleasesOnce(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 4*testGiB)
	first := diskAdmissionSandbox(t, "sbx-disk-first", 23, 2048)
	second := diskAdmissionSandbox(t, "sbx-disk-second", 24, 2048)

	reservation, err := s.admitPauseDisk(t.Context(), first, false)
	require.NoError(t, err)
	assert.Equal(t, 2*testGiB+pauseSnapfileAllowance, s.buildDisk.reserved.Load())

	_, err = s.admitPauseDisk(t.Context(), second, false)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err), "the first pause's reservation counts against the second")

	reservation.Release()
	reservation.Release()
	assert.Zero(t, s.buildDisk.reserved.Load(), "a reservation is released once")

	secondReservation, err := s.admitPauseDisk(t.Context(), second, false)
	require.NoError(t, err, "with the first reservation gone the second fits")
	secondReservation.Release()
}

func TestAdmitPauseDisk_NegativeHeadroomDisablesTheCheck(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, -1, 1)
	sbx := diskAdmissionSandbox(t, "sbx-disk-off", 25, 2048)

	reservation, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err)
	assert.Zero(t, s.buildDisk.reserved.Load(), "nothing is reserved when the check is off")
	reservation.Release()
}

// A filesystem-only pause writes no memory diff, so the guest's memory is not
// part of its estimate.
func TestAdmitPauseDisk_FilesystemOnlyExcludesTheMemory(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 1*testGiB)
	sbx := diskAdmissionSandbox(t, "sbx-disk-fsonly", 26, 2048)

	reservation, err := s.admitPauseDisk(t.Context(), sbx, true)
	require.NoError(t, err)
	assert.Equal(t, pauseSnapfileAllowance, s.buildDisk.reserved.Load())
	reservation.Release()
}

// A frozen capture writes neither diff: it holds the snapfile allowance on a
// disk that cannot take the packed capture, and nothing with the check off.
func TestAdmitCaptureDisk_FrozenHoldsOnlyTheSnapfileAllowance(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 1*testGiB)
	sbx := diskAdmissionSandbox(t, "sbx-disk-frozen", 36, 2048)

	_, err := s.admitCaptureDisk(t.Context(), sbx, false)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err), "the packed capture does not fit")

	reservation, err := s.admitCaptureDisk(t.Context(), sbx, true)
	require.NoError(t, err)
	assert.Equal(t, pauseSnapfileAllowance, s.buildDisk.reserved.Load())
	reservation.Release()
	assert.Zero(t, s.buildDisk.reserved.Load())

	full := diskAdmissionTestServer(t, 0, pauseSnapfileAllowance-1)
	_, err = full.admitCaptureDisk(t.Context(), sbx, true)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err), "a disk without room for the snapfile refuses it too")

	off := diskAdmissionTestServer(t, -1, 1)
	reservation, err = off.admitCaptureDisk(t.Context(), sbx, true)
	require.NoError(t, err)
	assert.Zero(t, off.buildDisk.reserved.Load(), "nothing is reserved when the check is off")
	reservation.Release()

	unreadable := diskAdmissionTestServer(t, 0, 0)
	unreadable.buildDisk.available = func() (int64, error) { return 0, errors.New("statfs: input/output error") }
	reservation, err = unreadable.admitCaptureDisk(t.Context(), sbx, true)
	require.NoError(t, err, "an unreadable free space admits the capture, as it does a pause")
	assert.Zero(t, unreadable.buildDisk.reserved.Load())
	reservation.Release()
}

// Whether template storage shares the build filesystem is asked at every
// admission: a local provider's directory appears with its first object, so a
// deployment that started before any upload is not stuck at "not sharing".
func TestAdmitPauseDisk_AsksWhetherStorageSharesTheDiskEachTime(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 10*testGiB)
	sbx := diskAdmissionSandbox(t, "sbx-disk-shared-later", 34, 1024)

	var shared atomic.Bool
	s.buildDisk.storageShares = shared.Load

	first, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err)
	assert.Equal(t, 1*testGiB+pauseSnapfileAllowance, s.buildDisk.reserved.Load(), "the directory is not there yet: one copy")
	first.Release()

	shared.Store(true)
	second, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err)
	assert.Equal(t, 2*(1*testGiB+pauseSnapfileAllowance), s.buildDisk.reserved.Load(), "the directory appeared on the build filesystem: two copies")
	second.Release()
}

// With template storage on the build filesystem the upload writes a second
// copy of everything, so the estimate doubles.
func TestAdmitPauseDisk_DoublesWhenStorageSharesTheBuildDisk(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 2*testGiB)
	sbx := diskAdmissionSandbox(t, "sbx-disk-shared", 27, 1024)

	s.buildDisk.storageShares = func() bool { return true }
	_, err := s.admitPauseDisk(t.Context(), sbx, false)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err), "two copies of 1 GiB plus the snapfile do not fit in 2 GiB")

	s.buildDisk.storageShares = func() bool { return false }
	reservation, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err, "one copy fits")
	reservation.Release()
}

// The check protects against a full disk; a filesystem it cannot read is not a
// reason to refuse, so the pause runs as it did before the check existed.
func TestAdmitPauseDisk_UnreadableFreeSpaceAdmits(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 0)
	s.buildDisk.available = func() (int64, error) { return 0, errors.New("statfs: permission denied") }
	sbx := diskAdmissionSandbox(t, "sbx-disk-unreadable", 28, 2048)

	reservation, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err)
	reservation.Release()
}

// A fold's parent blocks are held against the build filesystem while the fold
// runs, with the flag's check off, and a filesystem that cannot take them
// refuses the fold. With the flag on, its headroom stays free. An unreadable
// free space does not refuse.
func TestReserveFoldDisk(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	isShort := func(err error) bool {
		_, short := errors.AsType[*buildDiskShortError](err)

		return short
	}

	s := diskAdmissionTestServer(t, -1, 10<<20)
	release, err := s.reserveFoldDisk(ctx, 6<<20)
	require.NoError(t, err)
	_, err = s.reserveFoldDisk(ctx, 6<<20)
	require.True(t, isShort(err), "the fold in progress holds its blocks: %v", err)
	release()
	assert.Zero(t, s.buildDisk.reserved.Load())

	_, err = diskAdmissionTestServer(t, 5, 10<<20).reserveFoldDisk(ctx, 6<<20)
	require.True(t, isShort(err), "the flag's 5 MiB of headroom stay free: %v", err)

	s.buildDisk.available = func() (int64, error) { return 0, errors.New("statfs failed") }
	release, err = s.reserveFoldDisk(ctx, 100<<20)
	require.NoError(t, err)
	release()
}

type metadataTemplate struct{ template.Template }

func (metadataTemplate) Metadata() (metadata.Template, error) { return metadata.Template{}, nil }

// A pause refuses a deferred export without a reservation before it looks at the guest,
// so getting as far as the guest's state shows that the server passes one.
func TestSnapshotReservesTheFoldOfADeferredExport(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, -1, 10<<20)
	sbx := diskAdmissionSandbox(t, "sbx-fold-wired", 36, 1024)
	sbx.Template = metadataTemplate{}
	sbx.HoldPoweredOff()

	_, err := s.snapshotAndCacheSandbox(t.Context(), sbx, "build", nil, storage.ObjectOriginSnapshotTemplate, false, true, false, sandboxKeepsRunning)
	require.ErrorIs(t, err, sandbox.ErrPoweredOffKeepsNothingRunning)
}

func TestStorageSharesDisk(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	assert.True(t, storageSharesDisk(storage.Spec{Provider: storage.LocalStorageProvider, BasePath: t.TempDir()}, dir), "two directories on one filesystem share it")
	assert.False(t, storageSharesDisk(storage.Spec{Provider: storage.GCPStorageProvider, Bucket: "snapshots"}, dir), "a bucket is not on this disk")
	assert.True(t, storageSharesDisk(storage.Spec{Provider: storage.LocalStorageProvider, BasePath: filepath.Join(dir, "not", "yet", "created")}, dir), "a directory the provider has not created yet lands on its nearest existing ancestor's filesystem")
	assert.False(t, storageSharesDisk(storage.Spec{Provider: storage.LocalStorageProvider, BasePath: ""}, dir), "no path, no answer")
	assert.False(t, storageSharesDisk(storage.Spec{Provider: storage.LocalStorageProvider, BasePath: filepath.Join(dir, "missing")}, filepath.Join(dir, "missing-too")), "a build directory that cannot be read is not assumed to share")
}

// The admission asks once and uses the one answer for both the estimate and
// the second copy the reservation keeps for the upload, so the two cannot
// disagree when the answer changes between calls.
func TestAdmitPauseDisk_OneAnswerServesTheEstimateAndTheSecondCopy(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 10*testGiB)
	sbx := diskAdmissionSandbox(t, "sbx-disk-one-answer", 35, 1024)

	var asked atomic.Int32
	s.buildDisk.storageShares = func() bool { return asked.Add(1) == 1 }

	reservation, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err)
	assert.Equal(t, int32(1), asked.Load(), "asked once per admission")
	need := 2 * (1*testGiB + pauseSnapfileAllowance)
	assert.Equal(t, need, s.buildDisk.reserved.Load())
	reservation.Written()
	assert.Equal(t, need/2, s.buildDisk.reserved.Load(), "the second copy follows the same answer as the estimate")
	reservation.Release()
	assert.Zero(t, s.buildDisk.reserved.Load())
}

func TestDiskAvailableBytes(t *testing.T) {
	t.Parallel()

	available, err := diskAvailableBytes(t.TempDir())
	require.NoError(t, err)
	assert.Positive(t, available)

	_, err = diskAvailableBytes(filepath.Join(t.TempDir(), "missing"))
	require.Error(t, err)
}

// Once the capture is on disk statfs counts it, so only the upload's second
// copy, when template storage shares the filesystem, stays reserved; the
// upload's end drops that too.
func TestPauseDiskReservation_WrittenKeepsOnlyTheUploadsCopy(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 10*testGiB)
	sbx := diskAdmissionSandbox(t, "sbx-disk-written", 29, 1024)

	s.buildDisk.storageShares = func() bool { return true }
	shared, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err)
	need := 2 * (1*testGiB + pauseSnapfileAllowance)
	assert.Equal(t, need, s.buildDisk.reserved.Load())
	shared.Written()
	shared.Written()
	assert.Equal(t, need/2, s.buildDisk.reserved.Load(), "the upload's copy stays reserved once the capture is on disk")
	shared.Release()
	shared.Release()
	assert.Zero(t, s.buildDisk.reserved.Load())

	s.buildDisk.storageShares = func() bool { return false }
	remote, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err)
	remote.Written()
	assert.Zero(t, s.buildDisk.reserved.Load(), "with remote storage nothing stays reserved once the capture is on disk")
	remote.Release()
	assert.Zero(t, s.buildDisk.reserved.Load())
}

// The capture is written while the request runs, so the pause handler marks
// the reservation written as soon as the diffs resolve.
func TestReleasePauseDiskWhenWritten_WaitsForBothDiffs(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 10*testGiB)
	sbx := diskAdmissionSandbox(t, "sbx-disk-seal", 30, 1024)
	reservation, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err)
	need := 1*testGiB + pauseSnapfileAllowance

	sealed := make(chan struct{})
	copied := make(chan struct{})
	res := &snapshotResult{
		memoryExportDeferred: true,
		waitMemorySealed: func(ctx context.Context) error {
			select {
			case <-sealed:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		rootfsDiff: &build.NoDiff{},
		memoryDiff: &pathWhenReadyDiff{ready: copied},
	}
	s.releasePauseDiskWhenWritten(t.Context(), res, reservation)
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, need, s.buildDisk.reserved.Load(), "the reservation holds while the memory diff is still sealing")

	close(sealed)
	time.Sleep(20 * time.Millisecond)
	assert.Equal(t, need, s.buildDisk.reserved.Load(), "the reservation holds while the memory diff is still being copied")

	close(copied)
	require.Eventually(t, func() bool { return s.buildDisk.reserved.Load() == 0 }, 2*time.Second, time.Millisecond, "the reservation goes once both diffs are on disk")
	reservation.Release()
	assert.Zero(t, s.buildDisk.reserved.Load())
}

// pathWhenReadyDiff resolves its path once ready closes, as the memfd
// background copy does when it has finished streaming.
type pathWhenReadyDiff struct {
	build.Diff

	ready chan struct{}
}

func (d *pathWhenReadyDiff) CachePath(ctx context.Context) (string, error) {
	select {
	case <-d.ready:
		return "memfile", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// Without a memfd the export holds the raw memory diff and its dedup output on
// disk at the same time, so the estimate counts the memory twice.
func TestAdmitPauseDisk_WithoutMemfdAndWithDedupCountsTheIntermediateCopy(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 10*testGiB)
	s.featureFlags = diskAdmissionFlags(t, 0, func(td *ldtestdata.TestDataSource) {
		td.Update(td.Flag(featureflags.UseMemFdFlag.Key()).ValueForAll(ldvalue.Bool(false)))
		td.Update(td.Flag(featureflags.MemfileDiffDedupFlag.Key()).ValueForAll(ldvalue.FromJSONMarshal(map[string]any{"enabled": true})))
	})
	sbx := diskAdmissionSandbox(t, "sbx-disk-dedup", 31, 1024)

	reservation, err := s.admitPauseDisk(t.Context(), sbx, false)
	require.NoError(t, err)
	assert.Equal(t, 2*testGiB+pauseSnapfileAllowance, s.buildDisk.reserved.Load())
	reservation.Release()
}

// A capture landing on disk between an admission's free-space sample and its
// reservation would let the admission use a sample that no longer describes
// the disk; sampling and reserving happen under one lock.
func TestAdmitPauseDisk_NoReleaseLandsBetweenTheSampleAndTheReservation(t *testing.T) {
	t.Parallel()

	s := diskAdmissionTestServer(t, 0, 10*testGiB)
	first := diskAdmissionSandbox(t, "sbx-disk-order-first", 32, 1024)
	held, err := s.admitPauseDisk(t.Context(), first, false)
	require.NoError(t, err)

	sampling := make(chan struct{})
	proceed := make(chan struct{})
	var once sync.Once
	s.buildDisk.available = func() (int64, error) {
		once.Do(func() { close(sampling) })
		<-proceed

		return 10 * testGiB, nil
	}

	second := diskAdmissionSandbox(t, "sbx-disk-order-second", 33, 1024)
	admitted := make(chan struct{})
	go func() {
		defer close(admitted)
		r, err := s.admitPauseDisk(t.Context(), second, false)
		assert.NoError(t, err)
		r.Release()
	}()
	<-sampling

	written := make(chan struct{})
	go func() {
		held.Written()
		close(written)
	}()
	select {
	case <-written:
		require.Fail(t, "a capture landing on disk must wait for the admission in progress")
	case <-time.After(50 * time.Millisecond):
	}

	close(proceed)
	<-admitted
	<-written
	held.Release()
	assert.Zero(t, s.buildDisk.reserved.Load())
}

// More plugged than the sandbox recorded asking for, which happens only when the record was lost
// (for example across a rollback), is warned about and counted; the bound still covers it.
//
// A pause can only write dirty pages from boot RAM and the plugged slots, and a guest still
// growing plugs more before the freeze, so the bound is boot RAM plus the larger of what
// Firecracker reports as plugged and the requested size; when the plugged size cannot be read,
// boot RAM plus the requested size or the last plugged size read, whichever is larger, or the whole
// region when neither is known; and boot RAM alone, without asking Firecracker, for a sandbox
// without a region.
func TestAdmitPauseDisk_BoundsTheHotplugRegionByWhatIsPlugged(t *testing.T) {
	t.Parallel()

	errUnreadable := errors.New("hotplug status unreadable")
	for _, tc := range []struct {
		name        string
		region      int64
		requested   int64
		lastPlugged int64
		plugged     int64
		readErr     error
		wantMiB     int64
		wantRead    bool
		wantAbove   int64
	}{
		{name: "region with nothing plugged", region: 3072, plugged: 0, wantMiB: 2048, wantRead: true},
		{name: "region with some plugged", region: 3072, requested: 1024, plugged: 1024, wantMiB: 2048 + 1024, wantRead: true},
		{name: "region still plugging towards its request", region: 3072, requested: 3072, plugged: 1024, wantMiB: 2048 + 3072, wantRead: true},
		{name: "unreadable plugged size, nothing known", region: 3072, readErr: errUnreadable, wantMiB: 2048 + 3072, wantRead: true},
		{name: "unreadable, only a plugged size seen", region: 3072, lastPlugged: 512, readErr: errUnreadable, wantMiB: 2048 + 512, wantRead: true},
		{name: "unreadable plugged size", region: 3072, requested: 1024, readErr: errUnreadable, wantMiB: 2048 + 1024, wantRead: true},
		{name: "unreadable, a larger plugged size seen", region: 3072, requested: 1024, lastPlugged: 2048, readErr: errUnreadable, wantMiB: 2048 + 2048, wantRead: true},
		{name: "more plugged than recorded", region: 6144, requested: 0, plugged: 4096, wantMiB: 2048 + 4096, wantRead: true, wantAbove: 1},
		{name: "no region", region: 0, wantMiB: 2048},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := diskAdmissionTestServer(t, 0, 64*testGiB)
			above := &countingCounter{}
			s.pluggedAboveRequested = above
			sbx := diskAdmissionSandbox(t, "sbx-disk-hotplug", 27, 2048)
			sbx.SetMemoryHotplugMBForTest(tc.region)
			sbx.SetMemoryHotplugRequestedMBForTest(tc.requested)
			sbx.SetLastPluggedMBForTest(tc.lastPlugged)
			read := false
			sbx.SetPluggedMemoryReaderForTest(func(ctx context.Context) (int64, error) {
				read = true
				_, hasDeadline := ctx.Deadline()
				assert.True(t, hasDeadline, "the read is bounded")

				return tc.plugged, tc.readErr
			})

			reservation, err := s.admitPauseDisk(t.Context(), sbx, false)
			require.NoError(t, err)
			assert.Equal(t, pauseSnapfileAllowance+tc.wantMiB*testMiB, s.buildDisk.reserved.Load())
			assert.Equal(t, tc.wantRead, read)
			assert.Equal(t, tc.wantAbove, above.n.Load(), "more plugged than recorded is counted")
			reservation.Release()
		})
	}
}

// countingCounter counts its adds.
type countingCounter struct {
	noop.Int64Counter

	n atomic.Int64
}

func (c *countingCounter) Add(_ context.Context, incr int64, _ ...metric.AddOption) {
	c.n.Add(incr)
}
