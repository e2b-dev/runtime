//go:build linux

package rootfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd/testutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

func TestNBDExportWaitsForSandboxStopResult(t *testing.T) {
	t.Parallel()
	for _, deferred := range []bool{false, true} {
		for _, stopErr := range []error{nil, errors.New("network cleanup failed")} {
			for _, flushErr := range []error{nil, errors.New("writeback failed")} {
				synctest.Test(t, func(t *testing.T) {
					m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{}), flushErr: flushErr}
					close(m.release)
					p := newHeldNBDProvider(t, m)
					out, err := os.CreateTemp(t.TempDir(), "diff")
					require.NoError(t, err)
					defer out.Close()
					closed := make(chan struct{})
					returnStop := make(chan struct{})
					stop := func(ctx context.Context) error {
						err := p.Close(ctx)
						close(closed)
						<-returnStop

						return errors.Join(stopErr, err)
					}
					var cache *block.Cache
					exported := make(chan error, 1)
					go func() {
						var err error
						if deferred {
							cache, err = p.PrepareExportDiff(t.Context(), stop)
						} else {
							_, err = p.ExportDiff(t.Context(), out, stop)
						}
						exported <- err
					}()
					<-closed
					synctest.Wait()
					assert.Empty(t, exported, "export must join the sandbox-stop callback before returning")
					close(returnStop)
					err = <-exported
					if cache != nil {
						defer cache.Close()
					}
					if flushErr != nil {
						require.ErrorIs(t, err, flushErr)
						require.Nil(t, cache)
					} else {
						require.NoError(t, err)
					}
				})
			}
		}
	}
}

func TestNBDExportRefusesStopFailureBeforeDiskClose(t *testing.T) {
	t.Parallel()
	for _, deferred := range []bool{false, true} {
		t.Run(fmt.Sprintf("deferred=%t", deferred), func(t *testing.T) {
			t.Parallel()
			m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{})}
			close(m.release)
			p := newHeldNBDProvider(t, m)
			t.Cleanup(func() { require.NoError(t, p.Close(context.WithoutCancel(t.Context()))) })
			failure := errors.New("stop failed before disk close")
			stop := func(context.Context) error { return failure }
			if deferred {
				cache, err := p.PrepareExportDiff(t.Context(), stop)
				require.ErrorIs(t, err, failure)
				require.Nil(t, cache)
			} else {
				out, err := os.CreateTemp(t.TempDir(), "diff")
				require.NoError(t, err)
				defer out.Close()
				_, err = p.ExportDiff(t.Context(), out, stop)
				require.ErrorIs(t, err, failure)
			}
		})
	}
}

//nolint:paralleltest // Replaces the package instrument while exercising real export outcomes.
func TestNBDExportOutcomeMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })
	previous := exportOutcomeCounter
	var err error
	exportOutcomeCounter, err = provider.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs").Int64Counter("orchestrator.rootfs.export.outcomes")
	require.NoError(t, err)
	t.Cleanup(func() { exportOutcomeCounter = previous })

	for _, tc := range []struct {
		cause         string
		stopErr       error
		flushErr      error
		closeErr      error
		timeout       bool
		flushDeadline bool
	}{
		{cause: "none"},
		{cause: "stop_error", stopErr: errors.New("network cleanup failed")},
		{cause: "flush_error", flushErr: errors.New("writeback failed")},
		{cause: "detach_only", closeErr: &nbd.DetachError{Err: errors.New("detach failed")}},
		{cause: "flush_error", flushErr: errors.New("writeback failed"), closeErr: &nbd.DetachError{Err: errors.New("detach failed")}},
		{cause: "handler_join_timeout", timeout: true},
		{cause: "descriptor_flush_timeout", flushDeadline: true},
	} {
		t.Run(tc.cause, func(t *testing.T) {
			if tc.flushDeadline {
				synctest.Test(t, func(t *testing.T) {
					testNBDExportDeadlineBeforeWatchdog(t, nbd.CloseStageFlushing, errDescriptorFlushTimeout)
				})

				return
			}
			m := &heldRootfsMount{
				entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{}),
				flushErr: tc.flushErr, closeErr: tc.closeErr,
			}
			close(m.release)
			if tc.timeout {
				close(m.joinTimeout)
			}
			p := newHeldNBDProvider(t, m)
			out, err := os.CreateTemp(t.TempDir(), "diff")
			require.NoError(t, err)
			defer out.Close()
			core, logs := observer.New(zap.ErrorLevel)
			p.logger = logger.NewTracedLoggerFromCore(core)
			_, err = p.ExportDiff(t.Context(), out, func(ctx context.Context) error {
				return errors.Join(p.Close(ctx), tc.stopErr)
			})
			if tc.stopErr != nil {
				require.Equal(t, 1, logs.FilterMessage("sandbox cleanup failed during rootfs export").Len())
			}
			<-p.closed
			if tc.flushErr != nil || tc.timeout {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}

	var recorded metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &recorded))
	counts := make(map[string]int64)
	for _, scope := range recorded.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "orchestrator.rootfs.export.outcomes" {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				result, _ := point.Attributes.Value("result")
				cause, _ := point.Attributes.Value("cause")
				counts[result.AsString()+"/"+cause.AsString()] += point.Value
			}
		}
	}
	require.Equal(t, map[string]int64{
		"success/none": 1, "success/detach_only": 1, "success/stop_error": 1,
		"failure/flush_error": 2, "failure/handler_join_timeout": 1,
		"failure/descriptor_flush_timeout": 1,
	}, counts)
}

type heldRootfsMount struct {
	joinTimeout chan struct{}
	entered     chan struct{}
	release     chan struct{}
	flushErr    error
	closeErr    error
	finish      func() error
	calls       atomic.Int32
	closeStage  nbd.CloseStage
	closing     atomic.Bool
	openEntered chan context.Context
	openRelease chan struct{}
}

func (m *heldRootfsMount) HandlerJoinTimedOut() <-chan struct{} { return m.joinTimeout }

func (m *heldRootfsMount) CloseStage() nbd.CloseStage {
	if !m.closing.Load() {
		return 0
	}
	if m.closeStage != 0 {
		return m.closeStage
	}

	return nbd.CloseStageJoining
}

func (m *heldRootfsMount) Open(ctx context.Context) (uint32, error) {
	if m.openEntered != nil {
		m.openEntered <- ctx
		<-m.openRelease
	}

	return 0, ctx.Err()
}

func (m *heldRootfsMount) Flush(context.Context) error {
	return m.flushErr
}

func (m *heldRootfsMount) WriteRefusals() uint64 { return 0 }

func (m *heldRootfsMount) Writeback(context.Context) error {
	return m.flushErr
}

func (m *heldRootfsMount) Resize(context.Context, int64) error { return nil }

func (m *heldRootfsMount) DeviceSize() (int64, error) { return header.RootfsBlockSize, nil }

func (m *heldRootfsMount) Close(context.Context) error {
	m.calls.Add(1)
	m.closing.Store(true)
	defer m.closing.Store(false)
	m.entered <- struct{}{}
	<-m.release
	var err error
	if m.finish != nil {
		err = m.finish()
	}
	if m.flushErr == nil && err == nil {
		return m.closeErr
	}

	return errors.Join(nbd.ErrFlushFailed, m.flushErr, m.closeErr, err)
}

func newHeldNBDProvider(t *testing.T, m *heldRootfsMount) *NBDProvider {
	t.Helper()

	base, err := testutils.NewZeroDevice(header.RootfsBlockSize, header.RootfsBlockSize)
	require.NoError(t, err)
	p, err := NewNBDProvider(t.Context(), base, filepath.Join(t.TempDir(), "rootfs.cow"), nil, nil, logger.L())
	require.NoError(t, err)
	p.attachment.(*NBDAttachment).mnt = m
	require.NoError(t, p.Start(t.Context()))

	return p
}

func TestNBDProvider_ExportJoinsClose(t *testing.T) {
	t.Parallel()

	flushErr := errors.New("flush failed")
	closeErr := &nbd.DetachError{Err: errors.New("detach failed")}
	for _, mode := range []string{"synchronous", "deferred"} {
		for _, tc := range []struct {
			name     string
			cancel   bool
			timeout  bool
			flushErr error
			closeErr error
		}{
			{name: "success"},
			{name: "cancelled", cancel: true},
			{name: "handler_timeout", timeout: true},
			{name: "flush_failed", flushErr: flushErr},
			{name: "detach_failed", closeErr: closeErr},
			{name: "flush_and_detach_failed", flushErr: flushErr, closeErr: closeErr},
			{name: "writeback_failed_on_close", closeErr: flushErr},
			{name: "cancelled_detach_failed", cancel: true, closeErr: closeErr},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					m := &heldRootfsMount{
						entered: make(chan struct{}, 3), release: make(chan struct{}), joinTimeout: make(chan struct{}),
						flushErr: tc.flushErr, closeErr: tc.closeErr,
					}
					release := sync.OnceFunc(func() { close(m.release) })
					defer release()
					p := newHeldNBDProvider(t, m)
					pattern := bytes.Repeat([]byte{0x5a}, int(header.RootfsBlockSize))
					backingDone := make(chan error, 1)
					m.finish = func() error {
						_, err := p.disk.(*OverlayDisk).WriteAt(pattern, 0)
						backingDone <- err

						return err
					}
					out, err := os.CreateTemp(t.TempDir(), "diff")
					require.NoError(t, err)
					defer out.Close()
					closeDone := make(chan error, 1)
					stopContext := make(chan context.Context, 1)
					stop := func(ctx context.Context) error {
						stopContext <- ctx
						err := p.Close(ctx)
						closeDone <- err

						return err
					}
					var frozen *block.Cache
					var metadata *header.DiffMetadata
					exported := make(chan error, 1)
					go func() {
						var err error
						if mode == "deferred" {
							frozen, err = p.PrepareExportDiff(ctx, stop)
						} else {
							metadata, err = p.ExportDiff(ctx, out, stop)
						}
						exported <- err
					}()
					<-m.entered
					if tc.timeout {
						close(m.joinTimeout)
						synctest.Wait()
					}
					if tc.cancel {
						cancel()
					}
					synctest.Wait()
					assert.Equal(t, tc.cancel || tc.timeout, len(exported) != 0, "only an abandoned export may return before the backing call finishes")
					stopErr := (<-stopContext).Err()

					release()
					synctest.Wait()
					backingErr := <-backingDone
					<-p.closed
					err = <-exported
					closedErr := <-closeDone
					defer func() {
						if frozen != nil {
							_ = frozen.Close()
						}
					}()
					require.NoError(t, backingErr, "the last admitted write must reach the cache")
					require.NoError(t, stopErr, "teardown must survive export cancellation")
					if tc.flushErr != nil {
						require.ErrorIs(t, closedErr, tc.flushErr)
					}
					detachOnly := tc.closeErr == closeErr && tc.flushErr == nil && !tc.cancel //nolint:errorlint // This control requires the exact standalone failure, not a joined or wrapped one.
					if tc.closeErr != nil && !detachOnly {
						require.ErrorIs(t, closedErr, tc.closeErr)
					}
					if tc.timeout {
						require.ErrorIs(t, closedErr, errHandlerJoinTimeout)
					} else if tc.flushErr == nil && tc.closeErr == nil || detachOnly {
						require.NoError(t, closedErr)
					}
					if tc.cancel || tc.timeout || tc.flushErr != nil || (tc.closeErr != nil && !detachOnly) {
						if tc.timeout {
							require.ErrorIs(t, err, context.DeadlineExceeded)
						}
						if tc.cancel {
							require.ErrorIs(t, err, context.Canceled)
						}
						if tc.flushErr != nil {
							require.ErrorIs(t, err, tc.flushErr)
						}
						if tc.closeErr != nil && !tc.cancel {
							require.ErrorIs(t, err, tc.closeErr)
						}
						assert.Nil(t, frozen)
						assert.Nil(t, metadata)
					} else {
						require.NoError(t, err)
						if mode == "deferred" {
							require.NotNil(t, frozen)
							got := make([]byte, len(pattern))
							_, err = frozen.ReadAt(got, 0)
							require.NoError(t, err)
							assert.Equal(t, pattern, got)
						} else {
							require.NotNil(t, metadata)
							got, err := os.ReadFile(out.Name())
							require.NoError(t, err)
							assert.Equal(t, pattern, got)
						}
					}
					if frozen != nil {
						require.NoError(t, frozen.Close())
						frozen = nil
					}
					_, err = p.disk.(*OverlayDisk).WriteAt(pattern, 0)
					assert.ErrorAs(t, err, new(*block.CacheClosedError), "the export owner must release the mapping after the join")
				})
			})
		}
	}
}

// An exporter can be descheduled after acquiring disk custody. If both notifications
// are ready when it resumes, it must abandon and close the disk, never seal it.
func TestNBDExportDeadlineWinsAfterPhysicalClose(t *testing.T) {
	t.Parallel()
	m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{})}
	p := newHeldNBDProvider(t, m)
	require.True(t, p.custody.CompareAndSwap(diskAvailable, diskExportRequested))
	close(m.joinTimeout)
	close(m.release)
	_ = p.Close(t.Context()) // Both the join watchdog and physical completion may win the wait.
	<-p.closed
	require.ErrorIs(t, p.stopForExport(t.Context(), p.Close), context.DeadlineExceeded)
	_, err := p.disk.(*OverlayDisk).WriteAt([]byte{1}, 0)
	require.ErrorAs(t, err, new(*block.CacheClosedError))
	require.EqualValues(t, 1, m.calls.Load())
}

func TestNBDExportDeadlineBeforeJoinWatchdog(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		testNBDExportDeadlineBeforeWatchdog(t, nbd.CloseStageJoining, errHandlerJoinTimeout)
	})
}

func testNBDExportDeadlineBeforeWatchdog(t *testing.T, stage nbd.CloseStage, want error) {
	t.Helper()
	m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{}), closeStage: stage}
	release := sync.OnceFunc(func() { close(m.release) })
	defer release()
	p := newHeldNBDProvider(t, m)
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
	defer cancel()
	_, err := p.PrepareExportDiff(ctx, p.Close)
	require.ErrorIs(t, err, want)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	select {
	case <-p.closed:
		require.Fail(t, "pause released the live NBD attachment")
	default:
	}
	// Simulate the handler watchdog firing later. Cleanup still owns the disk.
	close(m.joinTimeout)
	require.ErrorIs(t, p.Close(t.Context()), errHandlerJoinTimeout)
	_, err = p.disk.(*OverlayDisk).WriteAt(make([]byte, header.RootfsBlockSize), 0)
	require.NoError(t, err)
	release()
	<-p.closed
	_, err = p.PrepareExportDiff(t.Context(), p.Close)
	require.ErrorIs(t, err, errRootfsClosed)
	_, err = p.disk.(*OverlayDisk).WriteAt(make([]byte, header.RootfsBlockSize), 0)
	require.ErrorAs(t, err, new(*block.CacheClosedError))
	require.EqualValues(t, 1, m.calls.Load())
}

//nolint:paralleltest // Measures the process-wide quarantine gauge's backing count.
func TestNBDQuarantineCountsOnlyUnfinishedAttachments(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		before := quarantinedNBDAttachments.Load()
		m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{}), closeStage: nbd.CloseStageFlushing}
		release := sync.OnceFunc(func() { close(m.release) })
		defer release()
		p := newHeldNBDProvider(t, m)
		ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
		defer cancel()
		_, err := p.PrepareExportDiff(ctx, p.Close)
		require.ErrorIs(t, err, errDescriptorFlushTimeout)
		require.Equal(t, before+1, quarantinedNBDAttachments.Load())
		close(m.joinTimeout)
		require.ErrorIs(t, p.Close(t.Context()), errHandlerJoinTimeout)
		require.Equal(t, before+1, quarantinedNBDAttachments.Load(), "the join watchdog must not count the same attachment again")
		release()
		<-p.closed
		p.quarantineNBD() // A waiter may reach the timeout branch just after physical close.
		require.Equal(t, before, quarantinedNBDAttachments.Load())
	})
}

func TestNBDCloseBeforeStartDoesNotOpenDevice(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), openEntered: make(chan context.Context, 1)}
		close(m.release)
		a := NewNBDAttachment(nil, nil, nil, logger.L())
		a.mnt = m
		closed := make(chan error, 1)
		go func() { closed <- a.Close(t.Context()) }()
		synctest.Wait()
		require.NoError(t, a.Start(t.Context()))
		require.ErrorIs(t, <-closed, context.Canceled)
		require.Empty(t, m.openEntered)
	})
}

// A backend Size call may ignore cancellation while Open is still mutating
// the mount. Do not start mount Close or unmap the backing disk until it exits.
func TestNBDCloseDuringOpenRetainsDisk(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := &heldRootfsMount{entered: make(chan struct{}, 1), release: make(chan struct{}), joinTimeout: make(chan struct{}), openEntered: make(chan context.Context, 1), openRelease: make(chan struct{})}
		releaseOpen := sync.OnceFunc(func() { close(m.openRelease) })
		defer releaseOpen()
		close(m.release)
		base, err := testutils.NewZeroDevice(header.RootfsBlockSize, header.RootfsBlockSize)
		require.NoError(t, err)
		p, err := NewNBDProvider(t.Context(), base, filepath.Join(t.TempDir(), "rootfs.cow"), nil, nil, logger.L())
		require.NoError(t, err)
		p.attachment.(*NBDAttachment).mnt = m
		started := make(chan error, 1)
		go func() { started <- p.Start(t.Context()) }()
		openCtx := <-m.openEntered
		require.ErrorIs(t, p.Close(t.Context()), errNBDOpenTimeout)
		require.ErrorIs(t, openCtx.Err(), context.Canceled)
		require.Zero(t, m.calls.Load(), "Close must not race Open")
		_, err = p.disk.(*OverlayDisk).WriteAt(make([]byte, header.RootfsBlockSize), 0)
		require.NoError(t, err)
		releaseOpen()
		require.NoError(t, <-started)
		<-p.closed
		require.ErrorIs(t, p.Close(t.Context()), context.Canceled)
		require.EqualValues(t, 1, m.calls.Load())
		_, err = p.disk.(*OverlayDisk).WriteAt(make([]byte, header.RootfsBlockSize), 0)
		require.ErrorAs(t, err, new(*block.CacheClosedError))
	})
}
