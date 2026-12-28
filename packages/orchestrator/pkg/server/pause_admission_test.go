//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	internalevents "github.com/e2b-dev/infra/packages/orchestrator/pkg/events"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	templatemocks "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/mocks"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/userfaultfd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/events"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// admissionRODevice is a minimal block.ReadonlyDevice whose durable header is
// a real SetOnce future, like the real template.Storage over build.File.
type admissionRODevice struct {
	durable *utils.SetOnce[*header.Header]
	// Closed when the pre-flight enters its grace wait, so a test can resolve
	// or cancel strictly after the wait began instead of after a sleep.
	waiting chan struct{}
	once    sync.Once
}

func (d *admissionRODevice) ReadAt(context.Context, []byte, int64) (int, error) { return 0, nil }
func (d *admissionRODevice) Slice(context.Context, int64, int64) ([]byte, error) {
	return nil, nil
}
func (d *admissionRODevice) Size(context.Context) (int64, error) { return 0, nil }
func (d *admissionRODevice) Close() error                        { return nil }
func (d *admissionRODevice) BlockSize() int64                    { return int64(header.PageSize) }
func (d *admissionRODevice) Header() *header.Header              { return nil }
func (d *admissionRODevice) SwapHeader(*header.Header)           {}

func (d *admissionRODevice) DurableHeaderNow() (*header.Header, bool) {
	select {
	case <-d.durable.Done:
		h, err := d.durable.Wait()

		return h, err == nil
	default:
		return nil, false
	}
}

func (d *admissionRODevice) DurableHeader(ctx context.Context) (*header.Header, error) {
	d.once.Do(func() { close(d.waiting) })

	return d.durable.WaitWithContext(ctx)
}

func admissionWaitBegun(sbx *sandbox.Sandbox) <-chan struct{} {
	return sbx.Template.(admissionTestTemplate).memfile.(*admissionRODevice).waiting
}

// admissionTestTemplate serves Memfile and parks Metadata forever. Parking is
// what lets the flag-off regression test observe that Pause crossed
// MarkStopping without running the teardown machinery a unit sandbox cannot
// survive; the parked goroutine dies with the test process.
type admissionTestTemplate struct {
	template.Template

	memfile block.ReadonlyDevice
}

func (t admissionTestTemplate) Memfile(context.Context) (block.ReadonlyDevice, error) {
	return t.memfile, nil
}

func (admissionTestTemplate) Rootfs(context.Context) (block.ReadonlyDevice, error) {
	return nil, errors.New("admission tests have no rootfs")
}

func (t admissionTestTemplate) Metadata() (metadata.Template, error) {
	select {}
}

func admissionFlagClient(t *testing.T, graceMs *int) *featureflags.Client {
	t.Helper()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.FilesystemOnlyCheckpointFlag.Key()).VariationForAll(false))
	if graceMs != nil {
		td.Update(td.Flag(featureflags.PauseAdmissionGraceMs.Key()).ValueForAll(ldvalue.Int(*graceMs)))
	}

	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	return ff
}

func admissionTestServer(t *testing.T, graceMs *int) *Server {
	t.Helper()

	meter := noop.NewMeterProvider().Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/server")

	return &Server{
		info:                       &service.ServiceInfo{},
		sandboxFactory:             &sandbox.Factory{Sandboxes: sandbox.NewSandboxesMap()},
		startingSandboxes:          utils.Must(utils.NewAdjustableSemaphore(1)),
		startGateWaitDuration:      utils.Must(telemetry.GetHistogram(meter, telemetry.OrchestratorSandboxStartGateWaitDurationName)),
		sandboxPauseDuration:       utils.Must(telemetry.GetHistogram(meter, telemetry.PauseDurationHistogramName)),
		sandboxCheckpointCounter:   utils.Must(telemetry.GetCounter(meter, telemetry.OrchestratorSandboxCheckpointCounterName)),
		pauseAdmissionCounter:      utils.Must(telemetry.GetCounter(meter, telemetry.OrchestratorSandboxPauseAdmissionCounterName)),
		pauseAdmissionWaitDuration: utils.Must(telemetry.GetHistogram(meter, telemetry.OrchestratorSandboxPauseAdmissionWaitDurationName)),
		featureFlags:               admissionFlagClient(t, graceMs),
		detachedCheckpoints:        map[string]*detachedCheckpoint{},
	}
}

const admissionTestTeamID = "team-1"

func admissionTestSandbox(t *testing.T, sandboxID string, slotIdx int, durable *utils.SetOnce[*header.Header]) *sandbox.Sandbox {
	t.Helper()

	slot, err := network.NewSlot("test", slotIdx, network.Config{}, network.NoopEgressProxy{})
	require.NoError(t, err)

	return &sandbox.Sandbox{
		LifecycleID: "lifecycle-1",
		Metadata: &sandbox.Metadata{
			Config: sandbox.NewConfig(sandbox.Config{
				Envd:              sandbox.EnvdMetadata{Version: "9.9.9"},
				FirecrackerConfig: fc.Config{FirecrackerVersion: "v1.14.1", KernelVersion: "vmlinux-6.1"},
			}),
			Runtime: sandboxtypes.RuntimeMetadata{SandboxID: sandboxID, TeamID: admissionTestTeamID},
		},
		Resources: &sandbox.Resources{Slot: slot},
		Template:  admissionTestTemplate{memfile: &admissionRODevice{durable: durable, waiting: make(chan struct{})}},
	}
}

// With the flag on and the parent header still deduplicating past the
// grace, Pause refuses with ResourceExhausted BEFORE MarkStopping — the
// sandbox is still fully live, unmarked, with no stop reason set.
func TestPause_AdmissionRefusesBeforeMarkStopping(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, new(40))
	sbx := admissionTestSandbox(t, "sbx-admission-refuse", 11, utils.NewSetOnce[*header.Header]())
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	start := time.Now()
	_, pauseErr := s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-admission-refuse"})
	elapsed := time.Since(start)

	require.Error(t, pauseErr)
	st, ok := status.FromError(pauseErr)
	require.True(t, ok)
	assert.Equal(t, codes.ResourceExhausted, st.Code())
	assert.GreaterOrEqual(t, elapsed, 40*time.Millisecond, "the refusal must come after the grace wait")

	// Pre-destructive: still in the live registry, no stop reason recorded,
	// and a later legitimate MarkStopping must still succeed.
	_, live := s.sandboxFactory.Sandboxes.Get("sbx-admission-refuse")
	assert.True(t, live, "a refused pause must leave the sandbox live")
	assert.Equal(t, sandbox.StopReasonCrashed, sbx.GetStopReason(), "no stop reason may be set by a refusal")
	assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), "sbx-admission-refuse", "lifecycle-1"),
		"a refused pause must leave the sandbox unmarked")
}

// The swap resolving mid-grace admits the pause, which
// then proceeds into the destructive path (MarkStopping crossed).
func TestPause_AdmissionAdmitsWhenSwapResolvesMidGrace(t *testing.T) {
	t.Parallel()

	durable := utils.NewSetOnce[*header.Header]()
	s := admissionTestServer(t, new(5000))
	sbx := admissionTestSandbox(t, "sbx-admission-midgrace", 12, durable)
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	go func() {
		<-admissionWaitBegun(sbx)
		hdr, err := header.NewHeader(&header.Metadata{Version: 3, BlockSize: 4096, Size: 4096}, nil)
		if err == nil {
			_ = durable.SetValue(hdr)
		}
	}()

	// Pause parks forever in the fake template's Metadata once admitted.
	go func() {
		_, _ = s.Pause(context.WithoutCancel(t.Context()), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-admission-midgrace"})
	}()

	require.Eventually(t, func() bool {
		_, live := s.sandboxFactory.Sandboxes.Get("sbx-admission-midgrace")

		return !live
	}, 5*time.Second, 5*time.Millisecond, "an admitted pause must proceed to MarkStopping")
	require.Eventually(t, func() bool {
		return sbx.GetStopReason() == sandbox.StopReasonPaused
	}, 2*time.Second, time.Millisecond)
}

// A Pause that read the sandbox live and then lost the marking to a
// checkpoint's reservation taken during its admission wait is refused
// retryably, as a Pause whose read missed is: the API removes the record on
// any other answer and the sandbox the checkpoint resumes is killed as an
// orphan.
func TestPause_LostTheMarkingToACheckpointIsRetryable(t *testing.T) {
	t.Parallel()

	durable := utils.NewSetOnce[*header.Header]()
	s := admissionTestServer(t, new(5000))
	sbx := admissionTestSandbox(t, "sbx-admission-lost-marking", 16, durable)
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

	go func() {
		<-admissionWaitBegun(sbx)
		_, op, ok := s.registerDetachedCheckpoint(context.WithoutCancel(t.Context()), sbx)
		if !ok {
			return
		}
		reservation, err := s.sandboxFactory.Sandboxes.MarkStoppingReserved(context.WithoutCancel(t.Context()), sbx.Runtime.SandboxID, sbx.LifecycleID)
		if err != nil {
			op.release()

			return
		}
		t.Cleanup(func() {
			op.release()
			reservation.Release()
		})
		hdr, err := header.NewHeader(&header.Metadata{Version: 3, BlockSize: 4096, Size: 4096}, nil)
		if err == nil {
			_ = durable.SetValue(hdr)
		}
	}()

	_, err := s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-admission-lost-marking"})
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.ErrorContains(t, err, "please retry")
	_, live := s.sandboxFactory.Sandboxes.Get("sbx-admission-lost-marking")
	assert.False(t, live, "the checkpoint's reservation holds the sandbox out of the live map")
}

// Flag absent (and explicitly negative) means no pre-flight — with the
// parent header still deduplicating, Pause does NOT refuse and does NOT wait;
// it proceeds straight into today's destructive order (MarkStopping, then the
// unchanged pause path).
func TestPause_FlagOffRunsTodaysOrder(t *testing.T) {
	t.Parallel()

	for name, grace := range map[string]*int{"absent": nil, "negative": new(-1)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			slotIdx := 13
			if name == "negative" {
				slotIdx = 14
			}

			s := admissionTestServer(t, grace)
			sandboxID := "sbx-admission-off-" + name
			sbx := admissionTestSandbox(t, sandboxID, slotIdx, utils.NewSetOnce[*header.Header]())
			s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

			start := time.Now()
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = s.Pause(context.WithoutCancel(t.Context()), &orchestrator.SandboxPauseRequest{SandboxId: sandboxID})
			}()

			// Today's order: MarkStopping happens promptly — no admission
			// refusal, no grace wait — then EnsurePausable passes and the
			// pause-stop reason is set, exactly the pre-flag sequence.
			require.Eventually(t, func() bool {
				_, live := s.sandboxFactory.Sandboxes.Get(sandboxID)

				return !live
			}, 2*time.Second, time.Millisecond, "flag off must reach MarkStopping without refusing")
			assert.Less(t, time.Since(start), 2*time.Second, "flag off must add no admission wait")
			require.Eventually(t, func() bool {
				return sbx.GetStopReason() == sandbox.StopReasonPaused
			}, 2*time.Second, time.Millisecond)

			select {
			case <-done:
				require.Fail(t, "pause must still be inside the unchanged snapshot path (parked in the test template), not refused")
			default:
			}
		})
	}
}

// The instant probe (grace 0) refuses through the Pause handler too — pins
// the handler gate at graceMs >= 0, not > 0.
func TestPause_AdmissionInstantProbeRefuses(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, new(0))
	sbx := admissionTestSandbox(t, "sbx-admission-instant", 17, utils.NewSetOnce[*header.Header]())
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	_, pauseErr := s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-admission-instant"})

	require.Error(t, pauseErr)
	st, ok := status.FromError(pauseErr)
	require.True(t, ok)
	assert.Equal(t, codes.ResourceExhausted, st.Code())
	_, live := s.sandboxFactory.Sandboxes.Get("sbx-admission-instant")
	assert.True(t, live)
}

// The Checkpoint handler runs the same pre-flight — a pending parent
// header refuses with ResourceExhausted, pre-destructively, on both the
// in-place and resume-fresh flows (the pre-flight sits before the split).
func TestCheckpoint_AdmissionRefusesBeforeAnyDestructiveStep(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, new(40))
	sbx := admissionTestSandbox(t, "sbx-admission-ckpt", 15, utils.NewSetOnce[*header.Header]())
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	_, ckptErr := s.Checkpoint(t.Context(), &orchestrator.SandboxCheckpointRequest{SandboxId: "sbx-admission-ckpt"})

	require.Error(t, ckptErr)
	st, ok := status.FromError(ckptErr)
	require.True(t, ok)
	assert.Equal(t, codes.ResourceExhausted, st.Code())

	_, live := s.sandboxFactory.Sandboxes.Get("sbx-admission-ckpt")
	assert.True(t, live, "a refused checkpoint must leave the sandbox live")
	assert.Equal(t, sandbox.StopReasonCrashed, sbx.GetStopReason())
	assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), "sbx-admission-ckpt", "lifecycle-1"),
		"a refused checkpoint must leave the sandbox unmarked")
}

// The retryable sentinel is scoped to admission: a canceled caller context
// mid-wait surfaces as a context status, never ResourceExhausted, and stays
// pre-destructive.
func TestPause_AdmissionCallerCancelIsNotARefusal(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, new(5000))
	sbx := admissionTestSandbox(t, "sbx-admission-cancel", 16, utils.NewSetOnce[*header.Header]())
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-admissionWaitBegun(sbx)
		assert.Equal(t, int64(1), s.info.OutstandingWork())
		cancel()
	}()

	_, pauseErr := s.Pause(ctx, &orchestrator.SandboxPauseRequest{SandboxId: "sbx-admission-cancel"})
	assert.Zero(t, s.info.OutstandingWork())

	require.Error(t, pauseErr)
	st, ok := status.FromError(pauseErr)
	require.True(t, ok)
	assert.Equal(t, codes.Canceled, st.Code())

	_, live := s.sandboxFactory.Sandboxes.Get("sbx-admission-cancel")
	assert.True(t, live)
	assert.ErrorIs(t, ctx.Err(), context.Canceled)
}

// Checkpoint carries its own copy of the gate: flag absent (and explicitly
// negative) means no pre-flight there either — with the parent header still
// deduplicating it neither refuses nor waits, and proceeds into today's
// resume-fresh order (MarkStopping, the checkpointing stop reason, then the
// unchanged snapshot path).
func TestCheckpoint_FlagOffRunsTodaysOrder(t *testing.T) {
	t.Parallel()

	for name, grace := range map[string]*int{"absent": nil, "negative": new(-1)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			slotIdx := 25
			if name == "negative" {
				slotIdx = 26
			}

			s := admissionTestServer(t, grace)
			sandboxID := "sbx-admission-ckpt-off-" + name
			sbx := admissionTestSandbox(t, sandboxID, slotIdx, utils.NewSetOnce[*header.Header]())
			s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

			start := time.Now()
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = s.Checkpoint(context.WithoutCancel(t.Context()), &orchestrator.SandboxCheckpointRequest{SandboxId: sandboxID})
			}()

			require.Eventually(t, func() bool {
				_, live := s.sandboxFactory.Sandboxes.Get(sandboxID)

				return !live
			}, 2*time.Second, time.Millisecond, "flag off must reach MarkStopping without refusing")
			assert.Less(t, time.Since(start), 2*time.Second, "flag off must add no admission wait")
			require.Eventually(t, func() bool {
				return sbx.GetStopReason() == sandbox.StopReasonCheckpointing
			}, 2*time.Second, time.Millisecond)

			select {
			case <-done:
				require.Fail(t, "checkpoint must still be inside the unchanged snapshot path (parked in the test template), not refused")
			default:
			}
		})
	}
}

// Checkpoint's copy of the caller-cancel branch: a canceled context mid-wait
// surfaces as a context status, never ResourceExhausted, pre-destructively.
func TestCheckpoint_AdmissionCallerCancelIsNotARefusal(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, new(5000))
	sbx := admissionTestSandbox(t, "sbx-admission-ckpt-cancel", 27, utils.NewSetOnce[*header.Header]())
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-admissionWaitBegun(sbx)
		assert.Equal(t, int64(1), s.info.OutstandingWork())
		cancel()
	}()

	_, ckptErr := s.Checkpoint(ctx, &orchestrator.SandboxCheckpointRequest{SandboxId: "sbx-admission-ckpt-cancel"})
	assert.Zero(t, s.info.OutstandingWork())

	require.Error(t, ckptErr)
	st, ok := status.FromError(ckptErr)
	require.True(t, ok)
	assert.Equal(t, codes.Canceled, st.Code())

	_, live := s.sandboxFactory.Sandboxes.Get("sbx-admission-ckpt-cancel")
	assert.True(t, live)
	assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), "sbx-admission-ckpt-cancel", "lifecycle-1"),
		"a canceled checkpoint must leave the sandbox unmarked")
}

// A durable future resolved with an error is permanent. Checkpoint has no
// downstream seal check to fall through to, so it refuses with
// FailedPrecondition — the code the API restores the sandbox to Running on —
// and stays pre-destructive.
func TestCheckpoint_LatchedErrorRefusesFailedPrecondition(t *testing.T) {
	t.Parallel()

	durable := utils.NewSetOnce[*header.Header]()
	require.NoError(t, durable.SetError(errors.New("dedup failed")))

	s := admissionTestServer(t, new(40))
	sbx := admissionTestSandbox(t, "sbx-admission-ckpt-latched", 28, durable)
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	// Run it detached: a checkpoint that wrongly proceeds parks in the test
	// template forever, and that must read as a failure, not a hang.
	errCh := make(chan error, 1)
	go func() {
		_, err := s.Checkpoint(context.WithoutCancel(t.Context()), &orchestrator.SandboxCheckpointRequest{SandboxId: "sbx-admission-ckpt-latched"})
		errCh <- err
	}()

	var ckptErr error
	select {
	case ckptErr = <-errCh:
	case <-time.After(2 * time.Second):
		require.Fail(t, "a latched refusal must return before any destructive step, not enter the snapshot path")
	}

	require.Error(t, ckptErr)
	st, ok := status.FromError(ckptErr)
	require.True(t, ok)
	assert.Equal(t, codes.FailedPrecondition, st.Code())
	assert.Contains(t, st.Message(), "dedup failed")

	_, live := s.sandboxFactory.Sandboxes.Get("sbx-admission-ckpt-latched")
	assert.True(t, live, "a latched refusal must leave the sandbox live")
	assert.Equal(t, sandbox.StopReasonCrashed, sbx.GetStopReason())
	assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), "sbx-admission-ckpt-latched", "lifecycle-1"),
		"a latched refusal must leave the sandbox unmarked")
}

func admissionMetricsServer(t *testing.T, graceMs int) (*Server, *sdkmetric.ManualReader) {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/server")

	return &Server{
		info:                       &service.ServiceInfo{},
		sandboxFactory:             &sandbox.Factory{Sandboxes: sandbox.NewSandboxesMap()},
		sandboxPauseDuration:       utils.Must(telemetry.GetHistogram(meter, telemetry.PauseDurationHistogramName)),
		pauseAdmissionCounter:      utils.Must(telemetry.GetCounter(meter, telemetry.OrchestratorSandboxPauseAdmissionCounterName)),
		pauseAdmissionWaitDuration: utils.Must(telemetry.GetHistogram(meter, telemetry.OrchestratorSandboxPauseAdmissionWaitDurationName)),
		featureFlags:               admissionFlagClient(t, &graceMs),
		detachedCheckpoints:        map[string]*detachedCheckpoint{},
	}, reader
}

func attrsAsMap(t *testing.T, set attribute.Set) map[string]string {
	t.Helper()

	out := map[string]string{}
	for _, kv := range set.ToSlice() {
		out[string(kv.Key)] = kv.Value.Emit()
	}

	return out
}

func admissionCounterPoints(t *testing.T, reader *sdkmetric.ManualReader) []metricdata.DataPoint[int64] {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var out []metricdata.DataPoint[int64]
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != string(telemetry.OrchestratorSandboxPauseAdmissionCounterName) {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			out = append(out, sum.DataPoints...)
		}
	}

	return out
}

func admissionWaitPoints(t *testing.T, reader *sdkmetric.ManualReader) []metricdata.HistogramDataPoint[int64] {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	var out []metricdata.HistogramDataPoint[int64]
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != string(telemetry.OrchestratorSandboxPauseAdmissionWaitDurationName) {
				continue
			}
			hist, ok := m.Data.(metricdata.Histogram[int64])
			require.True(t, ok)
			out = append(out, hist.DataPoints...)
		}
	}

	return out
}

// The admission counter carries exactly {outcome, rpc}; the wait
// histogram carries exactly {outcome} and samples only the waiting outcomes.
// Flat cardinality: no per-sandbox or per-instance labels anywhere.
func TestPauseAdmissionMetrics_RefusedPause(t *testing.T) {
	t.Parallel()

	s, reader := admissionMetricsServer(t, 30)
	synctest.Test(t, func(t *testing.T) {
		sbx := admissionTestSandbox(t, "sbx-metrics-refused", 21, utils.NewSetOnce[*header.Header]())
		s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

		_, pauseErr := s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-metrics-refused"})
		require.Error(t, pauseErr)

		points := admissionCounterPoints(t, reader)
		require.Len(t, points, 1)
		assert.EqualValues(t, 1, points[0].Value)
		assert.Equal(t, map[string]string{"outcome": "refused", "rpc": "pause", "team.id": admissionTestTeamID}, attrsAsMap(t, points[0].Attributes),
			"counter attributes must be exactly outcome+rpc+team.id")

		waits := admissionWaitPoints(t, reader)
		require.Len(t, waits, 1)
		require.EqualValues(t, 1, waits[0].Count)
		assert.Equal(t, map[string]string{"outcome": "refused", "team.id": admissionTestTeamID}, attrsAsMap(t, waits[0].Attributes),
			"wait histogram attributes must be exactly outcome+team.id")
		assert.Equal(t, int64(30), waits[0].Sum)
	})
}

func TestPauseAdmissionMetrics_RefusedCheckpoint(t *testing.T) {
	t.Parallel()

	s, reader := admissionMetricsServer(t, 0)
	sbx := admissionTestSandbox(t, "sbx-metrics-ckpt", 22, utils.NewSetOnce[*header.Header]())
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	_, ckptErr := s.Checkpoint(t.Context(), &orchestrator.SandboxCheckpointRequest{SandboxId: "sbx-metrics-ckpt"})
	require.Error(t, ckptErr)

	points := admissionCounterPoints(t, reader)
	require.Len(t, points, 1)
	assert.Equal(t, map[string]string{"outcome": "refused", "rpc": "checkpoint", "team.id": admissionTestTeamID}, attrsAsMap(t, points[0].Attributes))

	// An instant probe (grace 0) still entered the waiting outcome: recorded.
	waits := admissionWaitPoints(t, reader)
	require.Len(t, waits, 1)
	assert.Equal(t, map[string]string{"outcome": "refused", "team.id": admissionTestTeamID}, attrsAsMap(t, waits[0].Attributes))
}

// A latched checkpoint refusal records latched_error under the checkpoint
// rpc: the decision took effect, so the counter tells the truth.
func TestPauseAdmissionMetrics_LatchedCheckpoint(t *testing.T) {
	t.Parallel()

	durable := utils.NewSetOnce[*header.Header]()
	require.NoError(t, durable.SetError(errors.New("dedup failed")))

	s, reader := admissionMetricsServer(t, 0)
	sbx := admissionTestSandbox(t, "sbx-metrics-ckpt-latched", 29, durable)
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	_, ckptErr := s.Checkpoint(t.Context(), &orchestrator.SandboxCheckpointRequest{SandboxId: "sbx-metrics-ckpt-latched"})
	require.Error(t, ckptErr)

	points := admissionCounterPoints(t, reader)
	require.Len(t, points, 1)
	assert.Equal(t, map[string]string{"outcome": "latched_error", "rpc": "checkpoint", "team.id": admissionTestTeamID}, attrsAsMap(t, points[0].Attributes))
}

// A swap resolving mid-grace records ready_after_wait on
// both instruments; a ready-now admission records the counter only.
func TestPauseAdmissionMetrics_ReadyOutcomes(t *testing.T) {
	t.Parallel()

	t.Run("ready_after_wait", func(t *testing.T) {
		t.Parallel()

		durable := utils.NewSetOnce[*header.Header]()
		s, reader := admissionMetricsServer(t, 5000)
		sbx := admissionTestSandbox(t, "sbx-metrics-raw", 23, durable)
		s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

		go func() {
			<-admissionWaitBegun(sbx)
			// Ordering is guaranteed by the channel; the sleep only makes the
			// recorded wait non-zero at millisecond resolution.
			time.Sleep(10 * time.Millisecond)
			hdr, err := header.NewHeader(&header.Metadata{Version: 3, BlockSize: 4096, Size: 4096}, nil)
			if err == nil {
				_ = durable.SetValue(hdr)
			}
		}()
		go func() {
			_, _ = s.Pause(context.WithoutCancel(t.Context()), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-metrics-raw"})
		}()

		// The paused state follows completion of admission metric recording.
		require.Eventually(t, func() bool {
			return sbx.GetStopReason() == sandbox.StopReasonPaused
		}, 5*time.Second, 5*time.Millisecond)

		points := admissionCounterPoints(t, reader)
		require.Len(t, points, 1)
		assert.Equal(t, map[string]string{"outcome": "ready_after_wait", "rpc": "pause", "team.id": admissionTestTeamID}, attrsAsMap(t, points[0].Attributes))

		waits := admissionWaitPoints(t, reader)
		require.Len(t, waits, 1)
		assert.Equal(t, map[string]string{"outcome": "ready_after_wait", "team.id": admissionTestTeamID}, attrsAsMap(t, waits[0].Attributes))
		assert.Positive(t, waits[0].Sum)
	})

	t.Run("ready", func(t *testing.T) {
		t.Parallel()

		durable := utils.NewSetOnce[*header.Header]()
		hdr, err := header.NewHeader(&header.Metadata{Version: 3, BlockSize: 4096, Size: 4096}, nil)
		require.NoError(t, err)
		require.NoError(t, durable.SetValue(hdr))

		s, reader := admissionMetricsServer(t, 5000)
		sbx := admissionTestSandbox(t, "sbx-metrics-ready", 24, durable)
		s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

		go func() {
			_, _ = s.Pause(context.WithoutCancel(t.Context()), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-metrics-ready"})
		}()

		require.Eventually(t, func() bool {
			return sbx.GetStopReason() == sandbox.StopReasonPaused
		}, 5*time.Second, 5*time.Millisecond)

		points := admissionCounterPoints(t, reader)
		require.Len(t, points, 1)
		assert.Equal(t, map[string]string{"outcome": "ready", "rpc": "pause", "team.id": admissionTestTeamID}, attrsAsMap(t, points[0].Attributes))
		assert.Empty(t, admissionWaitPoints(t, reader), "a no-wait admission must not sample the wait histogram")
	})
}

// A filesystem-only checkpoint has no resume-fresh fallback: with its flag
// off it is refused with FailedPrecondition before any destructive step, so
// the API restores the sandbox to Running.
func TestCheckpoint_FilesystemOnlyRefusedWithoutItsFlag(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, nil)
	sbx := admissionTestSandbox(t, "sbx-ckpt-fs-only-off", 27, utils.NewSetOnce[*header.Header]())
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	_, ckptErr := s.Checkpoint(t.Context(), &orchestrator.SandboxCheckpointRequest{SandboxId: "sbx-ckpt-fs-only-off", FilesystemOnly: true})

	require.Error(t, ckptErr)
	st, ok := status.FromError(ckptErr)
	require.True(t, ok)
	assert.Equal(t, codes.FailedPrecondition, st.Code())

	_, live := s.sandboxFactory.Sandboxes.Get("sbx-ckpt-fs-only-off")
	assert.True(t, live, "a refused checkpoint must leave the sandbox live")
	assert.Equal(t, sandbox.StopReasonCrashed, sbx.GetStopReason(), "no stop reason may be set by a refusal")
	assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), "sbx-ckpt-fs-only-off", "lifecycle-1"),
		"the sandbox must still be markable after a refusal")
}

// The admission pre-flight waits for the parent memfile header only when a
// memory snapshot is taken. With the header still deduplicating past the
// grace, a memory checkpoint refuses retryably while a filesystem-only one
// passes admission and reaches its own flag instead; the status split is the
// proof, no clock is measured.
func TestCheckpoint_FilesystemOnlySkipsMemoryAdmission(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, new(40))
	sbx := admissionTestSandbox(t, "sbx-ckpt-fs-only-admission", 28, utils.NewSetOnce[*header.Header]())
	s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx)

	_, memErr := s.Checkpoint(t.Context(), &orchestrator.SandboxCheckpointRequest{SandboxId: "sbx-ckpt-fs-only-admission"})
	require.Error(t, memErr)
	memSt, ok := status.FromError(memErr)
	require.True(t, ok)
	require.Equal(t, codes.ResourceExhausted, memSt.Code())

	_, fsErr := s.Checkpoint(t.Context(), &orchestrator.SandboxCheckpointRequest{SandboxId: "sbx-ckpt-fs-only-admission", FilesystemOnly: true})

	require.Error(t, fsErr)
	fsSt, ok := status.FromError(fsErr)
	require.True(t, ok)
	assert.Equal(t, codes.FailedPrecondition, fsSt.Code(), "fs-only must pass admission and be refused by its own flag; the memory call's ResourceExhausted above shows the grace was live")
}

// A Pause that read the sandbox live and then lost the marking to a reboot in
// place started during its admission wait is refused retryably: the API
// removes the record on any other answer, and the reboot's successor is then
// killed as an orphan.
func TestPause_LostTheMarkingToARebootIsRetryable(t *testing.T) {
	t.Parallel()

	durable := utils.NewSetOnce[*header.Header]()
	s := admissionTestServer(t, new(5000))
	sbx := admissionTestSandbox(t, "sbx-reboot-lost-marking", 41, durable)
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

	booted := make(chan func(*sandbox.Sandbox) (string, error), 1)
	go func() {
		defer close(booted)
		<-admissionWaitBegun(sbx)
		end, err := s.sandboxFactory.Sandboxes.BeginBootForTest(context.WithoutCancel(t.Context()), sbx)
		if err == nil {
			booted <- end
		}
		hdr, err := header.NewHeader(&header.Metadata{Version: 3, BlockSize: 4096, Size: 4096}, nil)
		if err == nil {
			_ = durable.SetValue(hdr)
		}
	}()

	_, err := s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-reboot-lost-marking"})
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.ErrorContains(t, err, "rebooting, please retry")

	end, ok := <-booted
	require.True(t, ok, "the reboot took the sandbox")
	_, err = end(nil)
	require.NoError(t, err)
}

// A Pause that meets a reboot in place outlasting its wait is refused
// retryably while the boot still holds the sandbox, instead of running into
// the API's pause deadline.
func TestPause_RebootOutlastingTheWaitIsRetryable(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, nil)
	s.pauseReplyMargin = 980 * time.Millisecond
	sbx := admissionTestSandbox(t, "sbx-reboot-long", 42, utils.NewSetOnce[*header.Header]())
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
	end, err := s.sandboxFactory.Sandboxes.BeginBootForTest(t.Context(), sbx)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = end(nil) })

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()

	_, err = s.Pause(ctx, &orchestrator.SandboxPauseRequest{SandboxId: "sbx-reboot-long"})
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.ErrorContains(t, err, "rebooting, please retry")
	require.NoError(t, ctx.Err(), "answered before the caller's deadline")
	assert.True(t, s.sandboxFactory.Sandboxes.Rebooting("sbx-reboot-long"), "the boot still holds the sandbox")
}

// A Pause that lost the marking to a reboot that already finished, its
// successor live, is refused retryably so the API retries against the
// successor instead of removing the record.
func TestPause_LostTheMarkingToAFinishedRebootIsRetryable(t *testing.T) {
	t.Parallel()

	durable := utils.NewSetOnce[*header.Header]()
	s := admissionTestServer(t, new(5000))
	sbx := admissionTestSandbox(t, "sbx-reboot-finished", 44, durable)
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
	next := admissionTestSandbox(t, "sbx-reboot-finished", 45, utils.NewSetOnce[*header.Header]())
	next.LifecycleID = "lifecycle-2"

	rebooted := make(chan error, 1)
	go func() {
		<-admissionWaitBegun(sbx)
		end, err := s.sandboxFactory.Sandboxes.BeginBootForTest(context.WithoutCancel(t.Context()), sbx)
		if err == nil {
			_, err = end(next)
		}
		rebooted <- err
		hdr, err := header.NewHeader(&header.Metadata{Version: 3, BlockSize: 4096, Size: 4096}, nil)
		if err == nil {
			_ = durable.SetValue(hdr)
		}
	}()

	_, err := s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-reboot-finished"})
	require.NoError(t, <-rebooted)
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.ErrorContains(t, err, "is live again, please retry")
	require.NotNil(t, checkpointInProgressDetail(t, err), "the refusal carries the detail the API restores the record on")
	live, ok := s.sandboxFactory.Sandboxes.Get("sbx-reboot-finished")
	require.True(t, ok)
	assert.Equal(t, "lifecycle-2", live.LifecycleID, "the successor stays live")
}

// Every answer of pauseHeldElsewhere carries the checkpoint-in-progress
// detail: without it the API reads the refusal as a busy node and, with its
// restore flag off, kills the sandbox the reboot or checkpoint produced.
func TestPauseHeldElsewhere_CarriesTheRetryableDetail(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, nil)
	require.NoError(t, s.pauseHeldElsewhere("sbx-held-gone"), "a sandbox that is gone is not held")

	live := admissionTestSandbox(t, "sbx-held-live", 48, utils.NewSetOnce[*header.Header]())
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), live))
	err := s.pauseHeldElsewhere("sbx-held-live")
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.ErrorContains(t, err, "is live again, please retry")
	require.NotNil(t, checkpointInProgressDetail(t, err))

	booting := admissionTestSandbox(t, "sbx-held-booting", 49, utils.NewSetOnce[*header.Header]())
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), booting))
	end, err := s.sandboxFactory.Sandboxes.BeginBootForTest(t.Context(), booting)
	require.NoError(t, err)
	err = s.pauseHeldElsewhere("sbx-held-booting")
	assert.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.ErrorContains(t, err, "is rebooting, please retry")
	require.NotNil(t, checkpointInProgressDetail(t, err))
	_, err = end(nil)
	require.NoError(t, err)
}

// A Pause whose wait for a reboot ended too close to its deadline for a
// capture is refused retryably before it touches the successor. Fake time
// keeps the boot's end and the deadline in a fixed order.
func TestPause_RebootEndingNearTheCutoffIsRetryable(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		s := admissionTestServer(t, nil)
		s.pauseReplyMargin = 100 * time.Millisecond
		s.pauseCaptureBudget = 1500 * time.Millisecond
		sbx := admissionTestSandbox(t, "sbx-reboot-late", 46, utils.NewSetOnce[*header.Header]())
		require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
		next := admissionTestSandbox(t, "sbx-reboot-late", 47, utils.NewSetOnce[*header.Header]())
		next.LifecycleID = "lifecycle-2"
		end, err := s.sandboxFactory.Sandboxes.BeginBootForTest(t.Context(), sbx)
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		go func() {
			time.Sleep(700 * time.Millisecond)
			_, _ = end(next)
		}()

		_, err = s.Pause(ctx, &orchestrator.SandboxPauseRequest{SandboxId: "sbx-reboot-late"})
		assert.Equal(t, codes.ResourceExhausted, status.Code(err))
		require.ErrorContains(t, err, "just rebooted, please retry")
		require.NotNil(t, checkpointInProgressDetail(t, err), "the refusal carries the detail the API restores the record on")
		live, ok := s.sandboxFactory.Sandboxes.Get("sbx-reboot-late")
		require.True(t, ok, "the successor stays live, unmarked")
		assert.Equal(t, "lifecycle-2", live.LifecycleID)
	})
}

// A sandbox that still reads its checkpoint from the node it came from is
// refused retryably by Pause and Checkpoint, with the detail the API keeps
// the sandbox running on, before anything destructive.
func TestSnapshot_SourceDependentSandboxIsRetryable(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		slot     int
		code     codes.Code
		snapshot func(context.Context, *Server, string) error
	}{
		"pause": {84, codes.ResourceExhausted, func(ctx context.Context, s *Server, id string) error {
			_, err := s.Pause(ctx, &orchestrator.SandboxPauseRequest{SandboxId: id})

			return err
		}},
		"checkpoint": {85, codes.FailedPrecondition, func(ctx context.Context, s *Server, id string) error {
			_, err := s.Checkpoint(ctx, &orchestrator.SandboxCheckpointRequest{SandboxId: id})

			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s := admissionTestServer(t, nil)
			sbx := admissionTestSandbox(t, "sbx-source-dependent", tc.slot, utils.NewSetOnce[*header.Header]())
			sbx.SetNodeLocalParent(uuid.New())
			require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

			err := tc.snapshot(t.Context(), s, "sbx-source-dependent")
			assert.Equal(t, tc.code, status.Code(err))
			require.NotNil(t, checkpointInProgressDetail(t, err))
			assert.Contains(t, status.Convert(err).Message(), "is being migrated", "not the refusal of a fold that did not finish")

			_, live := s.sandboxFactory.Sandboxes.Get("sbx-source-dependent")
			assert.True(t, live, "a refused snapshot must leave the sandbox live")
			assert.Equal(t, sandbox.StopReasonCrashed, sbx.GetStopReason())
			assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), "sbx-source-dependent", "lifecycle-1"),
				"a refused snapshot must leave the sandbox unmarked")
		})
	}
}

// A fold error is permanent only when no retry can fold the parent. Every
// other one refuses the snapshot retryably, in the form each RPC's other
// refusals take, and leaves the sandbox running.
func TestSnapshot_FoldErrorAdmission(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		err       error
		permanent bool
	}{
		{"storage read failure", errors.New("read chunk: service unavailable"), false},
		{"read reset", syscall.ECONNRESET, false},
		{"fold deadline", context.DeadlineExceeded, false},
		{"page install out of memory", errors.Join(userfaultfd.ErrCopyFailed, syscall.ENOMEM), false},
		{"page handler closed before power-off recorded", userfaultfd.ErrClosed, false},
		{"full cache disk", &block.CacheBackingError{Err: &block.MemoryFaultError{}}, false},
		{"fault reading the parent", &block.MemoryFaultError{}, true},
		{"layer gone from storage", storage.ErrObjectNotExist, true},
		{"provider cannot fold", sandbox.ErrNodeLocalParentUnsupported, true},
		{"earlier seal failed", errors.Join(build.ErrDeferredSealFailed, syscall.ENOMEM), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := admissionTestServer(t, new(-1))
			const id = "sbx-fold-interrupted"
			sbx := admissionTestSandbox(t, id, 87, utils.NewSetOnce[*header.Header]())
			parent := templatemocks.NewMockTemplate(t)
			parent.EXPECT().Rootfs(mock.Anything).Return(nil, tc.err)
			sbx.Template = parent
			sbx.SetNodeLocalParent(uuid.New())()
			require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
			require.False(t, sbx.GuestPoweredOff())

			_, err := s.Checkpoint(t.Context(), &orchestrator.SandboxCheckpointRequest{SandboxId: id})
			require.Equal(t, codes.FailedPrecondition, status.Code(err))
			if tc.permanent {
				require.ErrorContains(t, err, "cannot be persisted")
				require.Nil(t, checkpointInProgressDetail(t, err))

				// Pause kills on this error as on a latched seal failure.
				refusal, err := s.foldBeforeSnapshot(t.Context(), sbx, true, "pause")
				require.NoError(t, refusal)
				require.ErrorIs(t, err, tc.err)

				return
			}
			require.NotNil(t, checkpointInProgressDetail(t, err), "the API restores a refused checkpoint on this detail")

			_, err = s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id})
			require.Equal(t, codes.ResourceExhausted, status.Code(err))
			require.NotNil(t, checkpointInProgressDetail(t, err))
			live, ok := s.sandboxFactory.Sandboxes.Get(id)
			require.True(t, ok)
			assert.Same(t, sbx, live)
		})
	}
}

// Two refusals are a snapshot's own, with or without a fold, and are never
// held against the fold's grace, here zero: a node short of disk is refused
// as the pause disk check refuses it, a bare busy-node answer for the API to
// act on, and a wait for another snapshot's fold is held like a checkpoint in
// progress.
func TestFoldRefusalsNotHeldAgainstTheGrace(t *testing.T) {
	t.Parallel()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.NodeLocalParentFoldGraceMs.Key()).ValueForAll(ldvalue.Int(0)))
	flags, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

	for name, tc := range map[string]struct {
		slot       int
		err        error
		checkpoint codes.Code
		inProgress bool
	}{
		"node short of disk":       {93, &buildDiskShortError{need: 2 << 20, available: 1 << 20}, codes.ResourceExhausted, false},
		"another snapshot folding": {94, fmt.Errorf("%w: %w", sandbox.ErrFoldInProgress, context.DeadlineExceeded), codes.FailedPrecondition, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s := admissionTestServer(t, new(-1))
			s.featureFlags = flags
			id := fmt.Sprintf("sbx-fold-unheld-%d", tc.slot)
			sbx := admissionTestSandbox(t, id, tc.slot, utils.NewSetOnce[*header.Header]())
			parent := templatemocks.NewMockTemplate(t)
			parent.EXPECT().Rootfs(mock.Anything).Return(nil, tc.err)
			sbx.Template = parent
			sbx.SetNodeLocalParent(uuid.New())()
			require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

			_, err := s.Checkpoint(t.Context(), &orchestrator.SandboxCheckpointRequest{SandboxId: id})
			require.Equal(t, tc.checkpoint, status.Code(err))
			require.Equal(t, tc.inProgress, checkpointInProgressDetail(t, err) != nil)
			require.NotContains(t, status.Convert(err).Message(), "cannot be persisted")

			_, err = s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id})
			require.Equal(t, codes.ResourceExhausted, status.Code(err))
			require.Equal(t, tc.inProgress, checkpointInProgressDetail(t, err) != nil)
			live, ok := s.sandboxFactory.Sandboxes.Get(id)
			require.True(t, ok, "the refused sandbox keeps running")
			assert.Same(t, sbx, live)
		})
	}
}

// A guest that powers off during a fold with memory is captured disk-only on
// the retry, whatever stopped the fold. A disk-only fold of a powered-off
// guest that cannot succeed is permanent like any other.
func TestFoldOfAPoweredOffGuest(t *testing.T) {
	t.Parallel()

	for _, withMemory := range []bool{true, false} {
		t.Run(fmt.Sprintf("with memory %v", withMemory), func(t *testing.T) {
			t.Parallel()

			s := admissionTestServer(t, new(-1))
			sbx := admissionTestSandbox(t, "sbx-fold-powered-off", 88, utils.NewSetOnce[*header.Header]())
			parent := templatemocks.NewMockTemplate(t)
			parent.EXPECT().Rootfs(mock.Anything).Run(func(context.Context) { sbx.HoldPoweredOff() }).Return(nil, storage.ErrObjectNotExist)
			sbx.Template = parent
			sbx.SetNodeLocalParent(uuid.New())()

			refusal, err := s.foldBeforeSnapshot(t.Context(), sbx, withMemory, "pause")
			if withMemory {
				require.NoError(t, err)
				require.NotNil(t, checkpointInProgressDetail(t, refusal), "the retry captures the disk only")

				return
			}
			require.NoError(t, refusal)
			require.ErrorIs(t, err, storage.ErrObjectNotExist)
		})
	}
}

// A migration capture folds a node-local parent before it pauses the guest,
// so a fold that fails refuses the capture with the guest still running.
func TestRetainedCaptureFoldsANodeLocalParentBeforePausing(t *testing.T) {
	t.Parallel()

	captures := map[string]func(context.Context, *Server, *sandbox.Sandbox) error{
		"retained": func(ctx context.Context, s *Server, sbx *sandbox.Sandbox) error {
			_, err := s.CaptureRetained(ctx, sbx, uuid.NewString())

			return err
		},
		"post-copy": func(ctx context.Context, s *Server, sbx *sandbox.Sandbox) error {
			_, err := s.CapturePostCopy(ctx, sbx, uuid.NewString())

			return err
		},
	}
	for name, capture := range captures {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			const id = "sbx-capture-fold"
			s := admissionTestServer(t, new(-1))
			sbx := admissionTestSandbox(t, id, 92, utils.NewSetOnce[*header.Header]())
			// Only what the fold reads: a capture that went on would ask the
			// template for more and fail the mock.
			parent := templatemocks.NewMockTemplate(t)
			parent.EXPECT().Rootfs(mock.Anything).Return(nil, storage.ErrObjectNotExist)
			sbx.Template = parent
			sbx.SetNodeLocalParent(uuid.New())()
			require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
			_, err := s.sandboxFactory.Sandboxes.BeginMigration(id, sbx.LifecycleID)
			require.NoError(t, err)

			err = capture(t.Context(), s, sbx)
			require.ErrorIs(t, err, storage.ErrObjectNotExist)
			require.ErrorIs(t, err, ErrCaptureGuestRunning)
		})
	}
}

// A fold whose retries copy nothing is refused retryably until its grace from
// the first refusal expires, and has then failed. Every retry here hangs
// until its deadline, 75 s into the API's 80 s pause, and the API asks again
// 10 s after a refusal, so the refusals are 85 s apart.
func TestFoldRefusalsEndAfterTheirGrace(t *testing.T) {
	t.Parallel()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.NodeLocalParentFoldGraceMs.Key()).ValueForAll(ldvalue.Int(int((5 * time.Minute).Milliseconds()))))
	flags, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

	synctest.Test(t, func(t *testing.T) {
		s := admissionTestServer(t, new(-1))
		s.featureFlags = flags
		sbx := admissionTestSandbox(t, "sbx-fold-grace", 89, utils.NewSetOnce[*header.Header]())
		parent := templatemocks.NewMockTemplate(t)
		parent.EXPECT().Rootfs(mock.Anything).RunAndReturn(func(ctx context.Context) (block.ReadonlyDevice, error) {
			<-ctx.Done()

			return nil, ctx.Err()
		})
		sbx.Template = parent
		sbx.SetNodeLocalParent(uuid.New())()

		pause := func() (refusal, err error) {
			ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
			defer cancel()

			return s.foldBeforeSnapshot(ctx, sbx, true, "pause")
		}
		// Refused 0, 85, 170 and 255 s after the first refusal.
		for range 4 {
			refusal, err := pause()
			require.NoError(t, err)
			require.NotNil(t, checkpointInProgressDetail(t, refusal))
			time.Sleep(10 * time.Second)
		}
		refusal, err := pause()
		require.NoError(t, refusal)
		require.ErrorIs(t, err, errFoldGraceExpired)
	})
}

// A pause whose fold cannot succeed, or made no progress for its grace, kills
// the sandbox and names the fold's own reason, not a seal failure's.
func TestPause_FoldThatEndsKillsWithItsReason(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		slot    int
		err     error
		graceMs int
		reason  string
	}{
		"cannot succeed": {90, storage.ErrObjectNotExist, -1, killReasonFoldFailed},
		"grace expired":  {91, errors.New("read chunk: service unavailable"), 0, killReasonFoldGraceExpired},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			td := ldtestdata.DataSource()
			td.Update(td.Flag(featureflags.NodeLocalParentFoldGraceMs.Key()).ValueForAll(ldvalue.Int(tc.graceMs)))
			flags, err := featureflags.NewClientWithDatasource(td)
			require.NoError(t, err)
			t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

			synctest.Test(t, func(t *testing.T) {
				s := admissionTestServer(t, new(-1))
				s.featureFlags = flags
				kills := &killRecorder{}
				s.sbxEventsService = internalevents.NewEventsService([]events.Delivery[events.SandboxEvent]{sandboxEventDeliveryFunc(kills.deliver)})
				s.sandboxKilledCounter = noop.Int64Counter{}
				const id = "sbx-fold-kill"
				sbx := admissionTestSandbox(t, id, tc.slot, utils.NewSetOnce[*header.Header]())
				// What a published kill event needs.
				sbx.Runtime.TeamID = uuid.NewString()
				sbx.Runtime.ExecutionID = "execution-1"
				sbx.MarkStoppedForTest()
				parent := templatemocks.NewMockTemplate(t)
				parent.EXPECT().Rootfs(mock.Anything).Return(nil, tc.err)
				sbx.Template = parent
				sbx.SetNodeLocalParent(uuid.New())()
				require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

				// A disk that misses writes too does not turn the end into a refusal.
				_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id}, &fakePauseSteps{diskErr: sandbox.ErrDiskWritesLost})
				synctest.Wait()

				require.Equal(t, codes.Internal, status.Code(err))
				assert.Equal(t, sandbox.StopReasonKilled, sbx.GetStopReason())
				assert.Equal(t, []string{tc.reason}, kills.killed())
			})
		})
	}
}

// A sandbox whose disk is already known to miss writes loses its guest while the
// node has no room. The refusals of a busy node would keep it for ever, so the
// loss is told before them; only a fold that failed for good comes first.
func TestPause_LostDiskWritesOfAPoweredOffGuestOnABusyNode(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		slot      int
		parentErr error
		reason    string
	}{
		"no room for the capture": {slot: 92, reason: killReasonDiskWritesLost},
		"fold did not finish":     {slot: 93, parentErr: errors.New("read chunk: service unavailable"), reason: killReasonDiskWritesLost},
		"fold failed for good":    {slot: 94, parentErr: storage.ErrObjectNotExist, reason: killReasonFoldFailed},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var available atomic.Int64
			available.Store(100 * testGiB)
			s := diskAdmissionTestServer(t, 1024, 0)
			s.buildDisk.available = func() (int64, error) { return available.Load(), nil }
			kills := &killRecorder{}
			s.sbxEventsService = internalevents.NewEventsService([]events.Delivery[events.SandboxEvent]{sandboxEventDeliveryFunc(kills.deliver)})
			s.sandboxKilledCounter = noop.Int64Counter{}
			const id = "sbx-lost-poweroff-busy"
			sbx := admissionTestSandbox(t, id, tc.slot, utils.NewSetOnce[*header.Header]())
			sbx.Runtime.TeamID = uuid.NewString()
			sbx.Runtime.ExecutionID = "execution-1"
			exit := sbx.ExitSignalForTest()
			require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

			steps := &fakePauseSteps{diskErr: sandbox.ErrDiskWritesLost}
			pause := func() error {
				_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id}, steps)

				return err
			}
			requireLostWritesRefusal(t, pause())

			available.Store(0)
			if tc.parentErr != nil {
				parent := templatemocks.NewMockTemplate(t)
				parent.EXPECT().Rootfs(mock.Anything).Return(nil, tc.parentErr)
				sbx.Template = parent
				sbx.SetNodeLocalParent(uuid.New())()
			}
			require.NoError(t, exit.SetSuccess())
			sbx.HoldPoweredOff()
			sbx.MarkStoppedForTest()

			err := pause()
			require.Equal(t, codes.Internal, status.Code(err), "%v", err)
			assert.Empty(t, status.Convert(err).Details())
			assert.Zero(t, steps.snapshots.Load())
			assert.Equal(t, sandbox.StopReasonKilled, sbx.GetStopReason())
			require.Eventually(t, func() bool { return s.info.OutstandingWork() == 0 }, 2*time.Second, time.Millisecond)
			assert.Equal(t, []string{tc.reason}, kills.killed())
		})
	}
}

// A full node names the lost writes of a running guest, not its own lack of
// room: the API ends a sandbox that stays refused only for the former. What the
// disk holds is asked when the refusal is given, since the guest may write the
// lost data again while the fold runs.
func TestPause_LostDiskWritesOnANodeShortOfDisk(t *testing.T) {
	t.Parallel()

	const shortOfDisk, stillFolding, writesLost = "short of disk", "still preparing its snapshot", "could not store every write"
	lost := sandbox.ErrDiskWritesLost
	noRoom := &buildDiskShortError{need: 2 << 20}
	for name, tc := range map[string]struct {
		slot    int
		foldErr error
		// before is what the disk answers until the fold has run.
		before, after error
		want          string
	}{
		"capture, disk whole":            {slot: 95, want: shortOfDisk},
		"capture, writes lost":           {slot: 96, before: lost, want: writesLost},
		"capture, disk check unfinished": {slot: 97, before: context.DeadlineExceeded, want: shortOfDisk},
		"fold, disk whole":               {slot: 98, foldErr: noRoom, want: shortOfDisk},
		"fold, writes lost":              {slot: 99, foldErr: noRoom, before: lost, after: lost, want: writesLost},
		"fold, writes lost meanwhile":    {slot: 100, foldErr: noRoom, after: lost, want: writesLost},
		"fold, disk repaired meanwhile":  {slot: 101, foldErr: noRoom, before: lost, want: shortOfDisk},
		"fold refused for another cause": {slot: 102, foldErr: errors.New("read chunk: service unavailable"), before: lost, after: lost, want: stillFolding},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			headroomMiB := 1024
			if tc.foldErr != nil {
				// The fold reserves its room with the pause disk check off, too.
				headroomMiB = -1
			}
			s := diskAdmissionTestServer(t, headroomMiB, 0)
			const id = "sbx-lost-full-node"
			sbx := admissionTestSandbox(t, id, tc.slot, utils.NewSetOnce[*header.Header]())
			steps := &fakePauseSteps{diskErr: tc.before}
			if tc.foldErr != nil {
				parent := templatemocks.NewMockTemplate(t)
				parent.EXPECT().Rootfs(mock.Anything).
					Run(func(context.Context) { steps.diskErr = tc.after }).
					Return(nil, tc.foldErr)
				sbx.Template = parent
				sbx.SetNodeLocalParent(uuid.New())()
			}
			require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

			_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id}, steps)
			require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
			require.ErrorContains(t, err, tc.want)
			if tc.want == writesLost {
				requireLostWritesRefusal(t, err)
			}
			_, live := s.sandboxFactory.Sandboxes.Get(id)
			assert.True(t, live)
			assert.Zero(t, steps.snapshots.Load())
		})
	}
}

// hangingDiskSteps check a disk that answers only once released, whatever
// becomes of the request that asked.
type hangingDiskSteps struct {
	*fakePauseSteps

	release chan struct{}
}

func (h *hangingDiskSteps) checkDisk(ctx context.Context, sbx *sandbox.Sandbox) error {
	err := h.fakePauseSteps.checkDisk(ctx, sbx)
	<-h.release

	return err
}

// A refusal for want of disk reaches the API before its deadline though the
// disk check hangs, also after a fold that used a part of the request's time,
// and retries do not pile up checks. The bubble fails if a check outlives the
// disk's answer.
func TestPause_ShortOfDiskIsAnsweredWhileTheDiskCheckHangs(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		slot, headroomMiB int
		foldTakes         time.Duration
	}{
		"capture": {slot: 103, headroomMiB: 1024},
		"fold":    {slot: 104, headroomMiB: -1, foldTakes: 30 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			flags := diskAdmissionFlags(t, tc.headroomMiB)
			synctest.Test(t, func(t *testing.T) {
				s := admissionTestServer(t, nil)
				s.featureFlags = flags
				s.sbxEventsService = internalevents.NewEventsService(nil)
				var available int64
				s.buildDisk = &buildDisk{
					available:     func() (int64, error) { return available, nil },
					storageShares: func() bool { return false },
				}
				const id = "sbx-hanging-check"
				sbx := admissionTestSandbox(t, id, tc.slot, utils.NewSetOnce[*header.Header]())
				sbx.Runtime.TeamID = uuid.NewString()
				if tc.foldTakes > 0 {
					parent := templatemocks.NewMockTemplate(t)
					parent.EXPECT().Rootfs(mock.Anything).
						Run(func(context.Context) { time.Sleep(tc.foldTakes) }).
						Return(nil, &buildDiskShortError{need: 2 << 20})
					sbx.Template = parent
					sbx.SetNodeLocalParent(uuid.New())()
				}
				require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
				steps := &hangingDiskSteps{fakePauseSteps: &fakePauseSteps{diskErr: sandbox.ErrDiskWritesLost}, release: make(chan struct{})}
				pause := func() (time.Duration, error) {
					ctx, cancel := context.WithTimeout(t.Context(), 80*time.Second)
					defer cancel()
					start := time.Now()
					_, err := s.pauseWith(ctx, &orchestrator.SandboxPauseRequest{SandboxId: id}, steps)

					return time.Since(start), err
				}

				for range 2 {
					took, err := pause()
					require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
					require.ErrorContains(t, err, "short of disk")
					assert.Equal(t, 80*time.Second-defaultPauseReplyMargin, took)
				}
				assert.EqualValues(t, 1, steps.diskChecks.Load())

				close(steps.release)
				synctest.Wait()
				took, err := pause()
				requireLostWritesRefusal(t, err)
				assert.Equal(t, tc.foldTakes, took)
				assert.EqualValues(t, 2, steps.diskChecks.Load())
				if tc.foldTakes > 0 {
					return
				}

				steps.diskErr = nil
				available = 100 * testGiB
				_, err = pause()
				require.NoError(t, err)
				assert.EqualValues(t, 1, steps.snapshots.Load())
			})
		})
	}
}

// A disk check may hang for good while the API retries the pause, so a refusal
// that stopped waiting for it must leave no memory held.
//
//nolint:paralleltest // counts the objects of the whole heap
func TestLossBehindDiskShort_ExpiredWaitsHoldNoMemory(t *testing.T) {
	s := admissionTestServer(t, nil)
	sbx := admissionTestSandbox(t, "sbx-expired-waits", 105, utils.NewSetOnce[*header.Header]())
	steps := &hangingDiskSteps{fakePauseSteps: &fakePauseSteps{}, release: make(chan struct{})}
	defer close(steps.release)
	expired, cancel := context.WithDeadline(t.Context(), time.Now())
	defer cancel()
	refusal := s.refuseDiskShort(t.Context(), sbx, "pause", &buildDiskShortError{need: 1})
	heapObjects := func() uint64 {
		runtime.GC() //nolint:revive // what the waits left must be all that is counted
		var m runtime.MemStats
		runtime.ReadMemStats(&m)

		return m.HeapObjects
	}
	const waits = 10_000
	refuse := func() {
		for range waits {
			require.Equal(t, refusal, s.lossBehindDiskShort(expired, steps, sbx, refusal))
		}
	}

	refuse()
	before := heapObjects()
	refuse()
	assert.Less(t, heapObjects(), before+waits/2)
	assert.EqualValues(t, 1, steps.diskChecks.Load())
}
