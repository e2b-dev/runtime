//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	internalevents "github.com/e2b-dev/infra/packages/orchestrator/pkg/events"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/events"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// errCaptureSync is a capture that fails once the guest is frozen.
var errCaptureSync = errors.New("error snapshotting sandbox: failed to sync file: input/output error")

// keepGuestServer is a server with pause-resume-on-failure on or off. graceMs
// is the admission pre-flight's wait (-1 turns it off); kills receives the
// killed events.
func keepGuestServer(t *testing.T, on bool, graceMs int, kills *killRecorder) *Server {
	t.Helper()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.PauseResumeOnFailureFlag.Key()).VariationForAll(on))
	td.Update(td.Flag(featureflags.PauseAdmissionGraceMs.Key()).ValueForAll(ldvalue.Int(graceMs)))
	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	s, _ := admissionMetricsServer(t, graceMs)
	s.featureFlags = ff
	s.sandboxKilledCounter = noop.Int64Counter{}
	var deliveries []events.Delivery[events.SandboxEvent]
	if kills != nil {
		deliveries = append(deliveries, sandboxEventDeliveryFunc(kills.deliver))
	}
	s.sbxEventsService = internalevents.NewEventsService(deliveries)

	return s
}

// keepGuestSandbox is a live sandbox with what a published event needs.
func keepGuestSandbox(t *testing.T, s *Server, sandboxID string, slotIdx int) *sandbox.Sandbox {
	t.Helper()

	sbx := envdProbeSandbox(t, sandboxID, slotIdx)
	sbx.Runtime.TeamID = uuid.NewString()
	sbx.Runtime.ExecutionID = "execution-1"
	sbx.MarkStoppedForTest()
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

	return sbx
}

// waitingSandbox is a live sandbox whose pause parks in the admission
// pre-flight until endWait, so a test can act between the pause's read of the
// sandbox and its capture.
func waitingSandbox(t *testing.T, s *Server, sandboxID string, slotIdx int) (sbx *sandbox.Sandbox, endWait func()) {
	t.Helper()

	durable := utils.NewSetOnce[*header.Header]()
	sbx = admissionTestSandbox(t, sandboxID, slotIdx, durable)
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

	return sbx, func() {
		hdr, err := header.NewHeader(&header.Metadata{Version: 3, BlockSize: 4096, Size: 4096}, nil)
		if err == nil {
			_ = durable.SetValue(hdr)
		}
	}
}

func pauseFailedGuestRunningDetail(t *testing.T, err error) *errdetails.ErrorInfo {
	t.Helper()

	st, ok := status.FromError(err)
	require.True(t, ok)
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetDomain() == sandboxtypes.PauseRefusalDomain && info.GetReason() == sandboxtypes.PauseFailedGuestRunningReason {
			return info
		}
	}

	return nil
}

// Flag off: a capture that fails stops the sandbox.
func TestPause_ResumeOnFailureOffStopsOnAFailedCapture(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-off"
	s := keepGuestServer(t, false, -1, nil)
	sbx := keepGuestSandbox(t, s, id, 51)

	steps := &fakePauseSteps{err: errCaptureSync}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)

	require.Equal(t, codes.Internal, status.Code(err))
	assert.False(t, steps.keepGuest.Load())
	assert.EqualValues(t, 1, steps.stops.Load())
	_, live := s.sandboxFactory.Sandboxes.Get(id)
	assert.False(t, live)
	assert.Equal(t, sandbox.StopReasonPaused, sbx.GetStopReason())
}

// Flag on: a capture that fails leaves the sandbox as it was, and the answer
// is the retryable code with the detail that names this failure.
func TestPause_ResumeOnFailureLeavesTheSandboxAsItWas(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-failed"
	s := keepGuestServer(t, true, -1, nil)
	sbx := keepGuestSandbox(t, s, id, 52)

	steps := &fakePauseSteps{err: errCaptureSync}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)

	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	assert.NotNil(t, pauseFailedGuestRunningDetail(t, err))
	assert.Nil(t, checkpointInProgressDetail(t, err))
	assert.Contains(t, status.Convert(err).Message(), "input/output error", "the cause is named")
	assert.True(t, steps.keepGuest.Load())
	assert.EqualValues(t, 1, steps.snapshots.Load())
	assert.EqualValues(t, 0, steps.uploads.Load())
	assert.EqualValues(t, 0, steps.stops.Load())
	got, live := s.sandboxFactory.Sandboxes.Get(id)
	require.True(t, live)
	assert.Same(t, sbx, got)
	assert.Equal(t, sandbox.StopReasonCrashed, sbx.GetStopReason(), "no stop reason on a sandbox that runs on")
	assert.False(t, sbx.CheckpointInFlight(), "the marker is released")
	require.NoError(t, sbx.RunUpdate(func() error { return nil }), "updates are still admitted")
	assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), id, "lifecycle-1"), "a later pause or kill can take it")
}

// Flag on: a capture that succeeds ends as a pause does, but the sandbox is
// marked stopping only afterwards.
func TestPause_ResumeOnFailureMarksStoppingOnlyOnceCaptured(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-captured"
	s := keepGuestServer(t, true, -1, nil)
	sbx := keepGuestSandbox(t, s, id, 53)

	var liveDuring, markerDuring bool
	var reasonDuring sandbox.StopReason
	steps := &fakePauseSteps{}
	steps.during = func() {
		_, liveDuring = s.sandboxFactory.Sandboxes.Get(id)
		markerDuring = sbx.CheckpointInFlight()
		reasonDuring = sbx.GetStopReason()
	}
	resp, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)

	require.NoError(t, err)
	assert.Equal(t, "build-1", resp.GetSchedulingMetadata().GetBuildId())
	assert.True(t, steps.keepGuest.Load())
	assert.True(t, liveDuring, "live during the capture")
	assert.True(t, markerDuring, "under the checkpoint marker during the capture")
	assert.Equal(t, sandbox.StopReasonCrashed, reasonDuring, "no stop reason during the capture")
	_, live := s.sandboxFactory.Sandboxes.Get(id)
	assert.False(t, live)
	assert.Equal(t, sandbox.StopReasonPaused, sbx.GetStopReason())
	assert.EqualValues(t, 1, steps.uploads.Load())
	assert.EqualValues(t, 1, steps.stops.Load())
	assert.False(t, sbx.CheckpointInFlight(), "the marker is released")
}

// A guest that could not be resumed was torn down inside Sandbox.Pause: the
// answer is Internal, with the killed event.
func TestPause_ResumeOnFailureLostGuestIsKilled(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-lost"
	kills := &killRecorder{}
	s := keepGuestServer(t, true, -1, kills)
	keepGuestSandbox(t, s, id, 54)

	steps := &fakePauseSteps{err: fmt.Errorf("error snapshotting sandbox: %w", errors.Join(sandbox.ErrSandboxLost, errors.New("resume: vm did not answer")))}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)

	require.Equal(t, codes.Internal, status.Code(err))
	assert.Nil(t, pauseFailedGuestRunningDetail(t, err))
	assert.EqualValues(t, 0, steps.stops.Load(), "Sandbox.Pause already tore it down")
	require.Eventually(t, func() bool { return len(kills.killed()) == 1 }, 2*time.Second, time.Millisecond)
	assert.Equal(t, []string{killReasonResumeFailed}, kills.killed())
}

// A capture that was taken but not kept leaves the guest paused: the sandbox
// stops.
func TestPause_ResumeOnFailureCaptureNotKeptStopsTheSandbox(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-not-kept"
	s := keepGuestServer(t, true, -1, nil)
	sbx := keepGuestSandbox(t, s, id, 55)

	steps := &fakePauseSteps{err: errors.Join(errRetainedPaused, errors.New("register upload: already registered"))}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)

	require.Equal(t, codes.Internal, status.Code(err))
	assert.EqualValues(t, 1, steps.stops.Load())
	_, live := s.sandboxFactory.Sandboxes.Get(id)
	assert.False(t, live)
	assert.Equal(t, sandbox.StopReasonPaused, sbx.GetStopReason())
}

// A sandbox that can never be persisted again after a failed capture is
// killed with its cause, unless a kill took it meanwhile.
func TestPause_ResumeOnFailureUnpersistableSandboxIsKilled(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		slotIdx     int
		killedFirst bool
	}{
		"killed by the pause":       {slotIdx: 66},
		"taken by a kill meanwhile": {slotIdx: 67, killedFirst: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			id := fmt.Sprintf("sbx-keep-guest-unpersistable-%d", tc.slotIdx)
			kills := &killRecorder{}
			s := keepGuestServer(t, true, -1, kills)
			sbx := keepGuestSandbox(t, s, id, tc.slotIdx)

			steps := &fakePauseSteps{err: errCaptureSync}
			steps.during = func() {
				sbx.FailRootfsSealForTest(errors.New("seal failed"))
				if tc.killedFirst {
					s.sandboxFactory.Sandboxes.MarkStopping(context.WithoutCancel(t.Context()), id, "lifecycle-1")
				}
			}
			_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)

			require.Equal(t, codes.Internal, status.Code(err))
			require.ErrorContains(t, err, "cannot be persisted")
			_, live := s.sandboxFactory.Sandboxes.Get(id)
			assert.False(t, live)
			if tc.killedFirst {
				assert.EqualValues(t, 0, steps.stops.Load(), "the kill that took it stops it")
				assert.Empty(t, kills.killed(), "the kill that took it publishes its end")

				return
			}
			assert.EqualValues(t, 1, steps.stops.Load())
			assert.Equal(t, sandbox.StopReasonKilled, sbx.GetStopReason())
			require.Eventually(t, func() bool { return len(kills.killed()) == 1 }, 2*time.Second, time.Millisecond)
			assert.Equal(t, []string{killReasonSealFailed}, kills.killed())
		})
	}
}

// A filesystem-only pause is not affected by the flag.
func TestPause_ResumeOnFailureDoesNotApplyToAFilesystemOnlyPause(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-fs-only"
	s := keepGuestServer(t, true, -1, nil)
	keepGuestSandbox(t, s, id, 56)

	steps := &fakePauseSteps{err: errCaptureSync}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1", FilesystemOnly: true}, steps)

	require.Equal(t, codes.Internal, status.Code(err))
	assert.True(t, steps.filesystemOnly.Load())
	assert.False(t, steps.keepGuest.Load())
	assert.EqualValues(t, 1, steps.stops.Load())
	_, live := s.sandboxFactory.Sandboxes.Get(id)
	assert.False(t, live)
}

// A pause that finds the checkpoint marker held captures nothing and is
// refused retryably; the marker stays with its holder.
func TestPause_ResumeOnFailureRefusesWhileTheMarkerIsHeld(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-held"
	s := keepGuestServer(t, true, -1, nil)
	sbx := keepGuestSandbox(t, s, id, 57)
	require.True(t, sbx.BeginCheckpoint())

	steps := &fakePauseSteps{}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)

	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	assert.NotNil(t, checkpointInProgressDetail(t, err))
	assert.EqualValues(t, 0, steps.snapshots.Load())
	assert.EqualValues(t, 0, steps.stops.Load())
	_, live := s.sandboxFactory.Sandboxes.Get(id)
	assert.True(t, live)
	assert.True(t, sbx.CheckpointInFlight(), "the marker is its holder's to release")
}

// A migration that began during the pause's admission wait holds the marker:
// the refusal names the migration.
func TestPause_ResumeOnFailureRefusesASandboxBeingMigrated(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-migrating"
	s := keepGuestServer(t, true, 5000, nil)
	sbx, endWait := waitingSandbox(t, s, id, 64)

	began := make(chan error, 1)
	go func() {
		<-admissionWaitBegun(sbx)
		_, err := s.sandboxFactory.Sandboxes.BeginMigration(id, "lifecycle-1")
		began <- err
		endWait()
	}()

	steps := &fakePauseSteps{}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)
	require.NoError(t, <-began)

	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.ErrorContains(t, err, "is being migrated, please retry")
	assert.NotNil(t, checkpointInProgressDetail(t, err))
	assert.EqualValues(t, 0, steps.snapshots.Load())
	_, live := s.sandboxFactory.Sandboxes.Get(id)
	assert.True(t, live)
}

// A guest that powered off after the pause read it is refused as the envd
// probe refuses it, so the next pause captures its disk.
func TestPause_ResumeOnFailureGuestPoweredOffDuringTheCaptureIsRefused(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-powered-off"
	s := keepGuestServer(t, true, -1, nil)
	sbx := keepGuestSandbox(t, s, id, 58)

	steps := &fakePauseSteps{err: fmt.Errorf("error snapshotting sandbox: %w", sandbox.ErrPoweredOffKeepsNothingRunning)}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)

	requireEnvdUnresponsive(t, err)
	assert.EqualValues(t, 0, steps.stops.Load())
	_, live := s.sandboxFactory.Sandboxes.Get(id)
	assert.True(t, live)
	assert.Equal(t, sandbox.StopReasonCrashed, sbx.GetStopReason())
}

// A sandbox that a reboot in place replaced during the pause's admission wait
// is not captured: the pause is refused retryably and the successor stays live.
func TestPause_ResumeOnFailureSandboxReplacedBeforeTheCaptureIsRetryable(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-replaced"
	kills := &killRecorder{}
	s := keepGuestServer(t, true, 5000, kills)
	sbx, endWait := waitingSandbox(t, s, id, 59)
	next := admissionTestSandbox(t, id, 60, utils.NewSetOnce[*header.Header]())
	next.LifecycleID = "lifecycle-2"

	rebooted := make(chan error, 1)
	go func() {
		<-admissionWaitBegun(sbx)
		end, err := s.sandboxFactory.Sandboxes.BeginBootForTest(context.WithoutCancel(t.Context()), sbx)
		if err == nil {
			_, err = end(next)
		}
		rebooted <- err
		endWait()
	}()

	steps := &fakePauseSteps{}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)
	require.NoError(t, <-rebooted)

	require.Equal(t, codes.ResourceExhausted, status.Code(err))
	require.ErrorContains(t, err, "is live again, please retry")
	assert.NotNil(t, checkpointInProgressDetail(t, err))
	assert.EqualValues(t, 0, steps.snapshots.Load())
	assert.EqualValues(t, 0, steps.stops.Load())
	assert.Empty(t, kills.killed())
	assert.False(t, sbx.CheckpointInFlight(), "the marker is released")
	live, ok := s.sandboxFactory.Sandboxes.Get(id)
	require.True(t, ok)
	assert.Equal(t, "lifecycle-2", live.LifecycleID)
}

// A sandbox that a kill took during the pause's admission wait is not
// captured, and its end is left to that kill.
func TestPause_ResumeOnFailureSandboxGoneBeforeTheCaptureIsNotCaptured(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-gone"
	kills := &killRecorder{}
	s := keepGuestServer(t, true, 5000, kills)
	sbx, endWait := waitingSandbox(t, s, id, 63)

	taken := make(chan bool, 1)
	go func() {
		<-admissionWaitBegun(sbx)
		taken <- s.sandboxFactory.Sandboxes.MarkStopping(context.WithoutCancel(t.Context()), id, "lifecycle-1")
		endWait()
	}()

	steps := &fakePauseSteps{}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)
	require.True(t, <-taken)

	require.Equal(t, codes.Internal, status.Code(err))
	require.ErrorContains(t, err, "failed to pause sandbox")
	assert.EqualValues(t, 0, steps.snapshots.Load())
	assert.EqualValues(t, 0, steps.stops.Load())
	assert.Empty(t, kills.killed())
	assert.False(t, sbx.CheckpointInFlight(), "the marker is released")
}

// A kill that takes the sandbox during the capture wins: nothing is uploaded.
func TestPause_ResumeOnFailureKilledDuringTheCaptureUploadsNothing(t *testing.T) {
	t.Parallel()

	const id = "sbx-keep-guest-killed-meanwhile"
	kills := &killRecorder{}
	s := keepGuestServer(t, true, -1, kills)
	sbx := keepGuestSandbox(t, s, id, 65)

	var taken bool
	steps := &fakePauseSteps{}
	steps.during = func() {
		taken = s.sandboxFactory.Sandboxes.MarkStopping(context.WithoutCancel(t.Context()), id, "lifecycle-1")
	}
	_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: "build-1"}, steps)
	require.True(t, taken)

	require.Equal(t, codes.Internal, status.Code(err))
	assert.Nil(t, pauseFailedGuestRunningDetail(t, err))
	assert.EqualValues(t, 0, steps.uploads.Load())
	assert.Empty(t, kills.killed())
	assert.NotEqual(t, sandbox.StopReasonPaused, sbx.GetStopReason())
	assert.False(t, sbx.CheckpointInFlight(), "the marker is released")
}
