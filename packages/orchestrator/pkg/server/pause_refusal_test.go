//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	internalevents "github.com/e2b-dev/infra/packages/orchestrator/pkg/events"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/guest"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// unquiescedGuest is a profile whose guest offers no filesystem quiesce.
type unquiescedGuest struct{ guest.Profile }

func (unquiescedGuest) Name() string  { return "unquiesced" }
func (unquiescedGuest) Label() string { return "unquiesced" }

func (unquiescedGuest) Capabilities() guest.Capabilities {
	return guest.Capabilities{NoFilesystemOnlyPause: true, NoQuiesce: true}
}

// unquiescedTestSandbox is the admission test sandbox of an unquiesced guest.
func unquiescedTestSandbox(t *testing.T, sandboxID string, slotIdx int) *sandbox.Sandbox {
	t.Helper()

	sbx := admissionTestSandbox(t, sandboxID, slotIdx, utils.NewSetOnce[*header.Header]())
	sbx.Config.FirecrackerConfig.Guest = unquiescedGuest{guest.Default()}

	return sbx
}

// boundedCall bounds a call into the admission test sandbox, whose template
// parks Metadata forever: a pause that crosses MarkStopping never returns, so
// a timeout reads as "the refusal came too late".
func boundedCall(t *testing.T, call func() error) error {
	t.Helper()

	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		require.Fail(t, "the call did not return: the refusal did not come before the destructive path")

		return nil
	}
}

func pauseRefusalInfo(st *status.Status) *errdetails.ErrorInfo {
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok && info.GetDomain() == sandboxtypes.PauseRefusalDomain {
			return info
		}
	}

	return nil
}

// A filesystem-only pause of a guest without the capability is refused
// before MarkStopping: the sandbox stays live, keeps its stop reason, and can
// still be marked by a later legitimate stop.
func TestPause_UnsupportedGuestRefusesFilesystemOnlyBeforeMarkStopping(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, nil)
	sbx := unquiescedTestSandbox(t, "sbx-unquiesced-fs-pause", 21)
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

	pauseErr := boundedCall(t, func() error {
		_, err := s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-unquiesced-fs-pause", FilesystemOnly: true})

		return err
	})
	require.Error(t, pauseErr)
	st, ok := status.FromError(pauseErr)
	require.True(t, ok)
	assert.Equal(t, codes.FailedPrecondition, st.Code())
	assert.Contains(t, st.Message(), "unquiesced guest")
	info := pauseRefusalInfo(st)
	require.NotNil(t, info, "the API restores the record on this detail")
	assert.Equal(t, sandboxtypes.PauseRefusedUnsupportedReason, info.GetReason())
	assert.Equal(t, map[string]string{"guest_os": "unquiesced", "snapshot_kind": "filesystem_only"}, info.GetMetadata())

	_, live := s.sandboxFactory.Sandboxes.Get("sbx-unquiesced-fs-pause")
	assert.True(t, live, "a refused pause must leave the sandbox live")
	assert.Equal(t, sandbox.StopReasonCrashed, sbx.GetStopReason(), "no stop reason may be set by a refusal")
	assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), "sbx-unquiesced-fs-pause", "lifecycle-1"),
		"a refused pause must leave the sandbox unmarked")
}

// The API takes a sandbox off the record on this detail, so only a sandbox whose VM is
// seen to have exited gets it.
func TestPause_SaysWhetherTheSandboxEnded(t *testing.T) {
	t.Parallel()

	const sandboxID = "sbx-pause-ended"
	run := func(t *testing.T, s *Server, sbx *sandbox.Sandbox, _ *fakePauseSteps) {
		t.Helper()
		require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
	}
	for name, tt := range map[string]struct {
		prepare   func(t *testing.T, s *Server, sbx *sandbox.Sandbox, steps *fakePauseSteps)
		confirm   time.Duration
		wait      time.Duration
		code      codes.Code
		wantEnded bool
	}{
		"the node does not find it": {
			prepare: func(*testing.T, *Server, *sandbox.Sandbox, *fakePauseSteps) {},
			code:    codes.NotFound,
		},
		"the snapshot fails and the VM exits later": {
			prepare: func(t *testing.T, s *Server, sbx *sandbox.Sandbox, steps *fakePauseSteps) {
				t.Helper()
				run(t, s, sbx, steps)
				time.AfterFunc(50*time.Millisecond, func() { steps.stopped <- nil })
			},
			confirm: 20 * time.Second, wait: 20 * time.Second, code: codes.Internal, wantEnded: true,
		},
		"the snapshot fails and the stop fails": {
			prepare: func(t *testing.T, s *Server, sbx *sandbox.Sandbox, steps *fakePauseSteps) {
				t.Helper()
				run(t, s, sbx, steps)
				steps.stopped <- errors.New("the process still exists")
			},
			confirm: 20 * time.Second, wait: 20 * time.Second, code: codes.Internal,
		},
		"the snapshot fails and the stop does not end in time": {
			prepare: run,
			confirm: 20 * time.Second, wait: 100 * time.Millisecond, code: codes.Internal,
		},
		"the snapshot fails and the VM has exited, which the caller did not ask": {
			prepare: func(t *testing.T, s *Server, sbx *sandbox.Sandbox, steps *fakePauseSteps) {
				t.Helper()
				run(t, s, sbx, steps)
				steps.stopped <- nil
			},
			wait: 20 * time.Second, code: codes.Internal,
		},
		"it reboots in place": {
			prepare: func(t *testing.T, s *Server, sbx *sandbox.Sandbox, steps *fakePauseSteps) {
				t.Helper()
				run(t, s, sbx, steps)
				end, err := s.sandboxFactory.Sandboxes.BeginBootForTest(t.Context(), sbx)
				require.NoError(t, err)
				t.Cleanup(func() { _, _ = end(nil) })
				listed, err := s.List(t.Context(), &emptypb.Empty{})
				require.NoError(t, err)
				require.Empty(t, listed.GetSandboxes(), "the list does not have it meanwhile")
			},
			wait: 100 * time.Millisecond, code: codes.ResourceExhausted,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s, _ := envdProbePauseServer(t, nil)
			s.pauseReplyMargin = 30*time.Second - tt.wait
			sbx := envdProbeSandbox(t, sandboxID, 96)
			steps := &fakePauseSteps{snapshotErr: errors.New("no space"), stopped: make(chan error, 1)}
			tt.prepare(t, s, sbx, steps)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			_, err := s.pauseWith(ctx, &orchestrator.SandboxPauseRequest{SandboxId: sandboxID, BuildId: "build", ConfirmEndWithinMs: tt.confirm.Milliseconds()}, steps)
			require.Equal(t, tt.code, status.Code(err), "%v", err)
			require.NoError(t, ctx.Err(), "answered before the caller's deadline")
			assert.Equal(t, tt.wantEnded, pauseRefusalInfo(status.Convert(err)).GetReason() == sandboxtypes.PauseEndedReason)
		})
	}
}

// The API gives a pause 80 seconds on the node, and the request behind it can be answered
// for 75. In these cases the capture fails 64 seconds into the request, with 18 seconds of
// the call left and 11 for the answer.
func TestPause_ThatFailsAnswersInTheTimeOfItsCaller(t *testing.T) {
	t.Parallel()

	const callLeft, answerLeft = 18 * time.Second, 11 * time.Second
	for name, tt := range map[string]struct {
		confirm, atLeast time.Duration
		less             time.Duration
	}{
		"at once for a pause that did not ask for more": {less: answerLeft / 2},
		"in the time that a restart gave":               {confirm: time.Second, atLeast: time.Second, less: answerLeft / 2},
	} {
		for kind, persistable := range map[string]bool{"the snapshot fails": true, "the sandbox cannot be persisted": false} {
			t.Run(name+", "+kind, func(t *testing.T) {
				t.Parallel()

				s, _ := envdProbePauseServer(t, nil)
				s.sandboxKilledCounter = utils.Must(telemetry.GetCounter(noop.NewMeterProvider().Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/server"), telemetry.OrchestratorSandboxKilledCounterName))
				sbx := envdProbeSandbox(t, "sbx-slow-stop", 97)
				if !persistable {
					durable := utils.NewSetOnce[*header.Header]()
					require.NoError(t, durable.SetError(errors.New("dedup failed for good")))
					sbx = admissionTestSandbox(t, "sbx-slow-stop", 97, durable)
				}
				require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
				steps := &fakePauseSteps{snapshotErr: errors.New("no space"), stopped: make(chan error)}
				ctx, cancel := context.WithTimeout(t.Context(), callLeft)
				defer cancel()

				begun := time.Now()
				_, err := s.pauseWith(ctx, &orchestrator.SandboxPauseRequest{SandboxId: "sbx-slow-stop", BuildId: "build", ConfirmEndWithinMs: tt.confirm.Milliseconds()}, steps)
				took := time.Since(begun)
				require.Equal(t, codes.Internal, status.Code(err), "%v", err)
				assert.Nil(t, pauseRefusalInfo(status.Convert(err)))
				assert.GreaterOrEqual(t, took, tt.atLeast)
				assert.Less(t, took, tt.less)
				assert.Equal(t, int32(1), steps.stops.Load(), "the sandbox is stopped all the same")
			})
		}
	}
}

func TestPauseStopped_WaitsForWhatIsLeftOfTheCallersTime(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		capture   time.Duration
		confirmMs int64
		wantEnded bool
	}{
		"after a capture longer than the wait": {capture: 30 * time.Second, confirmMs: 40_000, wantEnded: true},
		"none is left":                         {capture: 30 * time.Second, confirmMs: 20_000},
		"more than a duration holds":           {confirmMs: math.MaxInt64, wantEnded: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s, _ := envdProbePauseServer(t, nil)
			stopped := make(chan error, 1)
			time.AfterFunc(50*time.Millisecond, func() { stopped <- nil })
			err := s.pauseStopped(t.Context(), &orchestrator.SandboxPauseRequest{ConfirmEndWithinMs: tt.confirmMs}, time.Now().Add(-tt.capture), stopped, "error snapshotting sandbox")
			require.Equal(t, codes.Internal, status.Code(err), "%v", err)
			assert.Equal(t, tt.wantEnded, pauseRefusalInfo(status.Convert(err)) != nil)
		})
	}
}

func TestPause_OfAnUnpersistableSandboxSaysThatItEnded(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		stopErr   error
		wantEnded bool
	}{
		"the VM exits":   {wantEnded: true},
		"the stop fails": {stopErr: errors.New("the process still exists")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			durable := utils.NewSetOnce[*header.Header]()
			require.NoError(t, durable.SetError(errors.New("dedup failed for good")))
			s := admissionTestServer(t, new(0))
			s.sbxEventsService = internalevents.NewEventsService(nil)
			s.sandboxKilledCounter = utils.Must(telemetry.GetCounter(noop.NewMeterProvider().Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/server"), telemetry.OrchestratorSandboxKilledCounterName))
			sbx := admissionTestSandbox(t, "sbx-unpersistable", 95, durable)
			require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
			steps := &fakePauseSteps{stopped: make(chan error, 1)}
			steps.stopped <- tt.stopErr

			_, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: "sbx-unpersistable", BuildId: "build", ConfirmEndWithinMs: time.Minute.Milliseconds()}, steps)
			require.Equal(t, codes.Internal, status.Code(err), "%v", err)
			require.ErrorContains(t, err, "cannot be persisted")
			assert.Equal(t, tt.wantEnded, pauseRefusalInfo(status.Convert(err)).GetReason() == sandboxtypes.PauseEndedReason)
		})
	}
}

// A reboot takes the sandbox while the pause waits, and a second one holds it when the
// pause reads the map. The pause must not say that the sandbox ended: the API would drop
// the record of a sandbox that comes back.
func TestPause_BetweenTwoRebootsDoesNotSayThatTheSandboxEnded(t *testing.T) {
	t.Parallel()

	const sandboxID = "sbx-two-reboots"
	durable := utils.NewSetOnce[*header.Header]()
	s := admissionTestServer(t, new(int(time.Minute/time.Millisecond)))
	sandboxes := s.sandboxFactory.Sandboxes
	lifecycles := make([]*sandbox.Sandbox, 3)
	for i := range lifecycles {
		lifecycles[i] = admissionTestSandbox(t, sandboxID, 92+i, durable)
		lifecycles[i].LifecycleID = fmt.Sprintf("lifecycle-%d", i+1)
	}
	require.NoError(t, sandboxes.MarkRunning(t.Context(), lifecycles[0]))

	paused := make(chan error, 1)
	go func() {
		_, err := s.Pause(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: sandboxID})
		paused <- err
	}()
	<-admissionWaitBegun(lifecycles[0])
	end, err := sandboxes.BeginBootForTest(t.Context(), lifecycles[0])
	require.NoError(t, err)
	_, err = end(lifecycles[1])
	require.NoError(t, err)

	// Nothing signals that the pause is past its wait. Its stack shows it waiting for
	// this lock, which it takes to claim the sandbox before it reads the map.
	s.detachedCheckpointsMu.Lock()
	hdr, err := header.NewHeader(&header.Metadata{Version: 3, BlockSize: 4096, Size: 4096}, nil)
	require.NoError(t, err)
	require.NoError(t, durable.SetValue(hdr))
	claiming := fmt.Sprintf("(*Server).registerDetachedCheckpoint(%p", s)
	stacks := make([]byte, 16<<20)
	waiting := assert.Eventually(t, func() bool {
		for stack := range strings.SplitSeq(string(stacks[:runtime.Stack(stacks, true)]), "\n\n") {
			if strings.Contains(stack, claiming) && strings.Contains(stack, "[sync.Mutex.Lock") {
				return true
			}
		}

		return false
	}, 10*time.Second, 5*time.Millisecond)
	end, bootErr := sandboxes.BeginBootForTest(t.Context(), lifecycles[1])
	s.detachedCheckpointsMu.Unlock()
	require.True(t, waiting, "the pause claims the sandbox")
	require.NoError(t, bootErr)

	err = <-paused
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
	require.ErrorContains(t, err, "is rebooting")
	assert.Nil(t, pauseRefusalInfo(status.Convert(err)), "a second reboot holds the sandbox")
	_, err = end(lifecycles[2])
	require.NoError(t, err)
	live, ok := sandboxes.Get(sandboxID)
	require.True(t, ok)
	assert.Same(t, lifecycles[2], live)
}

// The same refusal on a filesystem-only checkpoint, before admission and the
// start slot.
func TestCheckpoint_UnsupportedGuestRefusesFilesystemOnly(t *testing.T) {
	t.Parallel()

	s := admissionTestServer(t, nil)
	sbx := unquiescedTestSandbox(t, "sbx-unquiesced-fs-checkpoint", 22)
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

	cpErr := boundedCall(t, func() error {
		_, err := s.Checkpoint(t.Context(), &orchestrator.SandboxCheckpointRequest{SandboxId: "sbx-unquiesced-fs-checkpoint", FilesystemOnly: true})

		return err
	})
	require.Error(t, cpErr)
	st, ok := status.FromError(cpErr)
	require.True(t, ok)
	assert.Equal(t, codes.FailedPrecondition, st.Code())
	require.NotNil(t, pauseRefusalInfo(st))
	assert.Equal(t, sandboxtypes.PauseRefusedUnsupportedReason, pauseRefusalInfo(st).GetReason())

	_, live := s.sandboxFactory.Sandboxes.Get("sbx-unquiesced-fs-checkpoint")
	assert.True(t, live)
	assert.True(t, s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), "sbx-unquiesced-fs-checkpoint", "lifecycle-1"))
}

// The preflight refuses only a filesystem-only capture of a guest without
// the capability: a memory pause passes, and the default guest is never refused.
func TestRefuseUnsupportedFilesystemOnly(t *testing.T) {
	t.Parallel()

	unquiesced := unquiescedTestSandbox(t, "sbx-unquiesced-memory-pause", 23)
	require.NoError(t, refuseUnsupportedFilesystemOnly(unquiesced, false))
	require.Error(t, refuseUnsupportedFilesystemOnly(unquiesced, true))

	linux := admissionTestSandbox(t, "sbx-default-fs-pause", 24, utils.NewSetOnce[*header.Header]())
	require.NoError(t, refuseUnsupportedFilesystemOnly(linux, true))
	require.NoError(t, refuseUnsupportedFilesystemOnly(linux, false))
}

// A sandbox whose timeout auto-pause is to persist only the filesystem is
// refused at create for a guest without the capability, a resume included,
// with the pause refusal's detail and the create-refused detail for the
// client's fault: the sweep could never take that capture, and a memory one
// in its place would keep what the policy drops. A memory policy, a resume
// that turns auto-pause off while its snapshot keeps the kind, and the
// default guest, pass.
func TestCreate_RefusesAFilesystemOnlyAutoPauseTheGuestCannotTake(t *testing.T) {
	t.Parallel()

	profile := unquiescedGuest{guest.Default()}
	for name, config := range map[string]*orchestrator.SandboxConfig{
		"create": {SandboxId: "sbx-unquiesced-create", AutoPause: true, AutoPauseFilesystemOnly: true},
		"resume": {SandboxId: "sbx-unquiesced-resume", AutoPause: true, AutoPauseFilesystemOnly: true, Snapshot: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := autoPauseRefusal(t.Context(), profile, config)
			require.Error(t, err)
			st, ok := status.FromError(err)
			require.True(t, ok)
			assert.Equal(t, codes.InvalidArgument, st.Code())
			assert.Contains(t, st.Message(), "unquiesced guest")
			assert.Contains(t, st.Message(), config.GetSandboxId())
			info := pauseRefusalInfo(st)
			require.NotNil(t, info, "the same detail as the pause path, so the API reads the same refusal")
			assert.Equal(t, sandboxtypes.PauseRefusedUnsupportedReason, info.GetReason())
			assert.Equal(t, map[string]string{"guest_os": "unquiesced", "snapshot_kind": "filesystem_only"}, info.GetMetadata())
			refusal := createRefusalDetail(t, st)
			assert.Equal(t, st.Message(), refusal.GetMessage())
			assert.EqualValues(t, http.StatusBadRequest, refusal.GetHttpStatus(), "the policy is a field of the request")
		})
	}

	require.NoError(t, autoPauseRefusal(t.Context(), profile, &orchestrator.SandboxConfig{AutoPause: true}), "a memory auto-pause is not refused")
	require.NoError(t, autoPauseRefusal(t.Context(), profile, &orchestrator.SandboxConfig{AutoPauseFilesystemOnly: true, Snapshot: true}), "a resume with auto-pause off is not refused for the kind its snapshot kept")
	require.NoError(t, autoPauseRefusal(t.Context(), guest.Default(), &orchestrator.SandboxConfig{AutoPause: true, AutoPauseFilesystemOnly: true}), "the default guest takes the capture")
	require.NoError(t, autoPauseRefusal(t.Context(), profile, nil), "no config, no refusal")
}
