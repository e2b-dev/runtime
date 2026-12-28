//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	internalevents "github.com/e2b-dev/infra/packages/orchestrator/pkg/events"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/proxy"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/events"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
)

// heldPauseSteps hold the snapshot until the test releases it.
type heldPauseSteps struct {
	fakePauseSteps

	entered chan struct{}
	release chan struct{}
}

func (h *heldPauseSteps) snapshot(ctx context.Context, sbx *sandbox.Sandbox, in *orchestrator.SandboxPauseRequest, filesystemOnly, deferRootfsExport, envdUnresponsive bool) (*snapshotResult, error) {
	close(h.entered)
	<-h.release

	return h.fakePauseSteps.snapshot(ctx, sbx, in, filesystemOnly, deferRootfsExport, envdUnresponsive)
}

type heldPause struct {
	s     *Server
	sbx   *sandbox.Sandbox
	steps *heldPauseSteps
	kills *killRecorder
	done  chan error
}

// newHeldPause returns a live sandbox and a pause of it that did not start.
func newHeldPause(t *testing.T, sandboxID string, slot int, snapshotErr error) *heldPause {
	t.Helper()

	s, _ := envdProbePauseServer(t, new(envdAnsweringProbeMs))
	s.sandboxKilledCounter = metricnoop.Int64Counter{}
	kills := &killRecorder{}
	s.sbxEventsService = internalevents.NewEventsService([]events.Delivery[events.SandboxEvent]{sandboxEventDeliveryFunc(kills.deliver)})
	sbx := envdProbeSandbox(t, sandboxID, slot)
	sbx.Runtime.TeamID, sbx.Runtime.ExecutionID = uuid.NewString(), "execution-1"
	registerEnvd(t, sbx, &envdAnswer{status: http.StatusNoContent})
	require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))

	return &heldPause{
		s: s, sbx: sbx, kills: kills, done: make(chan error, 1),
		steps: &heldPauseSteps{
			fakePauseSteps: fakePauseSteps{snapshotErr: snapshotErr},
			entered:        make(chan struct{}),
			release:        make(chan struct{}),
		},
	}
}

// start returns with the sandbox out of the live map and its snapshot held.
// The snapshot ends with the error the pause was made with.
func (p *heldPause) start(t *testing.T) {
	t.Helper()

	go func() {
		_, err := p.s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: p.sbx.Runtime.SandboxID}, p.steps)
		p.done <- err
	}()
	<-p.steps.entered
	require.False(t, p.live())
}

func startHeldPause(t *testing.T, sandboxID string, slot int, snapshotErr error) *heldPause {
	t.Helper()

	p := newHeldPause(t, sandboxID, slot, snapshotErr)
	p.start(t)

	return p
}

func (p *heldPause) live() bool {
	_, live := p.s.sandboxFactory.Sandboxes.Get(p.sbx.Runtime.SandboxID)

	return live
}

func (p *heldPause) delete(ctx context.Context) error {
	_, err := p.s.Delete(ctx, &orchestrator.SandboxDeleteRequest{SandboxId: p.sbx.Runtime.SandboxID, KillReason: new("test-kill")})

	return err
}

func (p *heldPause) requireKilledOnce(t *testing.T, pauseErr error) {
	t.Helper()

	require.Equal(t, codes.Internal, status.Code(pauseErr), "%v", pauseErr)
	assert.Empty(t, status.Convert(pauseErr).Details(), "nothing tells the API to keep the sandbox")
	assert.False(t, p.live(), "a deleted sandbox is not live again")
	assert.EqualValues(t, 1, p.steps.stops.Load())
	assert.Equal(t, sandbox.StopReasonKilled, p.sbx.GetStopReason())
	require.Eventually(t, func() bool { return p.s.info.OutstandingWork() == 0 }, 5*time.Second, time.Millisecond)
	assert.Equal(t, []string{"test-kill"}, p.kills.killed())
	assert.Nil(t, p.s.detachedCheckpointFor(p.sbx.Runtime.SandboxID))
}

// A Delete during a pause that would give the sandbox back is that sandbox's
// end: it never answers that the sandbox is gone and then sees it return.
func TestPause_DeleteDuringALateRefusal(t *testing.T) {
	t.Parallel()

	t.Run("the delete waits for the pause", func(t *testing.T) {
		t.Parallel()

		p := startHeldPause(t, "sbx-pause-delete-waits", 60, sandbox.ErrDiskWritesLost)
		deleted := make(chan error, 1)
		go func() { deleted <- p.delete(t.Context()) }()
		op := p.s.detachedCheckpointFor(p.sbx.Runtime.SandboxID)
		require.NotNil(t, op)
		require.Eventually(t, func() bool { return op.cause() != nil }, 5*time.Second, time.Millisecond)
		require.Empty(t, deleted, "the delete does not answer while the pause holds the sandbox")

		close(p.steps.release)
		require.NoError(t, <-deleted)
		p.requireKilledOnce(t, <-p.done)
	})

	t.Run("the delete stops waiting first", func(t *testing.T) {
		t.Parallel()

		p := startHeldPause(t, "sbx-pause-delete-expires", 61, sandbox.ErrDiskWritesLost)
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		require.NoError(t, p.delete(ctx))

		close(p.steps.release)
		p.requireKilledOnce(t, <-p.done)
	})
}

// A pause that succeeds under a waiting Delete ends the sandbox as paused.
func TestPause_DeleteDuringASuccessfulPause(t *testing.T) {
	t.Parallel()

	p := startHeldPause(t, "sbx-pause-delete-success", 62, nil)
	deleted := make(chan error, 1)
	go func() { deleted <- p.delete(t.Context()) }()
	op := p.s.detachedCheckpointFor(p.sbx.Runtime.SandboxID)
	require.NotNil(t, op, "the pause claims the sandbox")
	require.Eventually(t, func() bool { return op.cause() != nil }, 5*time.Second, time.Millisecond)

	close(p.steps.release)
	require.NoError(t, <-p.done)
	require.Equal(t, codes.NotFound, status.Code(<-deleted))
	assert.False(t, p.live())
	assert.Equal(t, sandbox.StopReasonPaused, p.sbx.GetStopReason())
	require.Eventually(t, func() bool { return p.s.info.OutstandingWork() == 0 }, 5*time.Second, time.Millisecond)
	assert.Empty(t, p.kills.killed())
}

// A second pause during the first must not learn that the sandbox is gone: the
// API would drop the record of a sandbox that comes back.
func TestPause_SecondPauseDuringALateRefusal(t *testing.T) {
	t.Parallel()

	p := startHeldPause(t, "sbx-pause-second", 63, sandbox.ErrDiskWritesLost)
	_, err := p.s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: p.sbx.Runtime.SandboxID}, &fakePauseSteps{})
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
	require.Len(t, status.Convert(err).Details(), 1, "the detail the API restores the record on")

	close(p.steps.release)
	requireLostWritesRefusal(t, <-p.done)
	require.True(t, p.live())
	require.NoError(t, p.sbx.RunUpdate(func() error { return nil }), "a sandbox that runs on takes updates")

	_, err = p.s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: p.sbx.Runtime.SandboxID}, &fakePauseSteps{})
	require.NoError(t, err, "the claim is released")
	_, err = p.s.sandboxFactory.Sandboxes.Reserve(p.sbx.Runtime.SandboxID)
	require.NoError(t, err, "a paused sandbox can be resumed here")
}

// The server's shutdown ends the claim too, but not the sandbox.
func TestPause_ShutdownDuringALateRefusal(t *testing.T) {
	t.Parallel()

	p := startHeldPause(t, "sbx-pause-shutdown", 64, sandbox.ErrDiskWritesLost)
	op := p.s.detachedCheckpointFor(p.sbx.Runtime.SandboxID)
	require.NotNil(t, op, "the pause claims the sandbox")
	op.cancel(errCheckpointServerShutdown)
	close(p.steps.release)
	requireLostWritesRefusal(t, <-p.done)
	require.True(t, p.live())
	require.Zero(t, p.steps.stops.Load())
}

// A sandbox that a refused pause put back is reached through the node's proxy
// as before, until its own end.
func TestPause_IngressAfterALateRefusal(t *testing.T) {
	t.Parallel()

	p := newHeldPause(t, "im9r2ycjiy2534qsdy1oo", 65, sandbox.ErrDiskWritesLost)
	p.sbx.Slot.HostIP = net.ParseIP("127.0.0.1")
	sandboxes := p.s.sandboxFactory.Sandboxes
	guest := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/stream" {
			_ = http.NewResponseController(w).Flush()
			<-r.Context().Done()
		}
		_, _ = w.Write([]byte("guest"))
	}))
	t.Cleanup(guest.Close)
	_, guestPort, err := net.SplitHostPort(guest.Listener.Addr().String())
	require.NoError(t, err)

	free, err := new(net.ListenConfig).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := free.Addr().(*net.TCPAddr).Port
	require.NoError(t, free.Close())
	ingress, err := proxy.NewSandboxProxy(metricnoop.NewMeterProvider(), uint16(port), sandboxes, p.s.featureFlags)
	require.NoError(t, err)
	go func() { _ = ingress.Start(context.WithoutCancel(t.Context())) }()
	t.Cleanup(func() {
		ended, cancel := context.WithCancel(context.WithoutCancel(t.Context()))
		cancel()
		_ = ingress.Close(ended)
	})
	get := func(path string) (*http.Response, error) {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d%s", port, path), nil)
		if err != nil {
			return nil, err
		}
		r.Host = fmt.Sprintf("%s-%s.e2b.app", guestPort, p.sbx.Runtime.SandboxID)

		return http.DefaultClient.Do(r)
	}
	answer := func() int {
		response, err := get("/")
		if err != nil {
			return 0
		}
		defer response.Body.Close()

		return response.StatusCode
	}
	require.Eventually(t, func() bool { return answer() == http.StatusOK }, 5*time.Second, 10*time.Millisecond)
	sandboxes.AssignNetwork(t.Context(), p.sbx)
	releaseNetwork := sandboxes.NetworkRelease(p.sbx.Runtime.SandboxID, p.sbx.LifecycleID)
	stream, err := get("/stream")
	require.NoError(t, err)
	defer stream.Body.Close()

	p.start(t)
	_, err = io.ReadAll(stream.Body)
	require.Error(t, err, "the pause resets what is open")
	require.NotEqual(t, http.StatusOK, answer(), "a sandbox being paused is not served")
	close(p.steps.release)
	requireLostWritesRefusal(t, <-p.done)

	require.True(t, p.live())
	for range 3 {
		require.Equal(t, http.StatusOK, answer(), "the sandbox that runs on is served")
	}

	require.True(t, sandboxes.MarkStopping(t.Context(), p.sbx.Runtime.SandboxID, p.sbx.LifecycleID))
	require.NotEqual(t, http.StatusOK, answer(), "a sandbox that ended is not served")
	require.NoError(t, releaseNetwork(t.Context(), "127.0.0.1"))
}

// holdProbe records what a subscriber that keeps its state through a hold is
// told, and whether the sandbox was already stopped by then.
type holdProbe struct {
	mu      sync.Mutex
	events  []string
	stopped func() bool
}

func (p *holdProbe) add(event string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped() {
		event += " after the stop"
	}
	p.events = append(p.events, event)
}

func (p *holdProbe) seen() []string {
	p.mu.Lock()
	defer p.mu.Unlock()

	return slices.Clone(p.events)
}

func (p *holdProbe) OnInsert(context.Context, *sandbox.Sandbox)               { p.add("live") }
func (p *holdProbe) OnHold(context.Context, *sandbox.Sandbox)                 { p.add("hold") }
func (p *holdProbe) OnStopping(context.Context, *sandbox.Sandbox)             { p.add("stopping") }
func (p *holdProbe) OnNetworkRelease(context.Context, *sandbox.Sandbox) error { return nil }

// The end of a sandbox is published once its pause can no longer be refused,
// before the pause answers and before the VM stops.
func TestPause_PublishesTheEndOnceItCannotBeRefused(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		slot        int
		snapshotErr error
		kill        bool
		want        []string
	}{
		"paused":          {slot: 66, want: []string{"hold", "stopping"}},
		"refused late":    {slot: 67, snapshotErr: sandbox.ErrDiskWritesLost, want: []string{"hold", "live"}},
		"snapshot failed": {slot: 68, snapshotErr: errors.New("no space"), want: []string{"hold", "stopping"}},
		"refused, and the guest did not resume": {
			slot: 70, snapshotErr: errors.Join(sandbox.ErrDiskWritesLost, sandbox.ErrSandboxLost), want: []string{"hold", "stopping"},
		},
		"killed while it would be refused": {
			slot: 69, snapshotErr: sandbox.ErrDiskWritesLost, kill: true, want: []string{"hold", "stopping"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			p := newHeldPause(t, fmt.Sprintf("sbx-pause-end-%d", tc.slot), tc.slot, tc.snapshotErr)
			probe := &holdProbe{stopped: func() bool { return p.steps.stops.Load() > 0 }}
			p.s.sandboxFactory.Sandboxes.Subscribe(probe)
			p.start(t)
			require.Equal(t, []string{"hold"}, probe.seen())
			deleted := make(chan error, 1)
			if tc.kill {
				op := p.s.detachedCheckpointFor(p.sbx.Runtime.SandboxID)
				go func() { deleted <- p.delete(t.Context()) }()
				require.Eventually(t, func() bool { return errors.Is(op.cause(), errCheckpointDeleted) }, 5*time.Second, time.Millisecond)
			}
			close(p.steps.release)
			<-p.done
			require.Equal(t, tc.want, probe.seen())
			if tc.kill {
				require.NoError(t, <-deleted)
			}
		})
	}
}

func TestCheckpointResumeFresh_PublishesTheEndOnceItCannotBeRefused(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		snapshotErr error
		want        []string
	}{
		"refused late":    {snapshotErr: sandbox.ErrDiskWritesLost, want: []string{"hold", "live"}},
		"snapshot failed": {snapshotErr: errors.New("no space"), want: []string{"hold", "stopping"}},
		"refused, and the guest did not resume": {
			snapshotErr: errors.Join(sandbox.ErrDiskWritesLost, sandbox.ErrSandboxLost), want: []string{"hold", "stopping"},
		},
		"replaced": {want: []string{"hold", "stopping"}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s, sbx, steps, _ := slowResumeServer(t)
			steps.snapshotErr = tc.snapshotErr
			probe := &holdProbe{stopped: func() bool { return steps.asyncStops.Load() > 0 }}
			s.sandboxFactory.Sandboxes.Subscribe(probe)
			defer steps.releaseAll()
			done := startSlowCheckpoint(t.Context(), s, steps, sbx)
			if tc.snapshotErr == nil {
				awaitStep(t, steps.resumeStarted, "resume")
				require.Equal(t, tc.want, probe.seen(), "the end comes before the replacement starts")
			}
			steps.releaseAll()
			_ = awaitCheckpoint(t, done)
			require.Equal(t, tc.want, probe.seen())
		})
	}
}

// A capture that finds lost writes and then loses the sandbox publishes one
// kill, also when a Delete waits for it, which then names the reason.
func TestCapture_PublishesTheLossOfTheSandboxOnce(t *testing.T) {
	t.Parallel()

	resumeFailed := errors.Join(sandbox.ErrDiskWritesLost, sandbox.ErrSandboxLost)
	slot := 110
	for name, tc := range map[string]struct {
		snapshotErr error
		deleted     bool
		want        []string
	}{
		"the guest did not resume":    {snapshotErr: resumeFailed, want: []string{killReasonResumeFailed}},
		"the guest stayed frozen":     {snapshotErr: errors.Join(resumeFailed, sandbox.ErrRootfsThawFailed), want: []string{killReasonThawFailed}},
		"a delete waits":              {snapshotErr: resumeFailed, deleted: true, want: []string{"test-kill"}},
		"another failure is no kill":  {snapshotErr: errors.New("no space")},
		"the guest runs on, unkilled": {snapshotErr: sandbox.ErrDiskWritesLost},
	} {
		slot++
		t.Run("pause/"+name, func(t *testing.T) {
			t.Parallel()

			p := startHeldPause(t, fmt.Sprintf("sbx-pause-lost-%d", slot), slot, tc.snapshotErr)
			deleted := make(chan error, 1)
			if tc.deleted {
				op := p.s.detachedCheckpointFor(p.sbx.Runtime.SandboxID)
				go func() { deleted <- p.delete(t.Context()) }()
				require.Eventually(t, func() bool { return errors.Is(op.cause(), errCheckpointDeleted) }, 5*time.Second, time.Millisecond)
			}
			close(p.steps.release)
			require.Error(t, <-p.done)
			if tc.deleted {
				require.NoError(t, <-deleted)
			}
			require.Eventually(t, func() bool { return p.s.info.OutstandingWork() == 0 }, 5*time.Second, time.Millisecond)
			assert.Equal(t, tc.want, p.kills.killed())
		})
		t.Run("checkpoint/"+name, func(t *testing.T) {
			t.Parallel()

			s, sbx, steps, kills := slowResumeServer(t)
			steps.snapshotErr, steps.snapshotIgnoreCancel = tc.snapshotErr, true
			defer steps.releaseAll()
			done := startSlowCheckpoint(t.Context(), s, steps, sbx)
			awaitStep(t, steps.snapshotStarted, "snapshot")
			deleted := make(chan error, 1)
			if tc.deleted {
				op := s.detachedCheckpointFor(sbx.Runtime.SandboxID)
				go func() {
					_, err := s.Delete(t.Context(), deleteRequest(sbx, "test-kill"))
					deleted <- err
				}()
				require.Eventually(t, func() bool { return errors.Is(op.cause(), errCheckpointDeleted) }, 5*time.Second, time.Millisecond)
			}
			steps.releaseAll()
			require.Error(t, awaitCheckpoint(t, done))
			if tc.deleted {
				require.NoError(t, <-deleted)
			}
			require.Eventually(t, func() bool { return s.info.OutstandingWork() == 0 }, 5*time.Second, time.Millisecond)
			assert.Equal(t, tc.want, kills.killed())
		})
	}
}

// heldInPlaceSteps hold the snapshot and then the upload of an in-place
// checkpoint until the test releases each.
type heldInPlaceSteps struct {
	capturing, captured, uploading, uploaded chan struct{}
}

func (h *heldInPlaceSteps) snapshot(context.Context, *sandbox.Sandbox, *orchestrator.SandboxCheckpointRequest) (*snapshotResult, error) {
	close(h.capturing)
	<-h.captured

	return &snapshotResult{}, nil
}

func (h *heldInPlaceSteps) upload(context.Context, *sandbox.Sandbox, *snapshotResult, *orchestrator.SandboxCheckpointRequest) error {
	close(h.uploading)
	<-h.uploaded

	return errors.New("the caller is gone")
}

// An in-place checkpoint holds off a pause while it captures the guest, not
// for the minutes its upload can take once the guest runs again. Its own end
// then leaves the pause's claim alone.
func TestPause_DuringTheUploadOfAnInPlaceCheckpoint(t *testing.T) {
	t.Parallel()

	p := newHeldPause(t, "sbx-pause-in-place-upload", 120, nil)
	steps := &heldInPlaceSteps{make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})}
	checkpointed := make(chan error, 1)
	go func() {
		_, _, err := p.s.checkpointInPlaceWith(t.Context(), steps, p.sbx, &orchestrator.SandboxCheckpointRequest{SandboxId: p.sbx.Runtime.SandboxID, BuildId: "checkpoint-build"})
		checkpointed <- err
	}()
	<-steps.capturing
	_, err := p.s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: p.sbx.Runtime.SandboxID}, &fakePauseSteps{})
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "the guest is being captured: %v", err)

	close(steps.captured)
	<-steps.uploading
	go func() {
		_, err := p.s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: p.sbx.Runtime.SandboxID}, p.steps)
		p.done <- err
	}()
	select {
	case <-p.steps.entered:
	case err := <-p.done:
		require.NoError(t, err, "the pause is refused during the upload")
	}
	close(steps.uploaded)
	require.Error(t, <-checkpointed)
	require.True(t, p.sbx.CheckpointInFlight(), "the pause still holds its claim")

	close(p.steps.release)
	require.NoError(t, <-p.done)
}
