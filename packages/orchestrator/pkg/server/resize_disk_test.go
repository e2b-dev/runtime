//go:build linux

package server

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	internalevents "github.com/e2b-dev/infra/packages/orchestrator/pkg/events"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/shared/pkg/events"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

// fakeDiskGrower takes the update lock on the live path, as Sandbox.GrowDisk
// does, so a handler that held it too would hang here.
type fakeDiskGrower struct {
	liveErr error
	live    []int64
	inLive  func()
	// sizeMB is the disk's size on the host, 0 when the node cannot say.
	sizeMB int64
}

func (g *fakeDiskGrower) CurrentDiskSizeMB(*sandbox.Sandbox) (int64, bool) {
	return g.sizeMB, g.sizeMB > 0
}

func (g *fakeDiskGrower) GrowLive(_ context.Context, sbx *sandbox.Sandbox, sizeBytes int64) error {
	return sbx.RunUpdate(func() error {
		g.live = append(g.live, sizeBytes)
		if g.inLive != nil {
			g.inLive()
		}

		return g.liveErr
	})
}

type resizeFixture struct {
	s      *Server
	sbx    *sandbox.Sandbox
	events chan events.SandboxEvent
}

func newResizeFixture(t *testing.T, grower DiskGrower) resizeFixture {
	t.Helper()

	slot, err := network.NewSlot("test", 1, network.Config{}, network.NoopEgressProxy{})
	require.NoError(t, err)

	sbx := sandbox.NewBalloonTestSandbox(id.Generate(), "", nil)
	sbx.Slot = slot
	sbx.LifecycleID = "resize-lifecycle"
	sbx.Runtime.TeamID = uuid.NewString()
	sbx.Runtime.ExecutionID = uuid.NewString()
	sbx.Config.BaseTemplateID = "base-template"
	sbx.APIStoredConfig = &orchestrator.SandboxConfig{BuildId: "build", Metadata: map[string]string{"owner": "test"}}

	m := sandbox.NewSandboxesMap()
	require.NoError(t, m.MarkRunning(t.Context(), sbx))

	published := make(chan events.SandboxEvent, 1)
	deliver := sandboxEventDeliveryFunc(func(_ context.Context, _ string, event events.SandboxEvent) error {
		published <- event

		return nil
	})

	return resizeFixture{
		s: &Server{
			sandboxFactory:   &sandbox.Factory{Sandboxes: m},
			info:             &service.ServiceInfo{},
			sbxEventsService: internalevents.NewEventsService([]events.Delivery[events.SandboxEvent]{deliver}),
			diskGrower:       grower,
		},
		sbx:    sbx,
		events: published,
	}
}

func (f resizeFixture) resize(t *testing.T, sizeMB int64) (*orchestrator.SandboxResizeDiskResponse, error) {
	t.Helper()

	return f.s.ResizeDisk(t.Context(), &orchestrator.SandboxResizeDiskRequest{
		SandboxId:          f.sbx.Runtime.SandboxID,
		DiskSizeMb:         sizeMB,
		PreviousDiskSizeMb: 1024,
		ExecutionId:        f.sbx.Runtime.ExecutionID,
	})
}

func (f resizeFixture) requireNoEvent(t *testing.T) {
	t.Helper()

	require.Eventually(t, func() bool { return f.s.info.OutstandingWork() == 0 }, 5*time.Second, time.Millisecond)
	require.Empty(t, f.events)
}

func TestResizeDisk_Grows(t *testing.T) {
	t.Parallel()

	grower := &fakeDiskGrower{}
	f := newResizeFixture(t, grower)
	_, err := f.resize(t, 4096)
	require.NoError(t, err)
	assert.Equal(t, []int64{int64(4096) << 20}, grower.live)

	select {
	case event := <-f.events:
		assert.Equal(t, events.SandboxUpdatedEventPair.Type, event.Type)
		assert.Equal(t, f.sbx.Runtime.SandboxID, event.SandboxID)
		assert.Equal(t, f.sbx.Runtime.ExecutionID, event.SandboxExecutionID)
		assert.Equal(t, map[string]any{
			"sandbox_metadata": map[string]string{"owner": "test"},
			"disk_resize":      map[string]any{"old_size_mb": int64(1024), "new_size_mb": int64(4096)},
		}, event.EventData)
	case <-time.After(5 * time.Second):
		require.Fail(t, "no updated event was published")
	}
}

func TestResizeDisk_RecordsTheSizeTheDiskHas(t *testing.T) {
	t.Parallel()

	f := newResizeFixture(t, &fakeDiskGrower{sizeMB: 4096})
	resp, err := f.resize(t, 2048)
	require.NoError(t, err)
	assert.Equal(t, int64(4096), resp.GetDiskSizeMb())

	select {
	case event := <-f.events:
		assert.Equal(t, map[string]any{"old_size_mb": int64(1024), "new_size_mb": int64(4096)}, event.EventData["disk_resize"])
	case <-time.After(5 * time.Second):
		require.Fail(t, "no updated event was published")
	}
}

func TestResizeDisk_RefusalsPublishNothing(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name       string
		grower     DiskGrower
		sizeMB     int64
		wantCode   codes.Code
		wantDetail orchestrator.UserErrorCode
	}{
		{name: "restart needed", grower: &fakeDiskGrower{liveErr: ErrDiskGrowNeedsRestart}, sizeMB: 4096, wantCode: codes.FailedPrecondition, wantDetail: orchestrator.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED},
		{name: "snapshot in progress", grower: &fakeDiskGrower{liveErr: ErrDiskBusy}, sizeMB: 4096, wantCode: codes.ResourceExhausted, wantDetail: orchestrator.UserErrorCode_CHECKPOINT_IN_PROGRESS},
		{name: "migrating", grower: &fakeDiskGrower{liveErr: sandbox.ErrSandboxMigrating}, sizeMB: 4096, wantCode: codes.ResourceExhausted, wantDetail: orchestrator.UserErrorCode_CHECKPOINT_IN_PROGRESS},
		{name: "no space on the node", grower: &fakeDiskGrower{liveErr: ErrDiskNoSpace}, sizeMB: 4096, wantCode: codes.ResourceExhausted},
		{name: "live grow failed", grower: &fakeDiskGrower{liveErr: errors.New("boom")}, sizeMB: 4096, wantCode: codes.Internal},
		{name: "out of time", grower: &fakeDiskGrower{liveErr: context.DeadlineExceeded}, sizeMB: 4096, wantCode: codes.DeadlineExceeded},
		{name: "node without the mechanism", grower: nil, sizeMB: 4096, wantCode: codes.Unimplemented},
		{name: "no size", grower: &fakeDiskGrower{}, wantCode: codes.InvalidArgument},
		{name: "size overflows bytes", grower: &fakeDiskGrower{}, sizeMB: maxDiskSizeMB + 1, wantCode: codes.InvalidArgument},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newResizeFixture(t, tt.grower)
			_, err := f.resize(t, tt.sizeMB)
			require.Error(t, err)
			assert.Equal(t, tt.wantCode, status.Code(err))

			var detail orchestrator.UserErrorCode
			for _, d := range status.Convert(err).Details() {
				if userErr, ok := d.(*orchestrator.UserError); ok {
					detail = userErr.GetCode()
				}
			}
			assert.Equal(t, tt.wantDetail, detail)
			f.requireNoEvent(t)
		})
	}
}

// The run a delayed request was for has ended, and another runs under the same ID.
func TestResizeDisk_LeavesAnotherRunAlone(t *testing.T) {
	t.Parallel()

	for name, executionID := range map[string]string{"an earlier run": uuid.NewString(), "none named": ""} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			grower := &fakeDiskGrower{}
			f := newResizeFixture(t, grower)
			_, err := f.s.ResizeDisk(t.Context(), &orchestrator.SandboxResizeDiskRequest{SandboxId: f.sbx.Runtime.SandboxID, ExecutionId: executionID, DiskSizeMb: 4096})
			assert.Equal(t, codes.NotFound, status.Code(err))
			assert.Empty(t, grower.live)
			f.requireNoEvent(t)
		})
	}
}

// A sandbox can have been started without an execution ID. Nobody can name that run.
func TestDiskCalls_RefuseAnUnnamedRun(t *testing.T) {
	t.Parallel()

	grower := &fakeDiskGrower{sizeMB: 1024}
	f := newResizeFixture(t, grower)
	f.sbx.Runtime.ExecutionID = ""
	_, err := f.resize(t, 4096)
	assert.Equal(t, codes.NotFound, status.Code(err))
	assert.Empty(t, grower.live)
	_, err = f.diskSize(t, "")
	assert.Equal(t, codes.NotFound, status.Code(err))
}

func TestResizeDisk_RefusesAStoppingSandbox(t *testing.T) {
	t.Parallel()

	t.Run("already out of the live map", func(t *testing.T) {
		t.Parallel()

		grower := &fakeDiskGrower{}
		f := newResizeFixture(t, grower)
		require.True(t, f.s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), f.sbx.Runtime.SandboxID, f.sbx.LifecycleID))

		_, err := f.resize(t, 4096)
		assert.Equal(t, codes.NotFound, status.Code(err))
		assert.Empty(t, grower.live)
		f.requireNoEvent(t)
	})

	t.Run("closed while still listed", func(t *testing.T) {
		t.Parallel()

		grower := &fakeDiskGrower{}
		f := newResizeFixture(t, grower)
		require.NoError(t, f.sbx.Close(t.Context()))

		_, err := f.resize(t, 4096)
		assert.Equal(t, codes.NotFound, status.Code(err))
		assert.Empty(t, grower.live)
		f.requireNoEvent(t)
	})
}

func TestResizeDisk_StopWaitsForTheGrow(t *testing.T) {
	t.Parallel()

	growing, release := make(chan struct{}), make(chan struct{})
	f := newResizeFixture(t, &fakeDiskGrower{inLive: func() { close(growing); <-release }})

	resized := make(chan error, 1)
	go func() {
		_, err := f.resize(t, 4096)
		resized <- err
	}()
	<-growing

	stopped := make(chan bool, 1)
	go func() {
		stopped <- f.s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), f.sbx.Runtime.SandboxID, f.sbx.LifecycleID)
	}()
	require.Never(t, func() bool { return len(stopped) > 0 }, 100*time.Millisecond, 10*time.Millisecond, "the stop did not wait for the grow")
	close(release)
	require.NoError(t, <-resized)
	assert.True(t, <-stopped)
}

func (f resizeFixture) listed(t *testing.T) *orchestrator.RunningSandbox {
	t.Helper()

	resp, err := f.s.List(t.Context(), nil)
	require.NoError(t, err)
	require.Len(t, resp.GetSandboxes(), 1)

	return resp.GetSandboxes()[0]
}

func TestResizeDisk_ReportsTheSizeTheDiskHas(t *testing.T) {
	t.Parallel()

	t.Run("in the reply and the list, but not in the list while it grows", func(t *testing.T) {
		t.Parallel()

		grower := &fakeDiskGrower{sizeMB: 1024}
		f := newResizeFixture(t, grower)
		assert.Equal(t, int64(1024), f.listed(t).GetDiskSizeMb())

		var during *orchestrator.RunningSandbox
		grower.inLive = func() {
			during = f.listed(t)
			grower.sizeMB = 4100
		}
		resp, err := f.resize(t, 4096)
		require.NoError(t, err)
		assert.Equal(t, int64(4100), resp.GetDiskSizeMb(), "the disk's own size, not the one asked for")
		require.NotNil(t, during)
		assert.Nil(t, during.DiskSizeMb)
		assert.Equal(t, int64(4100), f.listed(t).GetDiskSizeMb())
	})

	t.Run("after a failed grow", func(t *testing.T) {
		t.Parallel()

		grower := &fakeDiskGrower{sizeMB: 1024, liveErr: errors.New("the guest's half failed")}
		grower.inLive = func() { grower.sizeMB = 4096 }
		f := newResizeFixture(t, grower)
		_, err := f.resize(t, 4096)
		require.Error(t, err)
		assert.Equal(t, int64(4096), f.listed(t).GetDiskSizeMb())
	})

	t.Run("not at all on a node that cannot say", func(t *testing.T) {
		t.Parallel()

		f := newResizeFixture(t, nil)
		assert.Nil(t, f.listed(t).DiskSizeMb)
		assert.Nil(t, f.s.diskSizeMB(f.sbx))
	})
}

func (f resizeFixture) diskSize(t *testing.T, executionID string) (*int64, error) {
	t.Helper()

	resp, err := f.s.DiskSize(t.Context(), &orchestrator.SandboxDiskSizeRequest{SandboxId: f.sbx.Runtime.SandboxID, ExecutionId: executionID})
	if err != nil {
		return nil, err
	}

	return resp.DiskSizeMb, nil
}

func TestDiskSize(t *testing.T) {
	t.Parallel()

	t.Run("of a running sandbox, but not while it grows", func(t *testing.T) {
		t.Parallel()

		grower := &fakeDiskGrower{sizeMB: 1024}
		f := newResizeFixture(t, grower)
		size, err := f.diskSize(t, f.sbx.Runtime.ExecutionID)
		require.NoError(t, err)
		assert.Equal(t, new(int64(1024)), size)

		grower.inLive = func() {
			during, err := f.diskSize(t, f.sbx.Runtime.ExecutionID)
			require.NoError(t, err)
			assert.Nil(t, during)
		}
		_, err = f.resize(t, 4096)
		require.NoError(t, err)
	})

	t.Run("not of another execution", func(t *testing.T) {
		t.Parallel()

		f := newResizeFixture(t, &fakeDiskGrower{sizeMB: 1024})
		_, err := f.diskSize(t, "another execution")
		assert.Equal(t, codes.NotFound, status.Code(err))
	})

	t.Run("on a node that cannot say", func(t *testing.T) {
		t.Parallel()

		f := newResizeFixture(t, nil)
		size, err := f.diskSize(t, f.sbx.Runtime.ExecutionID)
		require.NoError(t, err)
		assert.Nil(t, size)
	})

	t.Run("of a sandbox that has not closed yet", func(t *testing.T) {
		t.Parallel()

		f := newResizeFixture(t, NewDiskGrower())
		f.sbx.SetDiskSizeForTest(1024<<20, true)
		require.True(t, f.s.sandboxFactory.Sandboxes.MarkStopping(t.Context(), f.sbx.Runtime.SandboxID, f.sbx.LifecycleID))
		size, err := f.diskSize(t, f.sbx.Runtime.ExecutionID)
		require.NoError(t, err, "the node knows the execution")
		assert.Nil(t, size, "and that a grow may still change the size")
	})
}

type heldGrower struct {
	DiskGrower

	grown, answer chan struct{}
}

func (g heldGrower) GrowLive(_ context.Context, sbx *sandbox.Sandbox, sizeBytes int64) error {
	err := sbx.RunUpdate(func() error {
		sbx.SetDiskSizeForTest(sizeBytes, false)

		return nil
	})
	close(g.grown)
	<-g.answer

	return err
}

// The disk of a killed sandbox has its final size once the sandbox is closed,
// also while the resize that made it has not answered. The node tells it for the
// whole time it promises, listed as ended or not.
func TestDiskSize_OfAnEndedSandboxWhileItsResizeRuns(t *testing.T) {
	t.Parallel()

	for name, listed := range map[string]bool{"stopped on request": false, "listed as ended": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				grower := heldGrower{DiskGrower: NewDiskGrower(), grown: make(chan struct{}), answer: make(chan struct{})}
				f := newResizeFixture(t, grower)
				executionID, sandboxes := f.sbx.Runtime.ExecutionID, f.s.sandboxFactory.Sandboxes
				f.sbx.SetDiskSizeForTest(1024<<20, false)
				done := make(chan error, 1)
				go func() {
					_, err := f.resize(t, 4096)
					done <- err
				}()
				<-grower.grown
				size, err := f.diskSize(t, executionID)
				require.NoError(t, err)
				assert.Nil(t, size, "a running sandbox's resize is not over")

				require.True(t, sandboxes.MarkStopping(t.Context(), f.sbx.Runtime.SandboxID, f.sbx.LifecycleID))
				require.NoError(t, f.sbx.Close(t.Context()))
				sandboxes.MarkStopped(t.Context(), f.sbx)
				if listed {
					sandboxes.AddEnded(f.sbx, "", time.Now())
				}
				requireFinal := func() {
					size, err = f.diskSize(t, executionID)
					require.NoError(t, err)
					require.Equal(t, new(int64(4096)), size)
				}
				requireFinal()
				close(grower.answer)
				require.NoError(t, <-done)
				requireFinal()

				time.Sleep(sandbox.EndedLifetime + time.Minute)
				resp, err := f.s.List(t.Context(), &emptypb.Empty{})
				require.NoError(t, err)
				require.Empty(t, resp.GetSandboxes())
				requireFinal()
				time.Sleep(time.Minute)
				_, err = f.diskSize(t, executionID)
				require.Equal(t, codes.NotFound, status.Code(err))
			})
		})
	}
}

func TestCreate_RefusesAGrowItCannotDo(t *testing.T) {
	t.Parallel()

	f := newResizeFixture(t, nil)
	_, err := f.s.Create(t.Context(), &orchestrator.SandboxCreateRequest{Sandbox: &orchestrator.SandboxConfig{Vcpu: 2}, GrowDiskToMb: new(int64(4096))})
	require.Equal(t, codes.FailedPrecondition, status.Code(err))
}

func TestResizeDisk_DoesNotBeginForACallerThatLeft(t *testing.T) {
	t.Parallel()

	grower := &fakeDiskGrower{}
	f := newResizeFixture(t, grower)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := f.s.ResizeDisk(ctx, &orchestrator.SandboxResizeDiskRequest{SandboxId: f.sbx.Runtime.SandboxID, ExecutionId: f.sbx.Runtime.ExecutionID, DiskSizeMb: 4096})
	require.Equal(t, codes.Canceled, status.Code(err))
	assert.Empty(t, grower.live)
	assert.False(t, f.s.diskResizes.active(f.sbx.Runtime.ExecutionID))
}

func TestPause_ReportsTheCapturedDisksSize(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		captured   int64
		poweredOff bool
		want       *int64
	}{
		"known, whatever size the sandbox has since": {captured: 4096 << 20, want: new(int64(4096))},
		"of a guest that powered off":                {captured: 4096 << 20, poweredOff: true, want: new(int64(4096))},
		"unknown":                                    {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s, _ := envdProbePauseServer(t, new(envdFailingProbeMs))
			s.diskGrower = &fakeDiskGrower{sizeMB: 8192}
			sbx := envdProbeSandbox(t, "sbx-"+id.Generate(), 95)
			registerEnvd(t, sbx, &envdAnswer{unreachable: true})
			require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
			if tt.poweredOff {
				sbx.HoldPoweredOff()
			}

			resp, err := s.pauseWith(t.Context(), &orchestrator.SandboxPauseRequest{SandboxId: sbx.Runtime.SandboxID, BuildId: "build", AllowEnvdUnresponsive: true}, &fakePauseSteps{diskSizeBytes: tt.captured})
			require.NoError(t, err)
			assert.Equal(t, tt.want, resp.DiskSizeMb)
		})
	}
}
