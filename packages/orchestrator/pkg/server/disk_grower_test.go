//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator/orchestratortest"
)

func userErrorCode(err error) orchestrator.UserErrorCode {
	for _, detail := range status.Convert(err).Details() {
		if userError, ok := detail.(*orchestrator.UserError); ok {
			return userError.GetCode()
		}
	}

	return 0
}

// What the API concludes from a refusal depends on its code and detail.
func TestLiveGrowErrors(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		err    error
		code   codes.Code
		detail orchestrator.UserErrorCode
	}{
		"restart needed":   {sandbox.ErrGrowNeedsRestart, codes.FailedPrecondition, orchestrator.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED},
		"being captured":   {sandbox.ErrDiskBeingCaptured, codes.ResourceExhausted, orchestrator.UserErrorCode_CHECKPOINT_IN_PROGRESS},
		"migrating":        {sandbox.ErrSandboxMigrating, codes.ResourceExhausted, orchestrator.UserErrorCode_CHECKPOINT_IN_PROGRESS},
		"no space":         {sandbox.ErrNoDiskSpace, codes.ResourceExhausted, 0},
		"switched off":     {sandbox.ErrDiskGrowthDisabled, codes.Unimplemented, 0},
		"disk cannot grow": {rootfs.ErrGrowNotSupported, codes.Unimplemented, 0},
		"impossible size":  {rootfs.ErrInvalidSize, codes.InvalidArgument, 0},
		"stopping":         {sandbox.ErrSandboxUpdateClosed, codes.NotFound, 0},
		"out of time":      {context.DeadlineExceeded, codes.DeadlineExceeded, 0},
		"caller left":      {context.Canceled, codes.Canceled, 0},
		"anything else":    {errors.New("boom"), codes.Internal, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := mapDiskGrowError("sbx", liveGrowError(fmt.Errorf("grow rootfs: %w", tt.err)))
			assert.Equal(t, tt.code, status.Code(err))
			assert.Equal(t, tt.detail, userErrorCode(err))
		})
	}
	require.NoError(t, liveGrowError(nil))
}

func TestStartGrowRefusals(t *testing.T) {
	t.Parallel()

	const refused = orchestrator.UserErrorCode_SANDBOX_CREATE_REFUSED
	for name, tt := range map[string]struct {
		err    error
		code   codes.Code
		detail orchestrator.UserErrorCode
	}{
		"no space, another node may have it":   {sandbox.ErrNoDiskSpace, codes.FailedPrecondition, 0},
		"no tools, another node may have them": {rootfs.ErrToolNotStarted, codes.FailedPrecondition, 0},
		"smaller than the disk":                {rootfs.ErrShrink, codes.InvalidArgument, refused},
		"impossible size":                      {rootfs.ErrInvalidSize, codes.InvalidArgument, refused},
		"switched off, on this node":           {sandbox.ErrDiskGrowthDisabled, codes.FailedPrecondition, 0},
		"snapshot with memory":                 {sandbox.ErrGrowNeedsFilesystemSnapshot, codes.FailedPrecondition, refused},
		"disk cannot grow":                     {rootfs.ErrGrowNotSupported, codes.FailedPrecondition, refused},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			err := startGrowRefusal(t.Context(), fmt.Errorf("create sandbox from rootfs: %w", tt.err))
			require.Error(t, err)
			assert.Equal(t, tt.code, status.Code(err))
			assert.Equal(t, tt.detail, userErrorCode(err))
		})
	}
	require.NoError(t, startGrowRefusal(t.Context(), errors.New("boom")), "not about the disk")
}

// Placement goes on to another node, as from one without room, but the message
// must not blame the room.
func TestStartGrowRefusalWithoutATurn(t *testing.T) {
	t.Parallel()

	err := startGrowRefusal(t.Context(), fmt.Errorf("create sandbox from rootfs: %w", sandbox.ErrNoGrowTurn))
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Empty(t, status.Convert(err).Details())
	assert.Contains(t, status.Convert(err).Message(), "tools of earlier starts did not end")
}

func TestStartDiskSize(t *testing.T) {
	t.Parallel()

	s := &Server{diskGrower: NewDiskGrower()}
	for name, tt := range map[string]struct {
		sizeMB *int64
		want   int64
		code   codes.Code
		detail orchestrator.UserErrorCode
	}{
		"no larger disk":       {},
		"a larger disk":        {sizeMB: new(int64(4096)), want: 4096 << 20},
		"a disk of nothing":    {sizeMB: new(int64(0)), code: codes.InvalidArgument, detail: orchestrator.UserErrorCode_SANDBOX_CREATE_REFUSED},
		"a negative size":      {sizeMB: new(int64(-1)), code: codes.InvalidArgument, detail: orchestrator.UserErrorCode_SANDBOX_CREATE_REFUSED},
		"more than a disk has": {sizeMB: new(int64(maxDiskSizeMB + 1)), code: codes.InvalidArgument, detail: orchestrator.UserErrorCode_SANDBOX_CREATE_REFUSED},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			bytes, err := s.startDiskBytes(t.Context(), &orchestrator.SandboxCreateRequest{GrowDiskToMb: tt.sizeMB})
			assert.Equal(t, tt.code, status.Code(err))
			assert.Equal(t, tt.detail, userErrorCode(err))
			assert.Equal(t, tt.want, bytes)
		})
	}
}

// The API's placement is tested with these answers, so they have to be what the
// node says.
func TestStartGrowRefusalsAreThoseThePlacementIsTestedWith(t *testing.T) {
	t.Parallel()

	recorded, err := orchestratortest.StartGrowRefusals()
	require.NoError(t, err)
	causes := map[string]error{"no space": sandbox.ErrNoDiskSpace, "no turn": sandbox.ErrNoGrowTurn, "no tools": rootfs.ErrToolNotStarted, "switched off": sandbox.ErrDiskGrowthDisabled}
	require.Len(t, recorded, len(causes))
	for name, cause := range causes {
		st, ok := status.FromError(startGrowRefusal(t.Context(), fmt.Errorf("create sandbox from rootfs: %w", cause)))
		require.True(t, ok, name)
		answer, err := protojson.Marshal(st.Proto())
		require.NoError(t, err)
		assert.True(t, proto.Equal(recorded[name], st.Proto()), "%s: the node answers %s", name, answer)
	}
}

// checkedGrower answers as the mechanism does for a size no disk can have, and
// touches no disk.
type checkedGrower struct {
	fakeDiskGrower
}

func (g *checkedGrower) GrowLive(ctx context.Context, sbx *sandbox.Sandbox, sizeBytes int64) error {
	if err := rootfs.CheckGrowth(0, sizeBytes); err != nil {
		return liveGrowError(err)
	}

	return g.fakeDiskGrower.GrowLive(ctx, sbx, sizeBytes)
}

func TestDiskSizeLimits(t *testing.T) {
	t.Parallel()

	const current = 4096
	for _, tt := range []struct {
		name        string
		sizeMB      int64
		live, start codes.Code
	}{
		{"zero", 0, codes.InvalidArgument, codes.InvalidArgument},
		{"negative", -1, codes.InvalidArgument, codes.InvalidArgument},
		{"the disk's size", current, codes.OK, codes.OK},
		{"less than the disk has", current - 1, codes.OK, codes.InvalidArgument},
		{"the largest disk", 16777215, codes.OK, codes.OK},
		{"one more than the largest disk", 16777216, codes.InvalidArgument, codes.InvalidArgument},
		{"the largest the API can store", math.MaxInt32, codes.InvalidArgument, codes.InvalidArgument},
		{"the largest in bytes", maxDiskSizeMB, codes.InvalidArgument, codes.InvalidArgument},
		{"one more overflows", maxDiskSizeMB + 1, codes.InvalidArgument, codes.InvalidArgument},
		{"the largest number", math.MaxInt64, codes.InvalidArgument, codes.InvalidArgument},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			grower := &checkedGrower{fakeDiskGrower{sizeMB: current}}
			f := newResizeFixture(t, grower)
			_, err := f.resize(t, tt.sizeMB)
			assert.Equal(t, tt.live, status.Code(err))
			if tt.live == codes.OK {
				assert.Equal(t, []int64{tt.sizeMB << 20}, grower.live)
			} else {
				assert.Empty(t, grower.live)
			}

			bytes, err := f.s.startDiskBytes(t.Context(), &orchestrator.SandboxCreateRequest{GrowDiskToMb: &tt.sizeMB})
			if err == nil {
				if check := rootfs.CheckGrowth(current<<20, bytes); check != nil {
					err = startGrowRefusal(t.Context(), check)
				}
			}
			assert.Equal(t, tt.start, status.Code(err))
			if tt.start != codes.OK {
				assert.Equal(t, orchestrator.UserErrorCode_SANDBOX_CREATE_REFUSED, userErrorCode(err))
			}
		})
	}
}
