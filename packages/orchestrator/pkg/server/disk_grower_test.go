//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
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
		"no space, another node may have it": {sandbox.ErrNoDiskSpace, codes.FailedPrecondition, 0},
		"smaller than the disk":              {rootfs.ErrShrink, codes.InvalidArgument, refused},
		"impossible size":                    {rootfs.ErrInvalidSize, codes.InvalidArgument, refused},
		"switched off, on this node":         {sandbox.ErrDiskGrowthDisabled, codes.FailedPrecondition, 0},
		"snapshot with memory":               {sandbox.ErrGrowNeedsFilesystemSnapshot, codes.FailedPrecondition, refused},
		"disk cannot grow":                   {rootfs.ErrGrowNotSupported, codes.FailedPrecondition, refused},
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
