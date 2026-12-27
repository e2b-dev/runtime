package orchestrator

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// unsupportedPauseErr is the orchestrator's refusal of a pause the guest
// cannot take, as the filesystem-only preflight answers it.
func unsupportedPauseErr() error {
	st, err := status.New(codes.FailedPrecondition, "the guest offers no filesystem quiesce: a filesystem-only pause is not supported").WithDetails(&errdetails.ErrorInfo{
		Reason: sandboxtypes.PauseRefusedUnsupportedReason,
		Domain: sandboxtypes.PauseRefusalDomain,
	})
	if err != nil {
		panic(err)
	}

	return st.Err()
}

// diskWritesLostPauseErr is the orchestrator's refusal to capture a disk that
// could not store every write: the busy-node code with its own detail.
func diskWritesLostPauseErr() error {
	st, err := status.New(codes.ResourceExhausted, "sandbox 'x' cannot be persisted: the sandbox's disk could not store every write").WithDetails(&errdetails.ErrorInfo{
		Reason: sandboxtypes.PauseRefusedDiskWritesLostReason,
		Domain: sandboxtypes.PauseRefusalDomain,
	})
	if err != nil {
		panic(err)
	}

	return st.Err()
}

// A disk that could not store every write is its own refusal, never the
// busy-node one whose code it shares.
func TestPauseRefusal_DiskWritesLost(t *testing.T) {
	t.Parallel()

	refusal := pauseRefusal(diskWritesLostPauseErr())
	require.ErrorIs(t, refusal, PauseRefusedDiskWritesLostError{})
	require.NotErrorIs(t, refusal, PauseQueueExhaustedError{})
	require.ErrorIs(t, pauseRefusalOf(fmt.Errorf("wrapped: %w", refusal)), PauseRefusedDiskWritesLostError{})

	foreign, err := status.New(codes.ResourceExhausted, "x").WithDetails(&errdetails.ErrorInfo{Reason: sandboxtypes.PauseRefusedDiskWritesLostReason, Domain: "example.com"})
	require.NoError(t, err)
	require.ErrorIs(t, pauseRefusal(foreign.Err()), PauseQueueExhaustedError{}, "another domain's detail is not the refusal")
}

// Only the detailed FailedPrecondition is the unsupported refusal; a plain
// one keeps today's handling, and ResourceExhausted stays the retryable one.
func TestPauseRefusal(t *testing.T) {
	t.Parallel()

	require.ErrorIs(t, pauseRefusal(unsupportedPauseErr()), PauseUnsupportedError{})
	require.ErrorIs(t, pauseRefusal(status.Error(codes.ResourceExhausted, "busy")), PauseQueueExhaustedError{})
	require.NoError(t, pauseRefusal(status.Error(codes.FailedPrecondition, "envd too old")), "a plain FailedPrecondition is not a refusal")

	other, err := status.New(codes.FailedPrecondition, "x").WithDetails(&errdetails.ErrorInfo{Reason: "SOMETHING_ELSE", Domain: sandboxtypes.PauseRefusalDomain})
	require.NoError(t, err)
	require.NoError(t, pauseRefusal(other.Err()), "another reason in the domain is not the refusal")
	require.NoError(t, pauseRefusal(status.Error(codes.Internal, "boom")))
	require.NoError(t, pauseRefusal(errors.New("not a status")))

	require.ErrorIs(t, pauseRefusalOf(fmt.Errorf("wrapped: %w", PauseUnsupportedError{})), PauseUnsupportedError{})
	require.ErrorIs(t, pauseRefusalOf(fmt.Errorf("wrapped: %w", PauseQueueExhaustedError{})), PauseQueueExhaustedError{})
	assert.NoError(t, pauseRefusalOf(errors.New("other")))
}

// A power-off keeps the envd refusal's type for every caller that does not
// tell the two apart, and is its own type for one that does.
func TestPauseRefusal_GuestPoweredOff(t *testing.T) {
	t.Parallel()

	st, err := status.New(codes.ResourceExhausted, "sandbox 'x' guest agent is not responding, please retry").WithDetails(
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_ENVD_UNRESPONSIVE, HttpStatus: 503},
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_GUEST_POWERED_OFF, HttpStatus: 503},
	)
	require.NoError(t, err)

	refusal := pauseRefusal(st.Err())
	require.ErrorIs(t, refusal, PauseRefusedGuestPoweredOffError{})
	require.ErrorIs(t, refusal, PauseRefusedEnvdUnresponsiveError{})
	require.ErrorIs(t, refusal, PauseQueueExhaustedError{})
	require.ErrorIs(t, pauseRefusalOf(fmt.Errorf("wrapped: %w", refusal)), PauseRefusedGuestPoweredOffError{})

	hungSt, err := status.New(codes.ResourceExhausted, "x").WithDetails(
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_ENVD_UNRESPONSIVE, HttpStatus: 503},
	)
	require.NoError(t, err)
	hung := pauseRefusal(hungSt.Err())
	require.ErrorIs(t, hung, PauseRefusedEnvdUnresponsiveError{})
	require.NotErrorIs(t, hung, PauseRefusedGuestPoweredOffError{})
}
