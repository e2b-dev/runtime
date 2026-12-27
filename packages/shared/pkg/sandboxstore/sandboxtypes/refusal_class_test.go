package sandboxtypes

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every refusal a waiter can be told about reads back as itself, so a
// replica that joined a pause sees the refusal the one that ran it saw.
func TestRefusalClass_RoundTrip(t *testing.T) {
	t.Parallel()

	for _, refusal := range []error{
		PauseRefusedCheckpointInProgressError{},
		PauseRefusedGuestPoweredOffError{},
		PauseRefusedEnvdUnresponsiveError{},
		PauseUnsupportedError{},
		PauseRefusedDiskWritesLostError{},
	} {
		class := RefusalClass(refusal)
		require.NotEmpty(t, class, "%T", refusal)
		assert.Equal(t, refusal, RefusalFromClass(class))
	}

	require.NotErrorIs(t, PauseRefusedDiskWritesLostError{}, PauseQueueExhaustedError{}, "a caller that retries a busy node must not take it for one")
	assert.Empty(t, RefusalClass(PauseQueueExhaustedError{}))
	assert.Equal(t, PauseQueueExhaustedError{}, RefusalFromClass(""))
}

// A token this build does not know is a busy node to its callers, and goes on
// unchanged to a reader that knows it.
func TestRefusalClass_UnknownTokenIsHandedOn(t *testing.T) {
	t.Parallel()

	refusal := RefusalFromClass("a_later_refusal")
	require.ErrorIs(t, refusal, PauseQueueExhaustedError{})
	for _, class := range refusalClasses {
		require.NotErrorIs(t, refusal, class.refusal, class.token)
	}
	assert.Equal(t, "a_later_refusal", RefusalClass(&RestoredTransitionError{Refusal: refusal}))
	assert.Equal(t, "a_later_refusal", TransitionOutcomeOf(&RestoredTransitionError{Refusal: refusal}).RefusalClass)
}
