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
	} {
		class := RefusalClass(refusal)
		require.NotEmpty(t, class, "%T", refusal)
		assert.Equal(t, refusal, RefusalFromClass(class))
	}

	assert.Empty(t, RefusalClass(PauseQueueExhaustedError{}))
	assert.Equal(t, PauseQueueExhaustedError{}, RefusalFromClass(""))
}
