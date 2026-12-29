package sandboxtypes

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDetach(t *testing.T) {
	t.Parallel()

	ended, cancel := context.WithCancel(t.Context())
	cancel()
	detached, done := Detach(ended)
	defer done()
	_, bounded := detached.Deadline()
	require.NoError(t, detached.Err())
	assert.False(t, bounded)

	detached, done = Detach(WithCompletionTimeout(ended, time.Minute))
	defer done()
	deadline, bounded := detached.Deadline()
	require.NoError(t, detached.Err())
	assert.True(t, bounded)
	assert.WithinDuration(t, time.Now().Add(time.Minute), deadline, 5*time.Second)
}
