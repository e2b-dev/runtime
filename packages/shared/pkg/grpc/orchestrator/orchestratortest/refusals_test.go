package orchestratortest

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The package registers the types of the recorded details itself, so that its
// users do not depend on what else they import.
func TestStartGrowRefusals(t *testing.T) {
	t.Parallel()

	refusals, err := StartGrowRefusals()
	require.NoError(t, err)
	require.Contains(t, refusals, "no tools")
	assert.Len(t, refusals["no tools"].GetDetails(), 1)
}
