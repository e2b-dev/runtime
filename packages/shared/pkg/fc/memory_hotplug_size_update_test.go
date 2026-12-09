package fc

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/fc/models"
)

// Firecracker refuses a body without requested_size_mib, so a request for 0 MiB, boot RAM only,
// must still carry the field; firecracker.yml marks it x-omitempty: false for the generated model.
func TestMemoryHotplugSizeUpdateSendsZero(t *testing.T) {
	t.Parallel()
	b, err := json.Marshal(&models.MemoryHotplugSizeUpdate{RequestedSizeMib: 0})
	require.NoError(t, err)
	assert.JSONEq(t, `{"requested_size_mib":0}`, string(b))
}
