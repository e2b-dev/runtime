package team

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/auth/pkg/types"
)

// The allowance is free space on top of the content, inclusive.
func TestLimitDiskSize(t *testing.T) {
	t.Parallel()

	const (
		nodeMaxMB = int64(16777215)
		wireMaxMB = int64(2147483647)
		largest   = "16777215 MiB, the largest disk a sandbox can have"
	)
	for name, tt := range map[string]struct {
		allowanceMB, contentMB, requestedMB int64
		refused                             string
	}{
		"at the ceiling":                              {allowanceMB: 25600, contentMB: 3000, requestedMB: 28600},
		"above the ceiling":                           {allowanceMB: 25600, contentMB: 3000, requestedMB: 28601, refused: "28600 MiB"},
		"content alone above the allowance":           {allowanceMB: 512, contentMB: 30000, requestedMB: 30512},
		"no allowance":                                {contentMB: 3000, requestedMB: 3001, refused: "3000 MiB"},
		"the largest a node can do":                   {allowanceMB: wireMaxMB, contentMB: 3000, requestedMB: nodeMaxMB},
		"above the largest a node can do":             {allowanceMB: wireMaxMB, contentMB: 3000, requestedMB: nodeMaxMB + 1, refused: largest},
		"the largest a node can do, not allowed":      {allowanceMB: 25600, contentMB: 3000, requestedMB: nodeMaxMB, refused: "28600 MiB"},
		"the largest the API can report":              {allowanceMB: wireMaxMB, contentMB: 3000, requestedMB: wireMaxMB, refused: largest},
		"above the largest the API can report":        {allowanceMB: wireMaxMB, contentMB: 3000, requestedMB: wireMaxMB + 1, refused: largest},
		"the largest integer, whatever the allowance": {allowanceMB: 1<<63 - 1, contentMB: 0, requestedMB: 1<<63 - 1, refused: largest},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			apiErr := LimitDiskSize(&types.TeamLimits{MaxFreeDiskSizeMb: tt.allowanceMB}, tt.contentMB, tt.requestedMB)
			if tt.refused == "" {
				require.Nil(t, apiErr)

				return
			}
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadRequest, apiErr.Code)
			assert.Equal(t, "disk_size_above_limit", apiErr.ErrorCode)
			assert.Contains(t, apiErr.ClientMsg, tt.refused)
		})
	}
}
