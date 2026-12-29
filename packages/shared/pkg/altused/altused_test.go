package altused

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_Set(t *testing.T) {
	t.Parallel()

	t.Run("should replace the value the header has", func(t *testing.T) {
		t.Parallel()

		// Arrange
		header := http.Header{}
		header.Set(Header, `{"control_plane":["a.test"],"data_plane":["c.test"]}`)

		// Act
		err := Set(header, Hosts{ControlPlane: []string{"api.plane.test"}, DataPlane: []string{"sandbox.plane.test"}})

		// Assert
		require.NoError(t, err)
		assert.Len(t, header.Values(Header), 1)
		assert.JSONEq(t, `{"control_plane":["api.plane.test"],"data_plane":["sandbox.plane.test"]}`, header.Get(Header))
	})
}

func Test_Merge(t *testing.T) {
	t.Parallel()

	const ownHostsOnly = `{"control_plane":["api.plane.test"],"data_plane":["sandbox.plane.test"]}`

	tests := []struct {
		name     string
		value    string
		expected string
	}{
		{
			name:     "should name the hosts when the header has no value",
			value:    "",
			expected: ownHostsOnly,
		},
		{
			name:     "should name the hosts after the ones already named",
			value:    `{"control_plane":["a.test","b.test"],"data_plane":["c.test"]}`,
			expected: `{"control_plane":["a.test","b.test","api.plane.test"],"data_plane":["c.test","sandbox.plane.test"]}`,
		},
		{
			name:     "should replace a value without a data plane host",
			value:    `{"control_plane":["a.test"]}`,
			expected: ownHostsOnly,
		},
		{
			name:     "should replace a value without a control plane host",
			value:    `{"control_plane":[],"data_plane":["c.test"]}`,
			expected: ownHostsOnly,
		},
		{
			name:     "should replace a value that is not JSON",
			value:    "api.other.test",
			expected: ownHostsOnly,
		},
		{
			name:     "should replace a value with a list of the wrong type",
			value:    `{"control_plane":["a.test"],"data_plane":"c.test"}`,
			expected: ownHostsOnly,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Arrange
			header := http.Header{}
			if tt.value != "" {
				header.Set(Header, tt.value)
			}

			// Act
			Merge(header, Hosts{ControlPlane: []string{"api.plane.test"}, DataPlane: []string{"sandbox.plane.test"}})

			// Assert
			assert.Len(t, header.Values(Header), 1)
			assert.JSONEq(t, tt.expected, header.Get(Header))
		})
	}
}
