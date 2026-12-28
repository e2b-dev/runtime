package header

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

// The mapping of a header ends with a whole page, also when its size does not. A
// broken one can end anywhere, and has to be shown to be found.
func TestVisualizeStaysWithinTheSize(t *testing.T) {
	t.Parallel()

	id := uuid.New()
	layers := &map[uuid.UUID]struct{}{id: {}}
	for name, tt := range map[string]struct {
		mapped, size uint64
		want         string
	}{
		"whole blocks":              {mapped: 4 * PageSize, size: 4 * PageSize, want: "███\n█"},
		"one byte into a block":     {mapped: 4 * PageSize, size: 3*PageSize + 1, want: "███\n█"},
		"one byte short of a block": {mapped: 3 * PageSize, size: 3*PageSize - 1, want: "███"},
		"mapped past the size":      {mapped: 6 * PageSize, size: 2 * PageSize, want: "██"},
		"mapped short of the size":  {mapped: PageSize, size: 2 * PageSize, want: "█░"},
		"nothing":                   {},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tt.want, Visualize([]BuildMap{{Length: tt.mapped, BuildId: id}}, tt.size, PageSize, 3, nil, layers))
		})
	}
}
