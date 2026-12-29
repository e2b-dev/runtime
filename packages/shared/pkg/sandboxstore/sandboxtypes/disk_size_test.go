package sandboxtypes

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWithDiskSize(t *testing.T) {
	t.Parallel()

	record := Sandbox{TotalDiskSizeMB: 1024, DiskResizes: []DiskResize{{SizeMB: 4096}, {ID: "asked", SizeMB: 8192}, {ID: "asked too", SizeMB: 2048}}}
	for name, tt := range map[string]struct {
		sizeMB int64
		want   []DiskResize
	}{
		"nothing grew":                   {sizeMB: 1024},
		"the first grew":                 {sizeMB: 4096, want: []DiskResize{{SizeMB: 4096}}},
		"all grew, the largest at last":  {sizeMB: 8192, want: []DiskResize{{SizeMB: 8192}}},
		"something else grew it further": {sizeMB: MaxDiskSizeMB, want: []DiskResize{{SizeMB: 8192}}},
	} {
		got, err := record.WithDiskSize(tt.sizeMB)
		require.NoError(t, err, name)
		assert.Equal(t, tt.sizeMB, got.TotalDiskSizeMB, name)
		assert.Equal(t, tt.want, got.DiskResizes, name)
		assert.False(t, got.DiskSizeInDoubt(), name)
	}

	for name, sizeMB := range map[string]int64{"none": 0, "negative": math.MinInt64, "smaller": 1023, "too large": MaxDiskSizeMB + 1} {
		got, err := record.WithDiskSize(sizeMB)
		require.ErrorIs(t, err, ErrDiskSizeRefused, name)
		assert.Equal(t, record, got, name)
	}
	assert.Len(t, record.DiskResizes, 3, "the record it is asked of is left alone")
	assert.True(t, record.DiskSizeInDoubt())
}
