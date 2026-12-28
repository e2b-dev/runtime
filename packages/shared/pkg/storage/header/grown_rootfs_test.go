package header

import (
	"fmt"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestGrownRootfsHeader(t *testing.T) {
	t.Parallel()

	const (
		blockSize  = int64(PageSize)
		sourceSize = 4 * blockSize
		grownSize  = 8 * blockSize
	)
	sourceID, grownID := uuid.New(), uuid.New()
	source, err := NewHeader(NewTemplateMetadata(sourceID, uint64(blockSize), uint64(sourceSize)), nil)
	require.NoError(t, err)

	diff := NewDiffMetadata(blockSize, roaring.BitmapOf(4), roaring.BitmapOf(5, 6, 7))
	grown, err := diff.ToResizedDiffHeader(t.Context(), source, grownID, uint64(grownSize))
	require.NoError(t, err)
	require.Equal(t, uint64(sourceSize), source.Metadata.Size)
	require.Equal(t, uint64(grownSize), grown.Metadata.Size)
	require.NoError(t, grown.Mapping.Validate(grown.Metadata.Size, PageSize))

	for offset, buildID := range map[int64]uuid.UUID{
		2 * blockSize: sourceID,
		4 * blockSize: grownID,
		6 * blockSize: uuid.Nil,
	} {
		mapping, err := grown.GetShiftedMapping(t.Context(), offset)
		require.NoError(t, err)
		require.Equal(t, buildID, mapping.BuildId)
	}
}

// A header from before NormalizeFixVersion only gets a warning about a mapping
// that does not add up. For a disk that has grown that would hide a hole.
func TestResizedHeaderIsStrictForEveryVersion(t *testing.T) {
	t.Parallel()

	const blockSize = int64(PageSize)
	for _, version := range []uint64{1, NormalizeFixVersion - 1, NormalizeFixVersion, MetadataVersionV5} {
		t.Run(fmt.Sprintf("version %d", version), func(t *testing.T) {
			t.Parallel()
			metadata := NewTemplateMetadata(uuid.New(), uint64(blockSize), uint64(4*blockSize))
			metadata.Version = version
			source, err := NewHeader(metadata, nil)
			require.NoError(t, err)

			covered := NewDiffMetadata(blockSize, roaring.BitmapOf(4), roaring.BitmapOf(5, 6, 7))
			grown, err := covered.ToDiffHeader(t.Context(), source.Resized(uint64(8*blockSize)), uuid.New())
			require.NoError(t, err)
			require.Equal(t, uint64(8*blockSize), grown.Metadata.Size)
			require.NoError(t, grown.Mapping.Validate(grown.Metadata.Size, PageSize))

			gap := NewDiffMetadata(blockSize, roaring.BitmapOf(4), roaring.BitmapOf(5, 7))
			_, err = gap.ToDiffHeader(t.Context(), source.Resized(uint64(8*blockSize)), uuid.New())
			require.Error(t, err)
		})
	}
}
