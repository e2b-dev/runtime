package metadata

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// The metadata object already exists when it is uploaded here, so the put has
// to tell a cache in front of the store to drop its older copy.
func TestUploadMetadataOverwrites(t *testing.T) {
	t.Parallel()

	var got storage.PutOptions
	blob := storage.NewMockBlob(t)
	blob.EXPECT().Put(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, _ []byte, opts ...storage.PutOption) error {
			got = storage.ApplyPutOptions(opts)

			return nil
		})
	store := storage.NewMockStorageProvider(t)
	store.EXPECT().OpenBlob(mock.Anything, storage.Paths{BuildID: "build"}.Metadata()).Return(blob, nil)

	require.NoError(t, UploadMetadata(t.Context(), store, Template{Template: TemplateMetadata{BuildID: "build"}}, nil))
	assert.True(t, got.Overwrite)
}

// A build's files are stored under the canonical form of its ID, which is how
// its own upload writes them. The rewrite goes to that folder whatever
// spelling the metadata carries.
func TestUploadMetadataWritesToTheFolderTheBuildIsStoredUnder(t *testing.T) {
	t.Parallel()

	blob := storage.NewMockBlob(t)
	blob.EXPECT().Put(mock.Anything, mock.Anything, mock.Anything).Return(nil)
	store := storage.NewMockStorageProvider(t)
	store.EXPECT().OpenBlob(mock.Anything, storage.Paths{BuildID: "550e8400-e29b-41d4-a716-446655440000"}.Metadata()).Return(blob, nil)

	require.NoError(t, UploadMetadata(t.Context(), store, Template{Template: TemplateMetadata{BuildID: "550E8400-E29B-41D4-A716-446655440000"}}, nil))
}
