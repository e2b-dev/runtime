package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The folders are made through the wrapper, so a change of where it keeps a
// build's objects fails here.
func TestRemoveCachedBuild(t *testing.T) {
	t.Parallel()

	root := t.TempDir()
	wrapper := &cache{rootPath: root, inner: newFileSystemStorage(t.TempDir(), "", nil)}
	removed := uuid.MustParse("a1b2c3d4-1111-4111-8111-11111111beef")
	kept := uuid.MustParse("a1b2c3d4-1111-4111-8111-11111111bee0")
	for _, id := range []uuid.UUID{removed, kept} {
		paths := Paths{BuildID: id.String()}
		_, err := wrapper.OpenBlob(t.Context(), paths.Snapfile())
		require.NoError(t, err)
		_, err = wrapper.OpenSeekable(t.Context(), paths.Memfile())
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(root, paths.Memfile(), "chunk"), []byte("data"), cacheFilePermissions))
	}
	longer, shorter := removed.String()+"0", removed.String()[:35]
	for _, name := range []string{longer, shorter} {
		require.NoError(t, os.Mkdir(filepath.Join(root, name), cacheDirPermissions))
	}

	require.NoError(t, RemoveCachedBuild(root, removed))

	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	var left []string
	for _, entry := range entries {
		left = append(left, entry.Name())
	}
	assert.ElementsMatch(t, []string{kept.String(), longer, shorter}, left)
	assert.FileExists(t, filepath.Join(root, Paths{BuildID: kept.String()}.Memfile(), "chunk"))
	require.NoError(t, RemoveCachedBuild(root, removed), "a folder that is not there is removed already")
}
