//go:build linux

package block

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// A volume that fills up while a checkpoint folds its sealed cache back faults
// in the copy. The fold has to report that and keep the sealed blocks readable;
// if the guard regresses, the fault ends the whole test binary.
func TestFoldSealingOnAFullVolumeKeepsTheSealedBlocks(t *testing.T) {
	t.Parallel()

	const bs = int64(header.PageSize)
	dir := t.TempDir()
	sealed, err := NewCache(bs, bs, filepath.Join(dir, "sealed"), false)
	require.NoError(t, err)
	base, err := NewEmpty(bs, bs, uuid.Nil)
	require.NoError(t, err)
	overlay := NewOverlay(base, sealed)
	written := bytes.Repeat([]byte{7}, int(bs))
	_, err = overlay.WriteAt(written, 0)
	require.NoError(t, err)

	live, err := NewCache(bs, bs, filepath.Join(dir, "live"), false)
	require.NoError(t, err)
	_, err = overlay.SwapCache(live)
	require.NoError(t, err)
	// A page past the end of the file faults like one the volume cannot back.
	require.NoError(t, os.Truncate(filepath.Join(dir, "live"), 0))

	_, err = overlay.FoldSealing(t.Context())
	var backing *CacheBackingError
	require.ErrorAs(t, err, &backing)

	got := make([]byte, bs)
	_, err = overlay.ReadAt(t.Context(), got, 0)
	require.NoError(t, err)
	require.Equal(t, written, got)
	require.NoError(t, overlay.Close())
}
