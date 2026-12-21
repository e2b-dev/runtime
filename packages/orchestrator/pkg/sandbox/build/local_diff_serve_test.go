package build

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
)

// servingSource is a DiffSource that offers its own descriptor and residency,
// the way a dedup cache mid-drain does, and counts what the diff forwards.
type servingSource struct {
	headerSwapBytesSource

	file    *os.File
	ensured []int64
	sliced  int
}

func (s *servingSource) ServeFile(context.Context) (*os.File, error) { return s.file, nil }

func (s *servingSource) EnsureResident(_ context.Context, off, _ int64) error {
	s.ensured = append(s.ensured, off)

	return nil
}

func (s *servingSource) Slice(off, length int64) ([]byte, error) {
	s.sliced++

	return s.headerSwapBytesSource.Slice(off, length)
}

// A source that offers no descriptor and no residency: the diff opens the
// serve path and slices, as before the seams existed.
type plainSource struct {
	headerSwapBytesSource

	path   string
	sliced int
}

func (s *plainSource) Path(context.Context) (string, error) { return s.path, nil }

func (s *plainSource) Slice(off, length int64) ([]byte, error) {
	s.sliced++

	return s.headerSwapBytesSource.Slice(off, length)
}

func TestLocalDiffForwardsServeFileAndResidencyToTheSource(t *testing.T) {
	t.Parallel()

	f, err := os.CreateTemp(t.TempDir(), "memfd")
	require.NoError(t, err)
	t.Cleanup(func() { _ = f.Close() })
	src := &servingSource{file: f}
	diff, err := NewLocalDiffFromCache(DiffStoreKey("serving"), src)
	require.NoError(t, err)

	got, err := diff.(ServeFiler).ServeFile(t.Context())
	require.NoError(t, err)
	require.Same(t, f, got, "the source's own descriptor, not an open of its path")

	require.NoError(t, diff.(block.ResidencyEnsurer).EnsureResident(t.Context(), 4096, 4096))
	require.Equal(t, []int64{4096}, src.ensured)
	require.Zero(t, src.sliced, "residency does not go through Slice when the source can say so")
}

func TestLocalDiffWithoutTheSeamsOpensThePathAndSlices(t *testing.T) {
	t.Parallel()

	path := t.TempDir() + "/plain"
	require.NoError(t, os.WriteFile(path, make([]byte, 2*testBlockSize), 0o644))
	src := &plainSource{headerSwapBytesSource: headerSwapBytesSource{data: make([]byte, 2*testBlockSize)}, path: path}
	diff, err := NewLocalDiffFromCache(DiffStoreKey("plain"), src)
	require.NoError(t, err)

	got, err := diff.(ServeFiler).ServeFile(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = got.Close() })
	require.Equal(t, path, got.Name())

	require.NoError(t, diff.(block.ResidencyEnsurer).EnsureResident(t.Context(), 0, testBlockSize))
	require.Equal(t, 1, src.sliced, "without a residency seam the diff slices to fetch")

	err = (&localDiff{cache: &headerSwapUnavailableSource{size: testBlockSize}}).EnsureResident(t.Context(), 0, testBlockSize)
	var bna block.BytesNotAvailableError
	require.ErrorAs(t, err, &bna)
}
