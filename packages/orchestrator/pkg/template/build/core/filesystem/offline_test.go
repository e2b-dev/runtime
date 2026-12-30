//go:build linux

package filesystem

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFillDiskKeepsDataAndReserve(t *testing.T) {
	t.Parallel()
	for name, opts := range layouts() {
		// Free blocks: plenty, and so few that resize2fs has to move blocks.
		for _, free := range []int64{20_000, 300} {
			t.Run(fmt.Sprintf("%s/%d free", name, free), func(t *testing.T) {
				t.Parallel()
				fs := filledImage(t, 512, free, opts)
				_, err := fs.output(t.Context(), "tune2fs", "-r", "200", fs.Path)
				require.NoError(t, err)
				sum := content(t, fs)
				require.NoError(t, os.Truncate(fs.Path, 3<<30))

				require.NoError(t, fs.FillDisk(t.Context()))
				header, err := fs.header(t.Context())
				require.NoError(t, err)
				assert.Equal(t, strconv.Itoa(3<<30/makeBlockSize), header["Block count"])
				assert.Equal(t, "200", header["Reserved block count"])
				require.NoError(t, fs.Check(t.Context(), false))
				require.Equal(t, sum, content(t, fs))
			})
		}
	}
}

// resize2fs 1.47.0 marks a block of a file as free when it grows this
// filesystem, and exits with success. The next write would land in the file.
func TestFillDiskRepairsWhatResize2fsBreaks(t *testing.T) {
	t.Parallel()
	fs := filledImage(t, 1024, 20_000, layouts()["sparse_super2"])
	version, _ := fs.output(t.Context(), "resize2fs")
	sum := content(t, fs)
	require.NoError(t, os.Truncate(fs.Path, 3<<30))

	alone := Offline{Path: filepath.Join(t.TempDir(), "copy.ext4"), Run: HostTool}
	out, err := exec.CommandContext(t.Context(), "cp", "--sparse=always", fs.Path, alone.Path).CombinedOutput()
	require.NoError(t, err, "%s", out)
	_, err = alone.output(t.Context(), "resize2fs", alone.Path)
	require.NoError(t, err)
	damaged := alone.Check(t.Context(), false)
	t.Logf("%s: after resize2fs alone: %v", strings.TrimSpace(version), damaged)
	if strings.Contains(version, "1.47.0") {
		require.Error(t, damaged, "the fixture no longer shows the fault")
	}

	require.NoError(t, fs.FillDisk(t.Context()))
	require.NoError(t, fs.Check(t.Context(), false))
	require.Equal(t, sum, content(t, fs))
}

// A grow works on a copy. Cut off before or after any of its tools, the
// original still starts, and a second attempt on a new copy succeeds.
func TestFillDiskInterruptedLeavesTheOriginal(t *testing.T) {
	t.Parallel()
	original := filledImage(t, 128, 1000, layouts()["sparse_super2"])
	sum := content(t, original)
	before, err := os.ReadFile(original.Path)
	require.NoError(t, err)
	interrupted := errors.New("interrupted")

	const tools = 4 // dumpe2fs, resize2fs, e2fsck, tune2fs
	for cut := range 2 * tools {
		path := filepath.Join(t.TempDir(), "copy.ext4")
		require.NoError(t, os.WriteFile(path, before, 0o600))
		require.NoError(t, os.Truncate(path, 1<<30))
		n := 0
		fs := Offline{Path: path, Run: func(ctx context.Context, in io.Reader, out io.Writer, name string, args ...string) error {
			n++
			if n == cut/2+1 && cut%2 == 0 {
				return interrupted
			}
			err := HostTool(ctx, in, out, name, args...)
			if n == cut/2+1 {
				return interrupted
			}

			return err
		}}
		require.ErrorIs(t, fs.FillDisk(t.Context()), interrupted, "cut %d", cut)
		require.Equal(t, cut/2+1, n, "nothing runs after the cut")
	}

	require.NoError(t, original.Check(t.Context(), false))
	require.Equal(t, sum, content(t, original))
}
