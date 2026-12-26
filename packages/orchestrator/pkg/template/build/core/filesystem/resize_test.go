//go:build linux

package filesystem

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

// The file it writes is inode 12, the first one after those ext4 keeps for
// itself and lost+found.
func filledImage(t *testing.T, sizeMB, free int64, opts MakeOptions) Offline {
	t.Helper()
	requireTools(t, "mkfs.ext4", "dumpe2fs", "debugfs", "e2fsck", "tune2fs", "resize2fs")

	dir := t.TempDir()
	fs := Offline{Path: filepath.Join(dir, "rootfs.ext4"), Run: HostTool}
	require.NoError(t, Make(t.Context(), fs.Path, sizeMB, makeBlockSize, opts))
	content := filepath.Join(dir, "content")
	f, err := os.Create(content)
	require.NoError(t, err)
	_, err = io.CopyN(f, rand.Reader, (freeBlocks(t, fs)-free)*makeBlockSize)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	_, err = fs.output(t.Context(), "debugfs", "-w", "-R", "write "+content+" big", fs.Path)
	require.NoError(t, err)
	require.NoError(t, fs.Check(t.Context(), false))

	return fs
}

func freeBlocks(t *testing.T, fs Offline) int64 {
	t.Helper()
	header, err := fs.header(t.Context())
	require.NoError(t, err)
	blocks, err := strconv.ParseInt(header["Free blocks"], 10, 64)
	require.NoError(t, err)

	return blocks
}

func content(t *testing.T, fs Offline) string {
	t.Helper()
	out := filepath.Join(t.TempDir(), "out")
	_, err := fs.output(t.Context(), "debugfs", "-R", "dump big "+out, fs.Path)
	require.NoError(t, err)
	b, err := os.ReadFile(out)
	require.NoError(t, err)
	require.NotEmpty(t, b)

	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func layouts() map[string]MakeOptions {
	return map[string]MakeOptions{
		"sparse_super2": {InlineData: true},
		"online resize": {InlineData: true, OnlineResize: true},
	}
}

// What a build does to its filesystem: enlarge it, fill it, shrink it to the
// minimum, enlarge it again.
func TestBuildResizesKeepTheLayoutAndTheData(t *testing.T) {
	t.Parallel()
	for name, opts := range layouts() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fs := filledImage(t, 256, 2000, opts)
			sum := content(t, fs)
			verify := func(step string) {
				_, err := CheckIntegrity(t.Context(), fs.Path, true)
				require.NoError(t, err, step)
				require.NoError(t, fs.Check(t.Context(), false), step)
				require.Equal(t, sum, content(t, fs), step)
				if opts.OnlineResize {
					require.NoError(t, checkOnlineResize(t.Context(), fs.Path), step)
				}
			}
			_, err := Enlarge(t.Context(), fs.Path, 1<<30)
			require.NoError(t, err)
			verify("enlarge")
			_, err = Shrink(t.Context(), fs.Path)
			require.NoError(t, err)
			verify("shrink")
			_, err = Enlarge(t.Context(), fs.Path, 512<<20)
			require.NoError(t, err)
			verify("enlarge again")
		})
	}
}
