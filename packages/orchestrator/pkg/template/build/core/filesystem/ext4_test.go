//go:build linux

package filesystem

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Make requires a block size >= inodesRatio; 4 KiB is what the rootfs uses.
const makeBlockSize = 4096

// TestMakeKeepsDirIndex guards the htree directory index against a "^dir_index"
// finding its way back into the feature list, which mkfs.ext4 would accept
// silently.
func TestMakeKeepsDirIndex(t *testing.T) {
	t.Parallel()

	requireTools(t, "mkfs.ext4", "dumpe2fs")

	rootfsPath := filepath.Join(t.TempDir(), "rootfs.ext4")
	require.NoError(t, Make(t.Context(), rootfsPath, 64, makeBlockSize, MakeOptions{InlineData: true}))

	features := filesystemFeatures(t, rootfsPath)
	assert.Contains(t, features, "dir_index", "mkfs.ext4 feature set %v", features)
}

// TestMakeInlineData covers both states of the option against the real
// mkfs.ext4. The off case is the one that would otherwise rot into an option
// that switches nothing.
func TestMakeInlineData(t *testing.T) {
	t.Parallel()

	requireTools(t, "mkfs.ext4", "dumpe2fs")

	tests := []struct {
		name string
		opts MakeOptions
		want bool
	}{
		{name: "kept when enabled", opts: MakeOptions{InlineData: true}, want: true},
		{name: "left out when disabled", opts: MakeOptions{}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			rootfsPath := filepath.Join(t.TempDir(), "rootfs.ext4")
			require.NoError(t, Make(t.Context(), rootfsPath, 64, makeBlockSize, tc.opts))

			features := filesystemFeatures(t, rootfsPath)
			if tc.want {
				assert.Contains(t, features, "inline_data", "mkfs.ext4 feature set %v", features)
			} else {
				assert.NotContains(t, features, "inline_data", "mkfs.ext4 feature set %v", features)
			}
		})
	}
}

func TestMakeOnlineResize(t *testing.T) {
	t.Parallel()

	requireTools(t, "mkfs.ext4", "dumpe2fs")

	for name, online := range map[string]bool{"off": false, "on": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rootfsPath := filepath.Join(t.TempDir(), "rootfs.ext4")
			require.NoError(t, Make(t.Context(), rootfsPath, 64, makeBlockSize, MakeOptions{OnlineResize: online}))

			features := filesystemFeatures(t, rootfsPath)
			assert.Equal(t, !online, strings.Contains(" "+strings.Join(features, " ")+" ", " sparse_super2 "), "%v", features)
			assert.Contains(t, features, "resize_inode", "the reserve online growth uses")
		})
	}
}

// TestMountErrorCarriesMountOutput runs Mount against a stub mount that fails
// the way util-linux does when it cannot set up a loop device. Not parallel:
// t.Setenv puts the stub first on PATH for the whole process.
func TestMountErrorCarriesMountOutput(t *testing.T) {
	binDir := t.TempDir()
	stub := "#!/bin/sh\necho \"mount: $4: failed to setup loop device for $3.\" >&2\nexit 32\n"
	require.NoError(t, os.WriteFile(filepath.Join(binDir, "mount"), []byte(stub), 0o755))
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	err := Mount(t.Context(), "/images/rootfs.ext4", "/mnt/rootfs")

	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	assert.Equal(t, 32, exitErr.ExitCode())
	assert.ErrorContains(t, err, "mount: /mnt/rootfs: failed to setup loop device for /images/rootfs.ext4.")
}

func requireTools(t *testing.T, tools ...string) {
	t.Helper()

	for _, tool := range tools {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("requires %s to inspect an ext4 filesystem: %v", tool, err)
		}
	}
}

// filesystemFeatures returns the feature names dumpe2fs reports for the image.
func filesystemFeatures(t *testing.T, rootfsPath string) []string {
	t.Helper()

	cmd := exec.CommandContext(t.Context(), "dumpe2fs", "-h", rootfsPath)
	// The parser below relies on dumpe2fs's English field names.
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	output, err := cmd.Output()
	require.NoError(t, err, "dumpe2fs -h %s", rootfsPath)

	const prefix = "Filesystem features:"
	for line := range strings.Lines(string(output)) {
		if after, ok := strings.CutPrefix(strings.TrimSpace(line), prefix); ok {
			return strings.Fields(after)
		}
	}

	require.Failf(t, "no features line", "no %q line in dumpe2fs output:\n%s", prefix, output)

	return nil
}

func TestParseFreeBlocks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    string
		expected int64
		wantErr  bool
	}{
		{
			name: "sums group counters instead of stale superblock",
			input: `Free blocks:              50000
 Group  0: block bitmap at 1, inode bitmap at 2, inode table at 3
           28629 free blocks, 100 free inodes, 1 used directory
 Group  1: block bitmap at 4, inode bitmap at 5, inode table at 6
           28639 free blocks, 100 free inodes, 1 used directory
`,
			expected: 57268,
		},
		{
			name: "supports singular block counter",
			input: ` Group  0: block bitmap at 1, inode bitmap at 2, inode table at 3
           1 free block, 1 free inode, 1 used directory
`,
			expected: 1,
		},
		{
			name: "rejects incomplete group output",
			input: ` Group  0: block bitmap at 1, inode bitmap at 2, inode table at 3
           10 free blocks, 100 free inodes, 1 used directory
 Group  1: block bitmap at 4, inode bitmap at 5, inode table at 6
`,
			wantErr: true,
		},
		{
			name:    "rejects global counter without block groups",
			input:   "Free blocks:              50000\n",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			result, err := parseFreeBlocks(tc.input)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.expected, result)
			}
		})
	}
}

func TestParseReservedBlocks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		input    string
		expected int64
		wantErr  bool
	}{
		{
			name:     "standard debugfs output",
			input:    "Block count:              131072\nReserved block count:     6553\nFree blocks:              120000\n",
			expected: 6553,
		},
		{
			name:     "zero reserved blocks",
			input:    "Reserved block count:     0\n",
			expected: 0,
		},
		{
			name:    "missing reserved blocks",
			input:   "Block count:              131072\nFree blocks:              120000\n",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			result, err := parseReservedBlocks(tc.input)
			if tc.wantErr {
				assert.Error(t, err)
			} else {
				require.NoError(t, err)
				assert.Equal(t, tc.expected, result)
			}
		})
	}
}

// The host's mke2fs.conf decides what an option that is left out means.
func TestMakeOnlineResizeWhateverTheHostsDefaults(t *testing.T) { //nolint:paralleltest // sets MKE2FS_CONFIG
	requireTools(t, "mkfs.ext4", "dumpe2fs", "tune2fs")
	for name, defaults := range map[string]struct{ base, ext4 string }{
		"sparse_super2 on": {base: "sparse_super,large_file,filetype,resize_inode,dir_index,ext_attr", ext4: "sparse_super2"},
		"no resize_inode":  {base: "sparse_super,large_file,filetype,dir_index,ext_attr", ext4: "^resize_inode"},
	} {
		t.Run(name, func(t *testing.T) { //nolint:paralleltest // sets MKE2FS_CONFIG
			conf := filepath.Join(t.TempDir(), "mke2fs.conf")
			require.NoError(t, os.WriteFile(conf, fmt.Appendf(nil, `[defaults]
	base_features = %s
	default_mntopts = acl,user_xattr
	blocksize = 4096
	inode_size = 256
	inode_ratio = 16384
[fs_types]
	ext4 = {
		features = has_journal,extent,huge_file,flex_bg,metadata_csum,64bit,dir_nlink,extra_isize,%s
	}
`, defaults.base, defaults.ext4), 0o600))
			t.Setenv("MKE2FS_CONFIG", conf)

			rootfsPath := filepath.Join(t.TempDir(), "rootfs.ext4")
			require.NoError(t, Make(t.Context(), rootfsPath, 64, makeBlockSize, MakeOptions{OnlineResize: true}))
			assert.NotContains(t, filesystemFeatures(t, rootfsPath), "sparse_super2")

			out, err := exec.CommandContext(t.Context(), "tune2fs", "-O", "^resize_inode", rootfsPath).CombinedOutput()
			require.NoError(t, err, "%s", out)
			assert.ErrorContains(t, checkOnlineResize(t.Context(), rootfsPath), "cannot grow while mounted")
		})
	}
}
