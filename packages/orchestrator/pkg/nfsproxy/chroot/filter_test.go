//go:build linux

package chroot

import (
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/go-git/go-billy/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/chrooted"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/nfsproxy/mountcache"
	"github.com/e2b-dev/infra/packages/shared/pkg/volumefilter"
)

// newDenyTestFS builds a volume with
//
//	public/a.md
//	finance/q4.md
//	hr/salaries.md, hr/handbook.md
//	public/to-finance -> ../finance         (symlinked directory)
//	public/to-q4      -> /finance/q4.md     (symlinked file)
//	public/dangling   -> /finance/new.md    (dangling, into a denied path)
//
// and returns it wrapped the way NFSHandler.Mount wraps a volume.
func newDenyTestFS(t *testing.T, deny []string) (*wrappedFS, string) {
	t.Helper()

	root := t.TempDir()
	for _, dir := range []string{"public", "finance", "hr"} {
		require.NoError(t, os.MkdirAll(filepath.Join(root, dir), 0o755))
	}
	for _, file := range []string{"public/a.md", "finance/q4.md", "hr/salaries.md", "hr/handbook.md"} {
		require.NoError(t, os.WriteFile(filepath.Join(root, file), []byte(file), 0o644))
	}
	require.NoError(t, os.Symlink("../finance", filepath.Join(root, "public/to-finance")))
	require.NoError(t, os.Symlink("/finance/q4.md", filepath.Join(root, "public/to-q4")))
	require.NoError(t, os.Symlink("/finance/new.md", filepath.Join(root, "public/dangling")))

	chroot, err := chrooted.Chroot(root)
	require.NoError(t, err)
	t.Cleanup(func() { _ = chroot.Close() })

	filter, err := newDenyFilter(chroot, deny)
	require.NoError(t, err)

	return wrapChrooted(chroot, filter, mountcache.MountKey{}, nil), root
}

func names(entries []os.FileInfo) []string {
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Name())
	}

	return out
}

func readAll(t *testing.T, f billy.File) string {
	t.Helper()

	data, err := io.ReadAll(f)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	return string(data)
}

func TestDenyFilterEmptyListIsPassthrough(t *testing.T) {
	t.Parallel()

	f, err := newDenyFilter(nil, nil)
	require.NoError(t, err)
	require.Nil(t, f)

	fs, _ := newDenyTestFS(t, nil)
	require.Nil(t, fs.deny)

	file, err := fs.Open("/finance/q4.md")
	require.NoError(t, err)
	assert.Equal(t, "finance/q4.md", readAll(t, file))

	entries, err := fs.ReadDir("/")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"public", "finance", "hr"}, names(entries))

	require.NoError(t, fs.Symlink("/finance", "/public/new-link"))
}

func TestDenyFilterInvalidListFailsClosed(t *testing.T) {
	t.Parallel()

	for _, entry := range []string{"", "/abs", "a/../b", "a//b", "./a", "a\x00b"} {
		_, err := newDenyFilter(nil, []string{entry})
		require.ErrorIs(t, err, volumefilter.ErrInvalidEntry, "%q", entry)
	}
}

func TestDenyFilter(t *testing.T) {
	t.Parallel()

	deny := []string{"finance", "hr/salaries.md"}
	fs, _ := newDenyTestFS(t, deny)

	t.Run("denied paths are not found", func(t *testing.T) {
		t.Parallel()

		for _, name := range []string{
			"/finance",
			"/finance/q4.md",
			"finance/q4.md",
			"/hr/salaries.md",
			"/public/../finance/q4.md",
			"/public/to-finance/q4.md", // through a symlinked directory
			"/public/to-q4",            // symlink whose target is denied
			"/public/dangling",         // dangling link into a denied path
		} {
			_, err := fs.Stat(name)
			require.ErrorIs(t, err, syscall.ENOENT, "stat %s", name)

			_, err = fs.Open(name)
			require.ErrorIs(t, err, syscall.ENOENT, "open %s", name)

			_, err = fs.OpenFile(name, os.O_RDWR, 0)
			require.ErrorIs(t, err, syscall.ENOENT, "openfile %s", name)
		}

		for _, name := range []string{"/finance", "/finance/q4.md", "/hr/salaries.md", "/public/to-finance/q4.md"} {
			_, err := fs.Lstat(name)
			require.ErrorIs(t, err, syscall.ENOENT, "lstat %s", name)
		}

		_, err := fs.ReadDir("/finance")
		require.ErrorIs(t, err, syscall.ENOENT)
		_, err = fs.ReadDir("/public/to-finance")
		require.ErrorIs(t, err, syscall.ENOENT)
	})

	t.Run("links into denied paths cannot be read", func(t *testing.T) {
		t.Parallel()

		_, err := fs.Lstat("/public/to-q4")
		require.NoError(t, err, "the link itself is visible to lstat")

		_, err = fs.Readlink("/public/to-q4")
		require.ErrorIs(t, err, syscall.ENOENT)
		_, err = fs.Readlink("/public/to-finance")
		require.ErrorIs(t, err, syscall.ENOENT)

		target, err := fs.Readlink("/public/dangling")
		require.NoError(t, err, "a dangling link only reveals its own text")
		assert.Equal(t, "/finance/new.md", target)
	})

	t.Run("everything else is untouched", func(t *testing.T) {
		t.Parallel()

		file, err := fs.Open("/public/a.md")
		require.NoError(t, err)
		assert.Equal(t, "public/a.md", readAll(t, file))

		for _, name := range []string{"/", "/public", "/hr", "/hr/handbook.md", "/fin", "/Finance"} {
			_, err := fs.Lstat(name)
			if name == "/fin" || name == "/Finance" {
				require.ErrorIs(t, err, os.ErrNotExist, name)

				continue
			}
			require.NoError(t, err, name)
		}
	})

	t.Run("listings omit denied entries", func(t *testing.T) {
		t.Parallel()

		entries, err := fs.ReadDir("/")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"public", "hr"}, names(entries))

		entries, err = fs.ReadDir("/hr")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"handbook.md"}, names(entries))

		entries, err = fs.ReadDir("/public")
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{"a.md", "to-finance", "to-q4", "dangling"}, names(entries))
	})

	t.Run("writes to denied paths are refused", func(t *testing.T) {
		t.Parallel()

		fs, root := newDenyTestFS(t, deny)

		_, err := fs.Create("/finance/new.md")
		require.ErrorIs(t, err, syscall.EACCES)
		_, err = fs.Create("/public/to-finance/new.md")
		require.ErrorIs(t, err, syscall.EACCES)
		_, err = fs.Create("/public/dangling")
		require.Error(t, err, "creating through a dangling link into a denied path")
		_, err = fs.OpenFile("/hr/salaries.md", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
		require.ErrorIs(t, err, syscall.EACCES)
		require.ErrorIs(t, fs.MkdirAll("/finance/2027", 0o755), syscall.EACCES)
		_, err = fs.TempFile("/finance", "tmp")
		require.ErrorIs(t, err, syscall.EACCES)
		require.ErrorIs(t, fs.Remove("/hr/salaries.md"), syscall.EACCES)
		require.ErrorIs(t, fs.Rename("/hr/salaries.md", "/public/s.md"), syscall.EACCES)
		require.ErrorIs(t, fs.Rename("/public/a.md", "/hr/salaries.md"), syscall.EACCES)
		require.ErrorIs(t, fs.Rename("/public/a.md", "/finance/a.md"), syscall.EACCES)
		require.ErrorIs(t, fs.Rename("/hr", "/hr2"), syscall.EACCES, "moving a directory with a denied path below it")
		require.ErrorIs(t, fs.Symlink("/finance", "/public/new-link"), syscall.EACCES)

		ch := wrapChange(fs.chroot, fs.deny)
		require.ErrorIs(t, ch.Chmod("/hr/salaries.md", 0o600), syscall.ENOENT)
		require.ErrorIs(t, ch.Chown("/public/to-q4", 0, 0), syscall.ENOENT)

		data, err := os.ReadFile(filepath.Join(root, "hr/salaries.md"))
		require.NoError(t, err)
		assert.Equal(t, "hr/salaries.md", string(data), "the denied file is untouched")
		_, err = os.Stat(filepath.Join(root, "finance/new.md"))
		require.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("allowed writes still work", func(t *testing.T) {
		t.Parallel()

		fs, _ := newDenyTestFS(t, deny)

		file, err := fs.Create("/public/new.md")
		require.NoError(t, err)
		require.NoError(t, file.Close())
		require.NoError(t, fs.MkdirAll("/public/x/y", 0o755))
		require.NoError(t, fs.Rename("/public/new.md", "/public/x/y/new.md"))
		require.NoError(t, fs.Remove("/public/x/y/new.md"))

		file, err = fs.Create("/hr/notes.md")
		require.NoError(t, err)
		require.NoError(t, file.Close())
	})
}

func TestSplitName(t *testing.T) {
	t.Parallel()

	for name, want := range map[string][2]string{
		"":       {"/", ""},
		"/":      {"/", ""},
		"a":      {"/", "a"},
		"/a":     {"/", "a"},
		"/a/b/":  {"/a", "b"},
		"/a/../": {"/a", ".."},
	} {
		dir, base := splitName(name)
		assert.Equal(t, want, [2]string{dir, base}, name)
	}
}
