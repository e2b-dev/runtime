//go:build linux

package chroot

import (
	"os"

	"github.com/go-git/go-billy/v5"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/chrooted"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/nfsproxy/mountcache"
)

// wrappedFS is the filesystem a sandbox mounts. deny, when set, applies the
// mount's deny list to every operation before it reaches the chroot.
type wrappedFS struct {
	chroot    *chrooted.Chrooted
	deny      *denyFilter
	mountKey  mountcache.MountKey
	admission *mountcache.MountAdmission
}

func (f *wrappedFS) Create(filename string) (billy.File, error) {
	if err := f.deny.modify("create", filename, true, false); err != nil {
		return nil, err
	}

	result, err := f.chroot.Create(filename)

	return maybeWrap(result), err
}

func (f *wrappedFS) Open(filename string) (billy.File, error) {
	if _, err := f.deny.reach("open", filename, true); err != nil {
		return nil, err
	}

	result, err := f.chroot.Open(filename)

	return maybeWrap(result), err
}

func (f *wrappedFS) OpenFile(filename string, flag int, perm os.FileMode) (billy.File, error) {
	if flag&os.O_CREATE != 0 {
		if err := f.deny.modify("open", filename, true, false); err != nil {
			return nil, err
		}
	} else if _, err := f.deny.reach("open", filename, true); err != nil {
		return nil, err
	}

	result, err := f.chroot.OpenFile(filename, flag, perm)

	return maybeWrap(result), err
}

func (f *wrappedFS) Stat(filename string) (os.FileInfo, error) {
	if _, err := f.deny.reach("stat", filename, true); err != nil {
		return nil, err
	}

	return f.chroot.Stat(filename)
}

func (f *wrappedFS) Rename(oldpath, newpath string) error {
	if err := f.deny.modify("rename", oldpath, false, true); err != nil {
		return err
	}
	if err := f.deny.modify("rename", newpath, false, false); err != nil {
		return err
	}

	return f.chroot.Rename(oldpath, newpath)
}

func (f *wrappedFS) Remove(filename string) error {
	if err := f.deny.modify("remove", filename, false, false); err != nil {
		return err
	}

	return f.chroot.Remove(filename)
}

func (f *wrappedFS) Join(elem ...string) string {
	return f.chroot.Join(elem...)
}

func (f *wrappedFS) TempFile(dir, prefix string) (billy.File, error) {
	if err := f.deny.modify("createtemp", dir, true, false); err != nil {
		return nil, err
	}

	result, err := f.chroot.TempFile(dir, prefix)

	return maybeWrap(result), err
}

func (f *wrappedFS) ReadDir(path string) ([]os.FileInfo, error) {
	resolved, err := f.deny.reach("readdir", path, true)
	if err != nil {
		return nil, err
	}

	entries, err := f.chroot.ReadDir(path)
	if err != nil {
		return nil, err
	}

	return f.deny.visibleEntries(path, resolved, entries), nil
}

func (f *wrappedFS) MkdirAll(filename string, perm os.FileMode) error {
	if err := f.deny.modify("mkdir", filename, true, false); err != nil {
		return err
	}

	return f.chroot.MkdirAll(filename, perm)
}

func (f *wrappedFS) Lstat(filename string) (os.FileInfo, error) {
	if _, err := f.deny.reach("lstat", filename, false); err != nil {
		return nil, err
	}

	return f.chroot.Lstat(filename)
}

// Symlink is refused on a mount with a deny list: a link the client controls
// could be swapped between the check and its resolution and so reach a
// denied path.
func (f *wrappedFS) Symlink(target, link string) error {
	if f.deny.active() {
		return refusedError("symlink", link)
	}

	return f.chroot.Symlink(target, link)
}

func (f *wrappedFS) Readlink(link string) (string, error) {
	if err := f.deny.readlink(link); err != nil {
		return "", err
	}

	return f.chroot.Readlink(link)
}

func (f *wrappedFS) Chroot(_ string) (billy.Filesystem, error) {
	return nil, os.ErrPermission
}

func (f *wrappedFS) Root() string {
	return f.chroot.Root()
}

func (f *wrappedFS) NFSCacheMountKey() mountcache.MountKey {
	return f.mountKey
}

func (f *wrappedFS) NFSCacheMountAdmission() *mountcache.MountAdmission {
	return f.admission
}

var _ billy.Filesystem = (*wrappedFS)(nil)

func wrapChrooted(chroot *chrooted.Chrooted, deny *denyFilter, mountKey mountcache.MountKey, admission *mountcache.MountAdmission) *wrappedFS {
	return &wrappedFS{chroot: chroot, deny: deny, mountKey: mountKey, admission: admission}
}
