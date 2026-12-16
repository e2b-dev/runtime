//go:build linux

package chroot

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"strings"
	"syscall"

	"github.com/e2b-dev/infra/packages/shared/pkg/volumefilter"
)

// resolver is the part of the volume filesystem the filter needs to see
// where a path really leads once symlinks and ".." are followed.
type resolver interface {
	EvalSymlinks(name string) (string, error)
	Lstat(name string) (os.FileInfo, error)
}

// denyFilter applies a volume mount's deny list. A nil *denyFilter allows
// everything, so a mount without a deny list takes exactly the old code path.
//
// A denied path behaves as if it did not exist: reaching it fails with ENOENT
// (NFS3ERR_NOENT) and listings leave it out. Creating, removing or renaming
// it, or renaming a directory a denied path lies below, fails with EACCES
// (NFS3ERR_ACCES). Paths are checked both as written and as resolved, so a
// symlink or ".." cannot reach a denied path.
//
// The filter is built once per mount and never changes, and the mount cache
// keeps the filesystem of the first mount of a volume for the lifecycle, so
// every handle the cache resolves goes through the same filter.
type denyFilter struct {
	res   resolver
	rules *volumefilter.Rules
}

// newDenyFilter returns nil for an empty deny list, and an error when the list
// does not parse, so the mount fails closed.
func newDenyFilter(res resolver, deny []string) (*denyFilter, error) {
	rules, err := volumefilter.New(deny)
	if err != nil {
		return nil, err
	}
	if rules.Empty() {
		return nil, nil
	}

	return &denyFilter{res: res, rules: rules}, nil
}

func (f *denyFilter) active() bool {
	return f != nil && !f.rules.Empty()
}

func hiddenError(op, name string) error {
	return &os.PathError{Op: op, Path: name, Err: syscall.ENOENT}
}

func refusedError(op, name string) error {
	return &os.PathError{Op: op, Path: name, Err: syscall.EACCES}
}

// reach checks that name, and what it leads to when follow is set, is not
// denied. It returns the resolved path ("" when the filter is inactive). A
// denied path fails with ENOENT.
func (f *denyFilter) reach(op, name string, follow bool) (string, error) {
	if !f.active() {
		return "", nil
	}

	resolved, denied, err := f.check(name, follow)
	if err != nil {
		return "", err
	}
	if denied {
		return "", hiddenError(op, name)
	}

	return resolved, nil
}

// modify checks a path an operation is about to create, remove or replace.
// It fails with EACCES when the path is denied. With protectSubtree set it
// also fails when a denied path lies below name, so a rename cannot carry a
// denied subtree out from under its entry.
func (f *denyFilter) modify(op, name string, follow, protectSubtree bool) error {
	if !f.active() {
		return nil
	}

	resolved, denied, err := f.check(name, follow)
	if err != nil {
		return err
	}
	if denied {
		return refusedError(op, name)
	}
	if protectSubtree && (f.rules.ContainsDenied(name) || f.rules.ContainsDenied(resolved)) {
		return refusedError(op, name)
	}

	return nil
}

// check reports whether name is denied as written or as resolved, and the
// resolved path. Without follow the final component is not followed, as
// for lstat.
func (f *denyFilter) check(name string, follow bool) (resolved string, denied bool, err error) {
	if f.rules.Denied(name) {
		return "", true, nil
	}

	dir, base := splitName(name)
	if base == "" || base == "." || base == ".." {
		resolved, err := f.resolve(name)
		if err != nil {
			return "", false, err
		}

		return resolved, f.rules.Denied(resolved), nil
	}

	resolvedDir, err := f.resolve(dir)
	if err != nil {
		return "", false, err
	}

	at := path.Join(resolvedDir, base)
	if f.rules.Denied(at) {
		return "", true, nil
	}

	if !follow {
		return at, false, nil
	}

	info, err := f.res.Lstat(at)
	if err != nil || info.Mode()&os.ModeSymlink == 0 {
		return at, false, nil //nolint:nilerr // a missing final component is checked where it would be created
	}

	target, err := f.resolve(at)
	if err != nil {
		return "", false, err
	}

	return target, f.rules.Denied(target), nil
}

// resolve follows every symlink in name. A name that does not exist yet
// resolves through its deepest existing ancestor, so a path about to be
// created is checked where it will be created. A dangling symlink is refused
// rather than followed: creating through it could land on a denied path.
func (f *denyFilter) resolve(name string) (string, error) {
	resolved, err := f.res.EvalSymlinks(name)
	if err == nil {
		return resolved, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return "", err
	}

	if _, lerr := f.res.Lstat(name); lerr == nil {
		return "", err
	}

	dir, base := splitName(name)
	if base == "" || base == "." || base == ".." {
		return "", err
	}

	resolvedDir, err := f.resolve(dir)
	if err != nil {
		return "", err
	}

	return path.Join(resolvedDir, base), nil
}

// readlink checks a READLINK: the link must not be denied, and neither may
// the path it resolves to. A dangling link only reveals its own text.
func (f *denyFilter) readlink(name string) error {
	if !f.active() {
		return nil
	}

	at, err := f.reach("readlink", name, false)
	if err != nil {
		return err
	}

	target, err := f.res.EvalSymlinks(at)
	if err == nil && f.rules.Denied(target) {
		return hiddenError("readlink", name)
	}

	return nil
}

// visibleEntries drops the entries of directory dir (resolved to
// resolvedDir) that are denied.
func (f *denyFilter) visibleEntries(dir, resolvedDir string, entries []os.FileInfo) []os.FileInfo {
	if !f.active() {
		return entries
	}

	visible := entries[:0]
	for _, entry := range entries {
		if f.rules.Denied(path.Join(dir, entry.Name())) || f.rules.Denied(path.Join(resolvedDir, entry.Name())) {
			continue
		}
		visible = append(visible, entry)
	}

	return visible
}

// splitName splits name into its parent and final component without
// collapsing anything, so ".." stays for the resolver to follow physically.
func splitName(name string) (dir, base string) {
	trimmed := strings.TrimRight(name, "/")
	if trimmed == "" {
		return "/", ""
	}

	i := strings.LastIndex(trimmed, "/")
	if i < 0 {
		return "/", trimmed
	}
	if i == 0 {
		return "/", trimmed[1:]
	}

	return trimmed[:i], trimmed[i+1:]
}
