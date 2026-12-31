//go:build linux

package chroot

import (
	"os"
	"time"

	"github.com/go-git/go-billy/v5"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/chrooted"
)

// wrappedChange applies the mount's deny list to SETATTR (chmod, chown,
// utimes): a denied path is not found.
type wrappedChange struct {
	c    *chrooted.Chrooted
	deny *denyFilter
}

func (w wrappedChange) Chmod(name string, mode os.FileMode) error {
	if _, err := w.deny.reach("chmod", name, true); err != nil {
		return err
	}

	return w.c.Chmod(name, mode)
}

func (w wrappedChange) Lchown(name string, uid, gid int) error {
	if _, err := w.deny.reach("lchown", name, false); err != nil {
		return err
	}

	return w.c.Lchown(name, uid, gid)
}

func (w wrappedChange) Chown(name string, uid, gid int) error {
	if _, err := w.deny.reach("chown", name, true); err != nil {
		return err
	}

	return w.c.Chown(name, uid, gid)
}

func (w wrappedChange) Chtimes(name string, atime time.Time, mtime time.Time) error {
	if _, err := w.deny.reach("chtimes", name, true); err != nil {
		return err
	}

	return w.c.Chtimes(name, atime, mtime)
}

var _ billy.Change = (*wrappedChange)(nil)

func wrapChange(c *chrooted.Chrooted, deny *denyFilter) *wrappedChange {
	return &wrappedChange{c: c, deny: deny}
}
