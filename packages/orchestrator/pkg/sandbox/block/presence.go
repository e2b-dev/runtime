package block

import (
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"unsafe"

	"github.com/edsrzf/mmap-go"
	"golang.org/x/sys/unix"
)

// presenceFile publishes which blocks of a cache file are readable: one bit
// per block in a file next to the cache file, mapped shared, that another
// process maps read-only. A bit is set after the block's bytes are in the
// cache and only ever goes from clear to set while the cache lives, so a
// reader that sees it set may read the block without asking, and a reader
// that sees it clear asks and is told once it is set. The file goes with the
// cache. Without it, an external handler asks the orchestrator for every
// chunk not listed at layout time, one round trip each.
type presenceFile struct {
	path  string
	m     mmap.MMap
	words []uint64
}

// PresenceFileSuffix is appended to a cache file's path to name its bitmap.
const PresenceFileSuffix = ".present"

// presenceFilesEnabled gates the bitmaps: only a node that runs an external
// page server has a reader for them, and every other node would pay a file,
// a mapping and a failure mode per cache for nothing.
var presenceFilesEnabled atomic.Bool

// EnablePresenceFiles makes every cache created from now on publish its
// bitmap. The orchestrator calls it once at startup when an external page
// server is usable on the node; a cache created before has no bitmap, which
// a reader handles by asking for every chunk.
func EnablePresenceFiles() { presenceFilesEnabled.Store(true) }

// newPresenceFile creates the bitmap, nil when bitmaps are off. Its pages are
// allocated before the mapping is touched, so a filesystem that cannot back
// them answers here with an error, never later with SIGBUS on a store.
func newPresenceFile(cachePath string, nblocks int64, allSet bool) (*presenceFile, error) {
	if !presenceFilesEnabled.Load() {
		return nil, nil
	}
	words := max((nblocks+63)/64, 1)
	size := words * 8
	path := cachePath + PresenceFileSuffix
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, fmt.Errorf("presence file: %w", err)
	}
	fail := func(what string, err error) (*presenceFile, error) {
		_ = f.Close()
		_ = os.Remove(path)

		return nil, fmt.Errorf("presence file %s: %w", what, err)
	}
	if err := allocate(f, size); err != nil {
		return fail("allocate", err)
	}
	m, err := mmap.MapRegion(f, int(size), mmap.RDWR, 0, 0)
	if err != nil {
		return fail("map", err)
	}
	// The mapping outlives the descriptor; nothing reads through it again.
	if err := f.Close(); err != nil {
		_ = m.Unmap()
		_ = os.Remove(path)

		return nil, fmt.Errorf("presence file close: %w", err)
	}
	p := &presenceFile{path: path, m: m, words: unsafe.Slice((*uint64)(unsafe.Pointer(&m[0])), words)}
	if allSet {
		for i := range p.words {
			atomic.StoreUint64(&p.words[i], ^uint64(0))
		}
	}

	return p, nil
}

// set publishes blocks [start, end) as readable. Call it after the bytes are
// in the cache: the store is a release and the reader's load an acquire.
func (p *presenceFile) set(start, end uint32) {
	if p == nil {
		return
	}
	for b := uint64(start); b < uint64(end); {
		w := b / 64
		if w >= uint64(len(p.words)) {
			return
		}
		lo := b % 64
		hi := min(uint64(64), lo+(uint64(end)-b))
		var mask uint64
		if hi-lo == 64 {
			mask = ^uint64(0)
		} else {
			mask = ((uint64(1) << (hi - lo)) - 1) << lo
		}
		atomic.OrUint64(&p.words[w], mask)
		b += hi - lo
	}
}

// allocate backs [0, size) of f with blocks through fallocate, or through a
// zero write where the filesystem has no fallocate, so a mapped store never
// faults on a hole.
func allocate(f *os.File, size int64) error {
	err := unix.Fallocate(int(f.Fd()), 0, 0, size)
	if err == nil {
		return nil
	}
	if !errors.Is(err, unix.EOPNOTSUPP) && !errors.Is(err, unix.ENOSYS) {
		return err
	}
	if _, err := f.WriteAt(make([]byte, size), 0); err != nil {
		return err
	}

	return nil
}

func (p *presenceFile) Close() error {
	if p == nil {
		return nil
	}
	err := p.m.Unmap()
	if rerr := os.Remove(p.path); rerr != nil && !os.IsNotExist(rerr) && err == nil {
		err = rerr
	}

	return err
}
