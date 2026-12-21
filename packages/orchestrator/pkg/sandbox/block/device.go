//go:build linux

package block

import (
	"context"
	"io"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// BytesNotAvailableError indicates the requested range is not yet cached.
type BytesNotAvailableError struct{}

func (BytesNotAvailableError) Error() string {
	return "The requested bytes are not available on the device"
}

type FramedReader interface {
	ReadAt(ctx context.Context, p []byte, off int64, ft *storage.FrameTable) (int, error)
}

type FramedSlicer interface {
	Slice(ctx context.Context, off, length int64, ft *storage.FrameTable) ([]byte, error)
}

// Slicer provides plain block reads (no FrameTable). Used by UFFD/NBD.
type Slicer interface {
	Slice(ctx context.Context, off, length int64) ([]byte, error)
	BlockSize() int64
}

// ViewSlicer returns a range as a view of the one mapping that holds it, or
// false when the range has to be read with ReadAt into the caller's buffer.
type ViewSlicer interface {
	SliceView(ctx context.Context, off, length int64) ([]byte, bool)
	ReadAt(ctx context.Context, p []byte, off int64) (int, error)
}

// CopyingSlicer is a source whose Slice can return a fresh copy instead of a
// view of a mapping; SliceCopies reports whether it does now.
type CopyingSlicer interface {
	SliceCopies() bool
}

type ReadonlyDevice interface {
	ReadAt(ctx context.Context, p []byte, off int64) (int, error)
	Size(ctx context.Context) (int64, error)
	io.Closer
	Slicer
	BlockSize() int64
	Header() *header.Header
	SwapHeader(h *header.Header)
}

type Device interface {
	ReadonlyDevice
	io.WriterAt
	WriteZeroesAt(off, length int64) (int, error)
}

// CachePeeker reports whether [off, off+length) is in the local cache,
// without triggering a remote fetch.
type CachePeeker interface {
	IsCached(ctx context.Context, off, length int64) bool
}

// SliceSessionStats accumulates across sequential blocks of one comparison.
// StoreLookups includes fallback retries, but not best-effort residency checks.
type SliceSessionStats struct {
	StoreLookups   int64
	ReusedReads    int64
	UnleasedCopies int64
	ReadRetries    int64
}

type SliceSessionProvider interface {
	BeginSliceSession(stats *SliceSessionStats) SliceSession
}

// A SliceSession shares state across reads of one block. The next call to
// Slice or Release may invalidate the returned bytes. Copy any bytes you
// need to keep before then. Call Release even if a read fails.
type SliceSession interface {
	Slicer
	Release()
}

// NodeLocalDevice is a device that can read a node-local diff: the diff of a
// build no storage holds, whose ranges are fetched from the one peer that has
// them until all are on this node.
type NodeLocalDevice interface {
	// NodeLocalDiffPending reports whether any range is still fetched
	// from that peer.
	NodeLocalDiffPending() bool
}

// NodeLocalDiffPending reports whether device reads a node-local diff that
// is still fetched from its peer. A device with none does not.
func NodeLocalDiffPending(device ReadonlyDevice) bool {
	nodeLocal, ok := device.(NodeLocalDevice)

	return ok && nodeLocal.NodeLocalDiffPending()
}

// ResidencyEnsurer is a source that can make a range of its cache file
// readable without handing the bytes out: a drained dedup cache waits for its
// drain, a plain cache fetches. A layout's EnsureRange prefers it to Slice,
// which for a source serving in flight from memory would return bytes the
// file does not hold yet.
type ResidencyEnsurer interface {
	EnsureResident(ctx context.Context, off, length int64) error
}

// PresenceFiler is a device that publishes which of its blocks are readable
// in a bitmap file another process maps; "" when it has none.
type PresenceFiler interface {
	PresenceFile() string
}

// DiffSource is what the diff/upload layer reads from. *Cache satisfies it
// directly; *MemfdCache wraps *Cache, waits for the background copy to complete
// and then delegates to *Cache.
type DiffSource interface {
	io.Closer
	ReadAt(b []byte, off int64) (int, error)
	Slice(off, length int64) ([]byte, error)
	Size() (int64, error)
	FileSize(ctx context.Context) (int64, error)
	BlockSize() int64
	Path(ctx context.Context) (string, error)
}
