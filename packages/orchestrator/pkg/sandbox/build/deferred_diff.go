//go:build linux

package build

import (
	"context"
	"errors"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// ErrDeferredSealFailed marks a deferred rootfs seal that failed. The seal runs
// exactly once, so the failure is permanent: the promise stays settled with this
// error and every subsequent data-bearing method on the diff returns it. Callers
// such as the pause-upload retry loop match on it to stop retrying a diff that
// can never materialize (rather than burning the whole retry budget on it).
var ErrDeferredSealFailed = errors.New("deferred rootfs seal failed")

// deferredDiff is a Diff whose backing data is produced asynchronously. It is
// returned synchronously from a pause that seals the rootfs in the background:
// the cache key and block size are known up front (so DiffStore.Add and the
// upload's compress-config validation work immediately), while every data-
// bearing method blocks on the inner promise until the background seal resolves
// the real Diff.
//
// The producer MUST always resolve the promise — with the sealed Diff on success
// or an error on failure — otherwise the data methods (and Close) block forever.
type deferredDiff struct {
	cacheKey  DiffStoreKey
	blockSize int64
	inner     *utils.SetOnce[Diff]
	// Where the sealed diff will live and how large it will be, when the
	// producer knows that up front. An external page server reads the file
	// as the seal fills it, asking EnsureRange (which waits on the seal) for
	// each range first, so these must not block.
	cachePath string
	size      int64
	hinted    bool
}

var (
	_ Diff                = (*deferredDiff)(nil)
	_ block.PresenceFiler = (*deferredDiff)(nil)
)

// NewDeferredDiff wraps a promise of a Diff. cacheKey and blockSize are the
// synchronously-known identity of the diff; inner is resolved by the background
// sealer with the materialized Diff (or an error).
func NewDeferredDiff(cacheKey DiffStoreKey, blockSize int64, inner *utils.SetOnce[Diff]) Diff {
	return &deferredDiff{
		cacheKey:  cacheKey,
		blockSize: blockSize,
		inner:     inner,
	}
}

// NewDeferredDiffAt is NewDeferredDiff for a producer that already knows the
// cache file the seal writes and its final size: ServePath and Size answer
// without waiting on the seal, for a layout handed to an external page
// server while the file fills. CachePath still waits: the upload and the
// disk admission read the file through it and rely on it as the seal gate.
func NewDeferredDiffAt(cacheKey DiffStoreKey, blockSize int64, cachePath string, size int64, inner *utils.SetOnce[Diff]) Diff {
	return &deferredDiff{
		cacheKey:  cacheKey,
		blockSize: blockSize,
		inner:     inner,
		cachePath: cachePath,
		size:      size,
		hinted:    true,
	}
}

// PresenceFile is the sealed diff's bitmap, and nothing before the seal.
// The producer's cache sets a block's bit as soon as the block is written,
// but the seal can still fail after that, and one of the ways it fails
// leaves blocks that were written wrong. A reader that waits on the seal,
// as every read through this diff does, never sees them. A page server that
// was told the bits would read those blocks straight from the file. So a
// layout taken before the seal names no bitmap: the page server asks for
// each chunk, and that request waits on the seal like any other read.
func (d *deferredDiff) PresenceFile() string {
	if !d.sealed() {
		return ""
	}
	inner, err := d.inner.Result()
	if err != nil {
		return ""
	}
	if p, ok := inner.(block.PresenceFiler); ok {
		return p.PresenceFile()
	}

	return ""
}

func (d *deferredDiff) CacheKey() DiffStoreKey {
	return d.cacheKey
}

func (d *deferredDiff) BlockSize() int64 {
	return d.blockSize
}

// sealed reports, without blocking, whether the background seal has resolved the
// promise (with the materialized diff or an error). Cache eviction uses it to
// skip a not-yet-sealed diff rather than block on the data methods (which wait
// on the seal) or evict a fresh, still-in-flight snapshot.
func (d *deferredDiff) sealed() bool {
	select {
	case <-d.inner.Done:
		return true
	default:
		return false
	}
}

// CachePath waits for the seal even when the path is known up front: a
// caller that opens the file through it reads the whole, finished diff.
func (d *deferredDiff) CachePath(ctx context.Context) (string, error) {
	inner, err := d.inner.WaitWithContext(ctx)
	if err != nil {
		return "", err
	}

	return inner.CachePath(ctx)
}

func (d *deferredDiff) ReadAt(ctx context.Context, p []byte, off int64, ft *storage.FrameTable) (int, error) {
	inner, err := d.inner.WaitWithContext(ctx)
	if err != nil {
		return 0, err
	}

	return inner.ReadAt(ctx, p, off, ft)
}

func (d *deferredDiff) Slice(ctx context.Context, off, length int64, ft *storage.FrameTable) ([]byte, error) {
	inner, err := d.inner.WaitWithContext(ctx)
	if err != nil {
		return nil, err
	}

	return inner.Slice(ctx, off, length, ft)
}

func (d *deferredDiff) Size(ctx context.Context) (int64, error) {
	if d.hinted {
		return d.size, nil
	}
	inner, err := d.inner.WaitWithContext(ctx)
	if err != nil {
		return 0, err
	}

	return inner.Size(ctx)
}

func (d *deferredDiff) FileSize(ctx context.Context) (int64, error) {
	inner, err := d.inner.WaitWithContext(ctx)
	if err != nil {
		return 0, err
	}

	return inner.FileSize(ctx)
}

// PresentInFile answers for the materialized diff once the seal has resolved and
// reports absent before that: a layout built while the producer still writes
// the file must not call its chunks present, through this probe or through
// PresenceFile. A producer that
// resolves the diff before the header it is read through (the direct memory
// export) is always sealed by the time a layout asks.
func (d *deferredDiff) PresentInFile(ctx context.Context, off, length int64) bool {
	if !d.sealed() {
		return false
	}
	inner, err := d.inner.Result()
	if err != nil {
		return false
	}
	switch p := inner.(type) {
	case presenceProber:
		return p.PresentInFile(ctx, off, length)
	case block.CachePeeker:
		return p.IsCached(ctx, off, length)
	}

	return false
}

// ServePath is the hinted cache file, else the materialized diff's own serve
// path once the seal resolves.
func (d *deferredDiff) ServePath(ctx context.Context) (string, error) {
	if d.hinted {
		return d.cachePath, nil
	}
	inner, err := d.inner.WaitWithContext(ctx)
	if err != nil {
		return "", err
	}

	return servePath(ctx, inner)
}

// Close waits for the seal to resolve and closes the materialized diff. If the
// seal failed there is nothing to close (the producer cleans up the partial file
// on error), so only close when the diff actually materialized.
func (d *deferredDiff) Close() error {
	if inner, err := d.inner.Wait(); err == nil {
		return inner.Close()
	}

	return nil
}
