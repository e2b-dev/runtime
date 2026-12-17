//go:build linux

package build

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// TestDeferredDiff_SealedIsNonBlocking verifies sealed() reports readiness
// without blocking on the promise, so cache eviction can skip an unsealed diff
// instead of stalling on it.
func TestDeferredDiff_SealedIsNonBlocking(t *testing.T) {
	t.Parallel()

	inner := utils.NewSetOnce[Diff]()
	d := NewDeferredDiff(GetDiffStoreKey("build-id", Rootfs), 4096, inner).(*deferredDiff)

	require.False(t, d.sealed(), "unresolved promise must read as not sealed")

	require.NoError(t, inner.SetValue(&NoDiff{}))
	require.True(t, d.sealed(), "resolved promise must read as sealed")
}

// makeLocalDiff writes `data` to a fresh local diff file and materializes it.
func makeLocalDiff(t *testing.T, blockSize int64, data []byte) Diff {
	t.Helper()

	f, err := NewLocalDiffFile(t.TempDir(), "build-id", Rootfs)
	require.NoError(t, err)
	_, err = f.WriteAt(data, 0)
	require.NoError(t, err)

	d, err := f.CloseToDiff(blockSize)
	require.NoError(t, err)

	return d
}

// TestDeferredDiff_IdentityIsSynchronous verifies CacheKey and BlockSize resolve
// without blocking on the (still-unresolved) inner promise, so DiffStore.Add and
// the upload's compress-config validation work the moment the diff is created.
func TestDeferredDiff_IdentityIsSynchronous(t *testing.T) {
	t.Parallel()

	inner := utils.NewSetOnce[Diff]()
	key := GetDiffStoreKey("build-id", Rootfs)
	d := NewDeferredDiff(key, 4096, inner)

	require.Equal(t, key, d.CacheKey())
	require.EqualValues(t, 4096, d.BlockSize())
}

// TestDeferredDiff_DelegatesAfterResolve verifies the data methods block until
// the promise resolves, then delegate to the materialized diff.
func TestDeferredDiff_DelegatesAfterResolve(t *testing.T) {
	t.Parallel()

	blockSize := int64(4096)
	data := make([]byte, blockSize)
	for i := range data {
		data[i] = 0x5A
	}

	materialized := makeLocalDiff(t, blockSize, data)
	t.Cleanup(func() { _ = materialized.Close() })

	inner := utils.NewSetOnce[Diff]()
	d := NewDeferredDiff(materialized.CacheKey(), blockSize, inner)
	require.Zero(t, borrowDiff(d), "a pending seal has no stable mapping")

	// Resolve on a goroutine; the reads below block until it lands.
	go func() { _ = inner.SetValue(materialized) }()

	path, err := d.CachePath(t.Context())
	require.NoError(t, err)
	require.NotEmpty(t, path)
	lease := borrowDiff(d)
	require.NotZero(t, lease, "borrow the sealed diff's mapping")
	lease.Release()

	sz, err := d.Size(t.Context())
	require.NoError(t, err)
	require.Equal(t, blockSize, sz)

	buf := make([]byte, blockSize)
	_, err = d.ReadAt(t.Context(), buf, 0, nil)
	require.NoError(t, err)
	require.Equal(t, data, buf)
}

// TestDeferredDiff_PropagatesError verifies a failed seal surfaces through the
// data methods, and Close is a no-op (the producer cleans up the partial file).
func TestDeferredDiff_PropagatesError(t *testing.T) {
	t.Parallel()

	inner := utils.NewSetOnce[Diff]()
	d := NewDeferredDiff(GetDiffStoreKey("build-id", Rootfs), 4096, inner)

	sealErr := errors.New("seal failed")
	go func() { _ = inner.SetError(sealErr) }()

	_, err := d.CachePath(t.Context())
	require.ErrorIs(t, err, sealErr)

	require.NoError(t, d.Close(), "Close is a no-op when the seal failed")
}

// TestDeferredDiff_HintedPathServesButCachePathWaits verifies a hinted
// deferred diff answers ServePath and Size at once, for the layout of an
// external page server, while CachePath, the upload's seal gate, waits for
// the seal like an unhinted one.
func TestDeferredDiff_HintedPathServesButCachePathWaits(t *testing.T) {
	t.Parallel()

	inner := utils.NewSetOnce[Diff]()
	d := NewDeferredDiffAt(GetDiffStoreKey("build-id", Memfile), 4096, "/cache/build-id-memfile", 8192, inner)

	path, err := d.(ServePather).ServePath(t.Context())
	require.NoError(t, err)
	assert.Equal(t, "/cache/build-id-memfile", path)
	assert.Empty(t, d.(block.PresenceFiler).PresenceFile(), "no bitmap before the seal: a block written is not yet a block that is good")
	size, err := d.Size(t.Context())
	require.NoError(t, err)
	assert.EqualValues(t, 8192, size)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err = d.CachePath(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded, "CachePath must wait for the seal")

	require.NoError(t, inner.SetError(errors.New("seal failed")))
	_, err = d.CachePath(t.Context())
	require.ErrorContains(t, err, "seal failed")
}

// A hinted deferred diff names its bitmap only once it is sealed: before
// that the blocks its producer wrote are not yet known to be good, and a
// page server that was told about them would read them without waiting.
// After the seal the bitmap is the sealed diff's own.
func TestDeferredDiff_BitmapOnlyOnceSealed(t *testing.T) {
	t.Parallel()
	block.EnablePresenceFiles()

	cache, err := block.NewCache(testBlockSize, testBlockSize, t.TempDir()+"/sealed", true)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cache.Close() })
	require.NotEmpty(t, cache.PresenceFile())
	sealed, err := NewLocalDiffFromCache(GetDiffStoreKey("build-id", Memfile), cache)
	require.NoError(t, err)

	inner := utils.NewSetOnce[Diff]()
	d := NewDeferredDiffAt(GetDiffStoreKey("build-id", Memfile), testBlockSize, "/cache/build-id-memfile", testBlockSize, inner)
	require.Empty(t, d.(block.PresenceFiler).PresenceFile())
	require.NoError(t, inner.SetValue(sealed))
	require.Equal(t, cache.PresenceFile(), d.(block.PresenceFiler).PresenceFile())

	failed := utils.NewSetOnce[Diff]()
	f := NewDeferredDiffAt(GetDiffStoreKey("build-id", Memfile), testBlockSize, "/cache/build-id-memfile", testBlockSize, failed)
	require.NoError(t, failed.SetError(errors.New("seal failed")))
	require.Empty(t, f.(block.PresenceFiler).PresenceFile(), "a failed seal has no bitmap")
}
