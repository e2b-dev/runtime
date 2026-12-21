//go:build linux

package block

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// heldCompareDevice is a dedup base that serves no page until release is
// closed, which keeps a dedup from reaching its drain.
type heldCompareDevice struct {
	*fakeOriginalDevice

	release chan struct{}
}

func (h heldCompareDevice) Slice(ctx context.Context, off, length int64) ([]byte, error) {
	select {
	case <-h.release:
		return h.fakeOriginalDevice.Slice(ctx, off, length)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// newHeldDedupCache starts a real dedup that stays before its drain until the
// returned function is called, which then waits for the drain.
func newHeldDedupCache(t *testing.T, inflight bool) (*DedupedMemfdCache, func()) {
	t.Helper()

	release := make(chan struct{})
	base := heldCompareDevice{
		fakeOriginalDevice: &fakeOriginalDevice{data: make([]byte, header.PageSize*freeIndexTestPages)},
		release:            release,
	}
	cache, _ := newFreeIndexCache(t, base, inflight, false)

	return cache, func() {
		t.Helper()

		close(release)
		waitCtx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		_, err := cache.Wait(waitCtx)
		require.NoError(t, err)
	}
}

// Slice copies out of the memfd only while the drain runs with inflight
// serving on; in every other state it lends or waits for the drained mapping.
func TestDedupedMemfdCacheSliceCopies(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		inflight bool
		drained  bool
		want     bool
	}{
		{name: "inflight serving, before the drain is done", inflight: true, want: true},
		{name: "inflight serving, drained", inflight: true, drained: true, want: false},
		{name: "no inflight serving, before the drain is done", want: false},
		{name: "no inflight serving, drained", drained: true, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			cache, drain := newHeldDedupCache(t, tc.inflight)
			if tc.drained {
				drain()
			}

			assert.Equal(t, tc.want, cache.SliceCopies())
		})
	}
}

// The identity source copies out of the memfd in every state of its cache,
// also once the drained cache lends its mapping.
func TestMemfdIdentitySourceSliceCopies(t *testing.T) {
	t.Parallel()

	ps := int64(header.PageSize)
	cache, drain := newHeldDedupCache(t, true)
	source := NewMemfdIdentitySource(cache, ps*freeIndexTestPages)
	assert.True(t, source.SliceCopies(), "before the drain is done")

	drain()
	require.False(t, cache.SliceCopies(), "the drained cache lends its mapping")
	assert.True(t, source.SliceCopies(), "after the drain")
	first, err := source.Slice(0, ps)
	require.NoError(t, err)
	second, err := source.Slice(0, ps)
	require.NoError(t, err)
	assert.NotSame(t, &first[0], &second[0], "the identity source lent its memory")
}
