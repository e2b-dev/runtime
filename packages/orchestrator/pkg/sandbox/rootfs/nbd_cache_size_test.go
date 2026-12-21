//go:build linux

package rootfs

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

func TestNBDProviderPreservesPauseCacheSize(t *testing.T) {
	t.Parallel()
	const bs = header.PageSize
	writable, err := block.NewCache(16*bs, bs, filepath.Join(t.TempDir(), "writable"), false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writable.Close()) })
	overlay := block.NewOverlay(frozenRootfsBase{}, writable)
	provider := &NBDProvider{overlay: overlay}
	// Sandbox.RootfsCacheSize uses this optional interface at runtime.
	sizer, ok := any(provider).(interface {
		CacheSize(ctx context.Context) (int64, error)
	})
	require.True(t, ok, "NBD must report its cache to pause disk admission")
	size, err := sizer.CacheSize(t.Context())
	require.NoError(t, err)
	require.Zero(t, size)
	_, err = writable.WriteAt(bytes.Repeat([]byte{0x5a}, 2*bs), 0)
	require.NoError(t, err)
	oldSize, err := writable.FileSize(t.Context())
	require.NoError(t, err)
	require.Positive(t, oldSize)
	size, err = sizer.CacheSize(t.Context())
	require.NoError(t, err)
	require.Equal(t, oldSize, size)

	fresh, err := block.NewCache(16*bs, bs, filepath.Join(t.TempDir(), "fresh"), false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, fresh.Close()) })
	_, err = overlay.SwapCache(fresh)
	require.NoError(t, err)
	_, err = fresh.WriteAt(bytes.Repeat([]byte{0x7c}, bs), 4*bs)
	require.NoError(t, err)
	freshSize, err := fresh.FileSize(t.Context())
	require.NoError(t, err)
	require.Positive(t, freshSize)
	size, err = sizer.CacheSize(t.Context())
	require.NoError(t, err)
	require.Equal(t, oldSize+freshSize, size, "pause export needs room for both caches")
}
