//go:build linux

package rootfs

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type nbdFlushMount struct {
	nbdMount

	flush func() error
}

func (m nbdFlushMount) Flush(context.Context) error { return m.flush() }

func TestOpenFrozenDiffFailsOnNBDWriteback(t *testing.T) {
	t.Parallel()

	failure := errors.New("writeback failed")
	provider := &NBDProvider{
		mnt:   nbdFlushMount{flush: func() error { return failure }},
		ready: utils.NewSetOnce[string](),
	}
	require.NoError(t, provider.ready.SetValue("test"))
	source, meta, err := provider.OpenFrozenDiff(t.Context())
	require.ErrorIs(t, err, failure)
	require.Nil(t, source)
	require.Nil(t, meta)
}

type frozenRootfsBase struct{ block.ReadonlyDevice }

func (frozenRootfsBase) BlockSize() int64 { return header.PageSize }

func TestOpenFrozenDiffIncludesWritesFlushedByNBD(t *testing.T) {
	t.Parallel()

	const bs = header.PageSize
	cache, err := block.NewCache(2*bs, bs, filepath.Join(t.TempDir(), "overlay"), false)
	require.NoError(t, err)
	overlay := block.NewOverlay(frozenRootfsBase{}, cache)
	t.Cleanup(func() { require.NoError(t, overlay.Close()) })

	written := bytes.Repeat([]byte{0x2c}, bs)
	provider := &NBDProvider{
		mnt: nbdFlushMount{flush: func() error {
			_, err := overlay.WriteAt(written, bs)

			return err
		}},
		overlay: overlay,
		ready:   utils.NewSetOnce[string](),
	}
	require.NoError(t, provider.ready.SetValue("test"))
	source, meta, err := provider.OpenFrozenDiff(t.Context())
	require.NoError(t, err)
	require.NotNil(t, source)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	require.Equal(t, []uint32{1}, meta.Dirty.ToArray())
	payload, err := source.Slice(0, bs)
	require.NoError(t, err)
	require.Equal(t, written, payload)
}
