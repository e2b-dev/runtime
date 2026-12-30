//go:build linux

package sandbox

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

type sizedRootfs struct {
	rootfs.Provider

	size int64
	err  error
}

func (s sizedRootfs) Size(context.Context) (int64, error) { return s.size, s.err }

type rootfsOnlyTemplate struct {
	template.Template

	rootfs block.ReadonlyDevice
	err    error
}

func (r rootfsOnlyTemplate) Rootfs(context.Context) (block.ReadonlyDevice, error) {
	return r.rootfs, r.err
}

func TestDiskSizeMB(t *testing.T) {
	t.Parallel()
	failure := errors.New("closed")
	template := rootfsOnlyTemplate{rootfs: &inPlaceRODevice{data: make([]byte, 4<<20)}}
	for _, tc := range []struct {
		name     string
		disk     rootfs.Provider
		template rootfsOnlyTemplate
		want     int64
		known    bool
	}{
		{name: "the disk's own size", disk: sizedRootfs{size: 8 << 20}, template: template, want: 8, known: true},
		{name: "a disk that cannot say has the template's", disk: sizedRootfs{err: failure}, template: template, want: 4, known: true},
		{name: "a rootfs without a size has the template's", disk: nil, template: template, want: 4, known: true},
		{name: "not known", disk: sizedRootfs{err: failure}, template: rootfsOnlyTemplate{err: failure}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := newFsFreezeSandbox(t, "")
			s.Resources, s.Template = &Resources{rootfs: tc.disk}, tc.template
			s.recordInitialDiskSize(t.Context())
			mb, known := s.DiskSizeMB()
			require.Equal(t, tc.known, known)
			require.Equal(t, tc.want, mb)

			m := NewSandboxesMap()
			m.AddEnded(s, fc.GuestEvent(""), time.Now())
			ended := m.EndedItems(time.Now())
			require.Len(t, ended, 1)
			require.Equal(t, tc.want, ended[0].DiskSizeMB)
		})
	}
}

func TestSnapshotHeaderTakesTheDisksSize(t *testing.T) {
	t.Parallel()
	template, err := header.NewHeader(header.NewTemplateMetadata(uuid.New(), header.RootfsBlockSize, 4<<20), nil)
	require.NoError(t, err)

	t.Run("a larger disk", func(t *testing.T) {
		t.Parallel()
		h, err := atCurrentDiskSize(t.Context(), template, sizedRootfs{size: 8 << 20})
		require.NoError(t, err)
		require.EqualValues(t, 8<<20, h.Metadata.Size)
		require.EqualValues(t, 4<<20, template.Metadata.Size, "the template's header is not touched")
	})
	t.Run("the template's size", func(t *testing.T) {
		t.Parallel()
		h, err := atCurrentDiskSize(t.Context(), template, sizedRootfs{size: 4 << 20})
		require.NoError(t, err)
		require.Same(t, template, h)
	})
	t.Run("a size that is not known", func(t *testing.T) {
		t.Parallel()
		failure := errors.New("closed")
		_, err := atCurrentDiskSize(t.Context(), template, sizedRootfs{err: failure})
		require.ErrorIs(t, err, failure)
	})
}

// A frozen capture reads the live cache in place of an exported diff. Its
// header has to cover the grown tail as well, also when nothing wrote to it.
func TestFrozenCaptureOfALargerDisk(t *testing.T) {
	t.Parallel()
	const blockSize = int64(header.RootfsBlockSize)
	for name, written := range map[string]bool{"an untouched tail": false, "a write in the tail": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			base := &inPlaceRODevice{data: make([]byte, 4*blockSize)}
			cache, err := block.NewCache(8*blockSize, blockSize, t.TempDir()+"/cow", false)
			require.NoError(t, err)
			_, err = cache.WriteZeroesAt(4*blockSize, 4*blockSize) // how a grow leaves the tail
			require.NoError(t, err)
			overlay := block.NewOverlay(base, cache)
			if written {
				_, err = overlay.WriteAt(make([]byte, blockSize-1), 0)
				require.Error(t, err, "a partial block")
				content := make([]byte, blockSize)
				content[0] = 1
				_, err = overlay.WriteAt(content, 6*blockSize)
				require.NoError(t, err)
			}
			source, meta, err := overlay.OpenFrozenDiff()
			require.NoError(t, err)
			parent, err := header.NewHeader(header.NewTemplateMetadata(uuid.New(), uint64(blockSize), uint64(4*blockSize)), nil)
			require.NoError(t, err)

			id, cleanup := uuid.New(), NewCleanup()
			_, h, err := frozenDiff(t.Context(), id, build.Rootfs, parent.Resized(uint64(8*blockSize)), meta, source, cleanup)
			require.NoError(t, err)
			require.EqualValues(t, 8*blockSize, h.Metadata.Size)
			require.NoError(t, h.Mapping.Validate(h.Metadata.Size, uint64(blockSize)))
			for b := int64(4); b < 8; b++ {
				mapping, err := h.GetShiftedMapping(t.Context(), b*blockSize)
				require.NoError(t, err)
				want := uuid.Nil
				if written && b == 6 {
					want = id
				}
				require.Equal(t, want, mapping.BuildId, "block %d", b)
			}
			require.NoError(t, cleanup.Run(t.Context()))
			require.NoError(t, overlay.Close())
		})
	}
}

func TestHostGeneratedSnapshotKnowsItsDisksSize(t *testing.T) {
	t.Parallel()
	h, err := header.NewHeader(header.NewTemplateMetadata(uuid.New(), header.RootfsBlockSize, 4<<20), nil)
	require.NoError(t, err)
	snapshot := NewFilesystemOnlySnapshot(t.Context(), uuid.New(), &build.NoDiff{}, h, &template.NoopFile{})
	require.EqualValues(t, 4<<20, snapshot.DiskSizeBytes)
	require.NoError(t, snapshot.Close(t.Context()))
}

// A sum over sandboxes counts one whose disk never told its size as well.
func TestAllocatedDiskFallsBackToTheConfiguration(t *testing.T) {
	t.Parallel()
	s := testMapSandbox(t, "allocated")
	s.Config = NewConfig(Config{TotalDiskSizeMB: 512})
	require.EqualValues(t, 512, s.AllocatedDiskMB())
	s.diskSize.Store(1024 << 20)
	s.diskSizeChanging.Store(true)
	require.EqualValues(t, 1024, s.AllocatedDiskMB(), "the last size known, while a grow may change it")
}
