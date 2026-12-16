//go:build linux

package sandbox

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type checkpointMemory struct {
	uffd.MemoryBackend

	memfd *block.Memfd
}

func (m checkpointMemory) PeekMemfd(context.Context) *block.Memfd { return m.memfd }

func (checkpointMemory) DiffMetadata(context.Context, *fc.Process, bool) (*header.DiffMetadata, error) {
	return header.NewDiffMetadata(header.PageSize, roaring.BitmapOf(1, 4), roaring.BitmapOf(2)), nil
}

func TestPostCopyCaptureMemoryUsesFinalDirtyUnion(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		caps   fc.BalloonCaps
		disk   bool
		frozen bool
	}{
		{name: "frozen pair", disk: true, frozen: true},
		{name: "reporting balloon uses packed", caps: fc.BalloonCaps{Reporting: true}, disk: true},
		{name: "other rootfs uses packed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			const bs = header.PageSize
			const size = 6 * bs
			memfd := newCheckpointMemfd(t, size)
			parentID := uuid.New()
			parent, err := header.NewHeader(header.NewTemplateMetadata(parentID, bs, size), nil)
			require.NoError(t, err)
			parentHeader := utils.NewSetOnce[*header.Header]()
			require.NoError(t, parentHeader.SetValue(parent))
			sbx := NewBalloonTestSandbox("checkpoint-test", "", func(context.Context) (fc.BalloonCaps, error) {
				return tc.caps, nil
			})
			sbx.memory = checkpointMemory{memfd: memfd}
			sbx.Template = admissionTemplate{memfile: &admissionDevice{inPlaceRODevice: &inPlaceRODevice{}, durable: parentHeader}}
			sbx.inPlaceExportedDirty = roaring.BitmapOf(2, 3)
			sbx.localParentPages = roaring.BitmapOf(5)
			dir := t.TempDir()
			sbx.config = cfg.BuilderConfig{DefaultCacheDir: dir}
			flags, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
			require.NoError(t, err)
			t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })
			sbx.featureFlags = flags
			if tc.disk {
				// Mode selection only asks whether the NBD overlay is complete.
				// No mount or mapping is needed for a zero-length cache.
				sbx.rootfs, err = rootfs.NewNBDProvider(t.Context(), &inPlaceRODevice{}, filepath.Join(t.TempDir(), "overlay"), nil, flags, logger.L())
				require.NoError(t, err)
			} else {
				sbx.rootfs = &rootfs.DirectProvider{}
			}

			require.Equal(t, tc.frozen, sbx.FrozenCheckpointEligible(t.Context()))
			span := trace.SpanFromContext(t.Context())
			_, err = sbx.choosePostCopyCapture(t.Context(), span, true)
			if tc.frozen {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, errFrozenCheckpointIneligible, "no disk was held for packed files")
			}
			// Disk held for packed files: an eligible guest is served frozen all the same.
			opts, err := newPauseOptions(WithPostCopyCapture(false))
			require.NoError(t, err)
			opts.frozen, err = sbx.choosePostCopyCapture(t.Context(), span, false)
			require.NoError(t, err)
			require.Equal(t, tc.frozen, opts.frozen != nil)

			cleanup := NewCleanup()
			t.Cleanup(func() { require.NoError(t, cleanup.Run(context.WithoutCancel(t.Context()))) })
			buildID := uuid.New()
			mem, startSeal, err := sbx.processMemorySnapshot(t.Context(), buildID, SnapshotUseCasePause, opts, cleanup)
			require.NoError(t, err)
			require.Nil(t, startSeal)

			files, err := os.ReadDir(dir)
			require.NoError(t, err)
			// A cache file carries its presence bitmap next to it; the
			// packed copy is the one file counted here.
			var names []string
			for _, f := range files {
				if !strings.HasSuffix(f.Name(), block.PresenceFileSuffix) {
					names = append(names, f.Name())
				}
			}
			if tc.frozen {
				require.Empty(t, names)
			} else {
				require.Len(t, names, 1)
			}
			h, err := mem.DiffHeader.WaitWithContext(t.Context())
			require.NoError(t, err)
			checkpointOffset := uint64(0)
			for _, page := range []int64{1, 3, 4, 5} {
				mapping, err := h.GetShiftedMapping(t.Context(), page*bs)
				require.NoError(t, err)
				require.Equal(t, buildID, mapping.BuildId)
				require.Equal(t, checkpointOffset, mapping.Offset)
				got := make([]byte, bs)
				n, err := mem.Diff.ReadAt(t.Context(), got, int64(mapping.Offset), nil)
				require.NoError(t, err)
				require.Equal(t, bs, n)
				require.Equal(t, bytes.Repeat([]byte{byte(page + 1)}, bs), got)
				checkpointOffset += bs
			}
			inherited, err := h.GetShiftedMapping(t.Context(), 0)
			require.NoError(t, err)
			require.Equal(t, parentID, inherited.BuildId)
			empty, err := h.GetShiftedMapping(t.Context(), 2*bs)
			require.NoError(t, err)
			require.Equal(t, uuid.Nil, empty.BuildId)
			payload, err := mem.Diff.Size(t.Context())
			require.NoError(t, err)
			require.Equal(t, int64(checkpointOffset), payload)
			require.NoError(t, cleanup.Run(t.Context()))
			_, err = mem.Diff.ReadAt(t.Context(), make([]byte, bs), 0, nil)
			require.Error(t, err)
		})
	}
}

func newCheckpointMemfd(t *testing.T, size int) *block.Memfd {
	t.Helper()

	fd, err := unix.MemfdCreate("checkpoint-memory", unix.MFD_CLOEXEC)
	require.NoError(t, err)
	file := os.NewFile(uintptr(fd), "checkpoint-test")
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	for page := range size / header.PageSize {
		_, err := file.Write(bytes.Repeat([]byte{byte(page + 1)}, header.PageSize))
		require.NoError(t, err)
	}
	owned, err := unix.FcntlInt(file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	require.NoError(t, err)
	memfd, err := block.NewFromFd(owned)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, memfd.Close()) })

	return memfd
}
