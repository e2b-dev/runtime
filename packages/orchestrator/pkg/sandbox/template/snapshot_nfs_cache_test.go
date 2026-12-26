//go:build linux

package template

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	blockmetrics "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

// Once a snapshot's local diff is gone, the template AddSnapshot cached reads
// the layer through the NFS cache, as a template fetched from storage does. A
// template build's layers stay out of the NFS cache.
func TestAddSnapshot_ReadsThroughNFSCache(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		origin  storage.ObjectOrigin
		usesNFS bool
	}{
		{storage.ObjectOriginPause, true},
		{storage.ObjectOriginSnapshotTemplate, true},
		{storage.ObjectOriginTemplateBuild, false},
		{storage.ObjectOriginTemplateBuildCache, false},
	} {
		t.Run(string(tc.origin), func(t *testing.T) {
			t.Parallel()

			td := ldtestdata.DataSource()
			td.Update(td.Flag(featureflags.SnapshotFeatureFlag.Key()).VariationForAll(true))
			td.Update(td.Flag(featureflags.TemplateFeatureFlag.Key()).VariationForAll(true))
			flags, err := featureflags.NewClientWithDatasource(td)
			require.NoError(t, err)
			t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

			storageDir := t.TempDir()
			persistence, err := storage.NewProvider(t.Context(), storage.Spec{Provider: storage.LocalStorageProvider, BasePath: storageDir})
			require.NoError(t, err)
			store, err := build.NewDiffStore(cfg.Config{}, flags, t.TempDir(), time.Hour, time.Minute)
			require.NoError(t, err)
			t.Cleanup(store.Close)
			metrics, err := blockmetrics.NewMetrics(noop.NewMeterProvider())
			require.NoError(t, err)

			c := newDedupTestCache(t)
			c.pinned = make(map[string]*pinnedEntry)
			c.retired = make(map[*pinnedEntry]struct{})
			c.flags = flags
			c.persistence = persistence
			c.buildStore = store
			c.blockMetrics = metrics
			c.rootCachePath = t.TempDir()

			// The NFS cache and storage hold different bytes, so a read tells
			// which one served it.
			buildID := uuid.New()
			cached := bytes.Repeat([]byte{1}, header.PageSize)
			stored := bytes.Repeat([]byte{2}, header.PageSize)
			dataPath := storage.Paths{BuildID: buildID.String()}.Memfile()
			storageFile := filepath.Join(storageDir, dataPath)
			require.NoError(t, os.MkdirAll(filepath.Dir(storageFile), 0o755))
			require.NoError(t, os.WriteFile(storageFile, cached, 0o600))

			object, err := c.SnapshotProvider(t.Context()).OpenSeekable(t.Context(), dataPath)
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				r, source, err := object.OpenRangeReader(t.Context(), 0, header.PageSize, nil)
				if err != nil {
					return false
				}
				_, readErr := r.Read(make([]byte, header.PageSize+1))
				_, closeErr := r.Close(t.Context())

				return readErr == nil && closeErr == nil && source == storage.SourceNFS
			}, 5*time.Second, 10*time.Millisecond, "the NFS cache holds the chunk")
			require.NoError(t, os.WriteFile(storageFile, stored, 0o600))

			memfileHeader, err := header.NewHeader(&header.Metadata{
				Version: 3, BlockSize: header.PageSize, Size: header.PageSize, BuildId: buildID, BaseBuildId: buildID,
			}, nil)
			require.NoError(t, err)

			finishUpload, err := c.AddSnapshot(t.Context(), buildID.String(), SnapshotLineage{Origin: tc.origin},
				resolvedHeader(memfileHeader), resolvedHeader(mustHeader(t, uuid.New())),
				pathFile(filepath.Join(t.TempDir(), "snapfile")), pathFile(filepath.Join(t.TempDir(), "metadata.json")),
				&build.NoDiff{}, &build.NoDiff{},
				nil, nil,
				time.Time{},
				nil,
			)
			require.NoError(t, err)
			finishUpload(UploadLanded)

			tmpl, release, ok := c.LookupPinned(t.Context(), buildID.String())
			require.True(t, ok)
			t.Cleanup(release)
			memfile, err := tmpl.Memfile(t.Context())
			require.NoError(t, err)

			got := make([]byte, header.PageSize)
			// A write back to the NFS cache could outlive the test's directory.
			_, err = memfile.ReadAt(storage.WithSkipCacheWriteback(t.Context()), got, 0)
			require.NoError(t, err)
			if tc.usesNFS {
				assert.Equal(t, cached[0], got[0], "read from the NFS cache")
			} else {
				assert.Equal(t, stored[0], got[0], "read from storage")
			}
		})
	}
}
