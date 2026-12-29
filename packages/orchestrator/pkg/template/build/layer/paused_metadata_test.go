//go:build linux

package layer

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/storageopts"
)

// A layer hands on the envd version its pause recorded, which NewVersionTemplate
// dropped, and the disk flush mode, and nothing else the pause stamped: the build's
// own view of the layer stands.
func TestPausedLayerMetadata(t *testing.T) {
	t.Parallel()

	meta := metadata.Template{VcpuCount: 2, Template: metadata.TemplateMetadata{BuildID: "layer"}}
	paused := metadata.Template{VcpuCount: 4, RunningEnvdVersion: "0.5.12", Template: metadata.TemplateMetadata{BuildID: "layer"}}

	got := pausedLayerMetadata(meta, &sandbox.Snapshot{Metadata: paused})
	assert.Equal(t, "0.5.12", got.RunningEnvdVersion)
	assert.Equal(t, meta.WithRunningEnvdVersion("0.5.12"), got, "only the recorded envd version is taken from the pause")
}

// The record that optimize uploads over the snapshot's has the disk flush mode of
// the pause, also when the build recorded another before it.
func TestUploadedRecordHasThePausesDiskMode(t *testing.T) {
	t.Parallel()

	for _, paused := range []bool{true, false} {
		finalized := metadata.Template{Version: metadata.CurrentVersion, Template: metadata.TemplateMetadata{BuildID: "layer"}, DiskWriteback: !paused}
		layer := pausedLayerMetadata(finalized, &sandbox.Snapshot{Metadata: finalized.WithDiskWriteback(paused)})

		var uploaded []byte
		blob := storage.NewMockBlob(t)
		blob.EXPECT().Put(mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, data []byte, _ ...storageopts.PutOption) error {
				uploaded = data

				return nil
			})
		store := storage.NewMockStorageProvider(t)
		store.EXPECT().OpenBlob(mock.Anything, storage.Paths{BuildID: "layer"}.Metadata()).Return(blob, nil)
		require.NoError(t, metadata.UploadMetadata(t.Context(), store, layer.WithPrefetch(&metadata.Prefetch{}), nil))

		var record metadata.Template
		require.NoError(t, json.Unmarshal(uploaded, &record))
		assert.Equal(t, paused, record.DiskWriteback)
	}
}
