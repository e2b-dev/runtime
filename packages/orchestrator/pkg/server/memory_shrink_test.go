//go:build linux

package server

import (
	"context"
	"testing"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
)

func shrinkServer(t *testing.T, waitMs int) *Server {
	t.Helper()
	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.MemoryShrinkWaitMilliseconds.Key()).ValueForAll(ldvalue.Int(waitMs)))
	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	return &Server{featureFlags: ff}
}

// shrinkPausedMB is the size every shrink request in these tests paused with.
const shrinkPausedMB = 4096

func shrinkRequest(shrinkTo int64) (*sandbox.Config, *orchestrator.SandboxConfig) {
	api := &orchestrator.SandboxConfig{SandboxId: "sbx", TeamId: "team", RamMb: 1024, MemoryMb: shrinkPausedMB, MemoryShrinkToMb: &shrinkTo}
	cfg := sandbox.NewConfig(sandbox.Config{RamMB: 1024, MemoryMB: shrinkPausedMB, MemoryShrinkToMB: shrinkTo})

	return cfg, api
}

// A node whose shrinking is off ignores the request: the start runs at the size it paused with,
// reports no kept size, and the caller keeps the size it sent, as with a node that predates it.
func TestApplyMemoryShrinkIgnoredWhenOff(t *testing.T) {
	t.Parallel()
	s := shrinkServer(t, 0)
	for _, coldBoot := range []bool{false, true} {
		cfg, api := shrinkRequest(2048)
		honoured, stored := s.applyMemoryShrink(t.Context(), cfg, api, metadata.Template{}, coldBoot)
		assert.False(t, honoured)
		assert.Nil(t, stored.MemoryShrinkToMb, "a migration of the sandbox carries no shrink")
		assert.Equal(t, api.GetMemoryMb(), stored.GetMemoryMb())
		assert.NotNil(t, api.MemoryShrinkToMb, "the request itself is not changed")
		assert.Zero(t, cfg.MemoryShrinkToMB)
		assert.Equal(t, int64(4096), cfg.MemoryMB)
		assert.Zero(t, cfg.MemoryShrinkWait)
	}
}

// A memory resume keeps the request for the sandbox, which shrinks within the start and settles its
// stored configuration afterwards.
func TestApplyMemoryShrinkResume(t *testing.T) {
	t.Parallel()
	s := shrinkServer(t, 1500)
	cfg, api := shrinkRequest(2048)
	honoured, stored := s.applyMemoryShrink(t.Context(), cfg, api, metadata.Template{}, false)
	assert.True(t, honoured)
	assert.Same(t, api, stored)
	assert.Equal(t, int64(2048), cfg.MemoryShrinkToMB)
	assert.Equal(t, 1500*time.Millisecond, cfg.MemoryShrinkWait)
	assert.Equal(t, int64(4096), cfg.MemoryMB, "admission charges the size the resume starts at")
}

// A cold boot plugs the smaller size, and stores it for later restores.
func TestApplyMemoryShrinkColdBoot(t *testing.T) {
	t.Parallel()
	s := shrinkServer(t, 1500)

	for name, tc := range map[string]struct {
		shrinkTo int64
		wantMB   int64
	}{
		"the boot plugs the smaller size": {shrinkTo: 2048, wantMB: 2048},
		// Honoured all the same: the start answers with the size it boots at.
		"a size it cannot take keeps the size":      {shrinkTo: 1100, wantMB: 4096},
		"a size not below it has nothing to unplug": {shrinkTo: 8192, wantMB: 4096},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, api := shrinkRequest(tc.shrinkTo)
			honoured, stored := s.applyMemoryShrink(t.Context(), cfg, api, metadata.Template{MemoryHotplugMB: 3072}, true)
			assert.True(t, honoured)
			assert.Equal(t, tc.wantMB, cfg.MemoryMB)
			assert.Zero(t, cfg.MemoryShrinkToMB)
			assert.Equal(t, tc.wantMB, stored.GetMemoryMb())
			assert.Nil(t, stored.MemoryShrinkToMb)
			assert.Equal(t, int64(4096), api.GetMemoryMb(), "the request itself is not changed")
		})
	}
}

func TestKeptMemoryMB(t *testing.T) {
	t.Parallel()
	assert.Nil(t, keptMemoryMB(false, nil), "a start that did not honour a shrink reports nothing")
}
