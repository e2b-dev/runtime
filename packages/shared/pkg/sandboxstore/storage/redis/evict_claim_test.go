package redis

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

// The store claims a sweep's kill of a sandbox that pauses on timeout only while
// its record still carries the refusal the kill was decided on.
func TestBeginRemoving_SweepsKillNeedsARefusal(t *testing.T) {
	t.Parallel()

	past := time.Now().Add(-time.Second)
	for name, tc := range map[string]struct {
		change func(*sandboxtypes.Sandbox)
		opts   sandboxtypes.RemoveOpts
		want   error
	}{
		"refused":        {change: func(s *sandboxtypes.Sandbox) { s.RefusedUntil = past }, opts: sandboxtypes.RemoveOpts{Eviction: true}},
		"captured since": {change: func(*sandboxtypes.Sandbox) {}, opts: sandboxtypes.RemoveOpts{Eviction: true}, want: sandboxtypes.ErrEvictionNotNeeded},
		"the disk lacks writes": {change: func(s *sandboxtypes.Sandbox) {
			s.RefusedUntil, s.DiskRefusedSince, s.DiskRefusedUntil = past, past, past
		}, opts: sandboxtypes.RemoveOpts{Eviction: true}, want: sandboxtypes.ErrEvictionNotNeeded},
		"without auto-pause":               {change: func(s *sandboxtypes.Sandbox) { s.AutoPause = false }, opts: sandboxtypes.RemoveOpts{Eviction: true}},
		"a request, the disk lacks writes": {change: func(s *sandboxtypes.Sandbox) { s.DiskRefusedSince = past }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			storage, _ := setupTestStorage(t)
			sbx := createTestSandbox("claim")
			sbx.EndTime = time.Now().Add(-time.Minute)
			sbx.AutoPause = true
			tc.change(&sbx)
			require.NoError(t, storage.Add(t.Context(), sbx))

			tc.opts.Action = sandboxtypes.StateActionKill
			_, _, err := storage.BeginRemoving(t.Context(), sbx.TeamID, sbx.SandboxID, tc.opts)
			require.ErrorIs(t, err, tc.want)
			stored, err := storage.Get(t.Context(), sbx.TeamID, sbx.SandboxID)
			require.NoError(t, err)
			assert.Equal(t, tc.want == nil, stored.State == sandboxtypes.StateKilling)
		})
	}
}
