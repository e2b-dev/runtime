//go:build linux

package fc

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A restore puts the TX limit on the loaded vsock device before the vCPUs
// run, since Firecracker does not save it in snapshots. Nothing is sent
// without a device, a limit or a release that has the limiter.
func TestRestoreSetsVsockTxLimit(t *testing.T) {
	t.Parallel()

	limit := &RateLimiterConfig{Ops: TokenBucketConfig{BucketSize: 500, RefillTimeMs: 1000}, Bandwidth: TokenBucketConfig{BucketSize: -1}}
	const patch = `PATCH /vsock limiter={"ops":{"refill_time":1000,"size":500}}`
	tests := map[string]struct {
		version  string
		noDevice bool
		limit    *RateLimiterConfig
		want     bool
	}{
		"device and limit": {version: "v1.17-0.5.0", limit: limit, want: true},
		"no device":        {version: "v1.17-0.5.0", noDevice: true, limit: limit},
		"no limit":         {version: "v1.17-0.5.0"},
		"older release":    {version: "v1.17-0.4.1", limit: limit},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			fake := &fakeFirecracker{}
			p := newRestoreProcess(t, fake)
			p.Versions.FirecrackerVersion = tc.version
			p.config.SandboxDir = t.TempDir()
			if !tc.noDevice {
				require.NoError(t, os.WriteFile(filepath.Join(p.config.SandboxDir, vsockSocketName), nil, 0o600))
			}
			p.SetVsockTxRateLimit(tc.limit)
			require.NoError(t, restore(t, p, true))

			calls := fake.recorded()
			if !tc.want {
				assert.False(t, slices.ContainsFunc(calls, func(c string) bool { return strings.HasPrefix(c, "PATCH /vsock") }), "calls: %v", calls)

				return
			}
			at := slices.Index(calls, patch)
			require.NotEqual(t, -1, at, "calls: %v", calls)
			assert.Less(t, slices.Index(calls, "PUT /snapshot/load"), at)
			assert.Less(t, at, slices.Index(calls, "PATCH /vm Resumed"))
		})
	}
}

// A refused vsock limit fails the restore before the vCPUs run, like the
// network and drive limits.
func TestRestoreFailsWhenVsockTxLimitFails(t *testing.T) {
	t.Parallel()

	fake := &fakeFirecracker{failVsockPatch: true}
	p := newRestoreProcess(t, fake)
	p.Versions.FirecrackerVersion = "v1.17-0.5.0"
	p.config.SandboxDir = t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(p.config.SandboxDir, vsockSocketName), nil, 0o600))
	p.SetVsockTxRateLimit(&RateLimiterConfig{Ops: TokenBucketConfig{BucketSize: 500, RefillTimeMs: 1000}, Bandwidth: TokenBucketConfig{BucketSize: -1}})

	require.ErrorContains(t, restore(t, p, true), "vsock TX rate limit")
	assert.NotContains(t, fake.recorded(), "PATCH /vm Resumed")
}

// A cold boot sends the TX limit with the device only to a release that has it.
func TestVsockTxLimiterNeedsTheRelease(t *testing.T) {
	t.Parallel()

	limit := &RateLimiterConfig{Ops: TokenBucketConfig{BucketSize: -1}, Bandwidth: TokenBucketConfig{BucketSize: 1 << 20, RefillTimeMs: 100}}

	p := &Process{Versions: Config{FirecrackerVersion: "v1.17-0.5.0"}}
	got := p.vsockTxLimiter(limit)
	require.NotNil(t, got)
	require.NotNil(t, got.Bandwidth)
	require.NotNil(t, got.Bandwidth.Size)
	assert.Equal(t, int64(1<<20), *got.Bandwidth.Size)
	assert.Nil(t, got.Ops)
	assert.Nil(t, p.vsockTxLimiter(nil))

	p.Versions.FirecrackerVersion = "v1.17-0.4.1"
	assert.Nil(t, p.vsockTxLimiter(limit))
}
