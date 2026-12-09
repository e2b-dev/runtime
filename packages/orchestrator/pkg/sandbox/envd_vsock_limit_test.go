//go:build linux

package sandbox

import (
	"context"
	"testing"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// The vsock TX limit is sent only once the flag sets it; a bucket it leaves
// out stays unlimited.
func TestEnvdVsockTxRateLimitFollowsTheFlag(t *testing.T) {
	t.Parallel()

	td := ldtestdata.DataSource()
	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })
	runtime := sandboxtypes.RuntimeMetadata{SandboxID: "sbx"}

	assert.Nil(t, envdVsockTxRateLimit(t.Context(), ff, runtime, &Config{}), "no limit by default")
	assert.Nil(t, envdVsockTxRateLimit(t.Context(), nil, runtime, &Config{}))

	td.Update(td.Flag(featureflags.EnvdVsockTxThrottleConfig.Key()).ValueForAll(ldvalue.Parse([]byte(
		`{"ops":{"bucketSize":500,"oneTimeBurst":50,"refillTimeMs":1000}}`))))
	limit := envdVsockTxRateLimit(t.Context(), ff, runtime, &Config{})
	require.NotNil(t, limit)
	assert.Equal(t, int64(500), limit.Ops.BucketSize)
	assert.Equal(t, int64(50), limit.Ops.OneTimeBurst)
	assert.Equal(t, int64(1000), limit.Ops.RefillTimeMs)
	assert.Negative(t, limit.Bandwidth.BucketSize, "an unset bucket is disabled")
}
