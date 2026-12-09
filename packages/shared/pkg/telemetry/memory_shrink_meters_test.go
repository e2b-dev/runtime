package telemetry

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// The memory shrink signals each need a description and a unit, and must construct on the SDK
// meter, which rejects an invalid name or unit where the noop meter would not.
func TestMemoryShrinkMetersPopulated(t *testing.T) {
	t.Parallel()

	meter := sdkmetric.NewMeterProvider().Meter("github.com/e2b-dev/infra/packages/shared/pkg/telemetry")
	for _, c := range []CounterType{SandboxMemoryShrink, SandboxMemoryShrinkRelease} {
		assert.NotEmptyf(t, counterDesc[c], "missing description for counter %s", c)
		assert.NotEmptyf(t, counterUnits[c], "missing unit for counter %s", c)
		_, err := GetCounter(meter, c)
		require.NoError(t, err)
	}
	for _, h := range []HistogramType{
		SandboxMemoryShrinkDurationHistogramName,
		SandboxMemoryShrinkUnpluggedHistogramName,
		SandboxMemoryShrinkShortfallHistogramName,
		SandboxMemoryShrinkReclaimedHistogramName,
		SandboxMemoryShrinkReleasedHistogramName,
		SandboxMemoryShrinkReleaseDurationHistogramName,
	} {
		assert.NotEmptyf(t, histogramDesc[h], "missing description for histogram %s", h)
		assert.NotEmptyf(t, histogramUnits[h], "missing unit for histogram %s", h)
		_, err := GetHistogram(meter, h)
		require.NoError(t, err)
	}
}
