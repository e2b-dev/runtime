//go:build linux

package userfaultfd

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// A stats reply as an external handler sends it: two source installs, one resident hit,
// one deduped drop, two resolved WP faults, one prefault skip.
const externalStatsJSON = `{"serve":{"new":{"installed":{"count":2,"bytes":8192,"nanos":600000,"hist":[0,0,0,0,0,0,0,0,0,2,0,0,0,0,0,0,0,0,0,0,0]},"deduped":{"count":1,"bytes":0,"nanos":1000,"hist":[0,1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}},"resident":{"present":{"count":1,"bytes":0,"nanos":2000,"hist":[0,0,1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}}},"wp":{"resolved":{"count":2,"bytes":0,"nanos":30000,"hist":[0,0,0,0,2,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}},"prefault":{"skipped":{"count":1,"bytes":0,"nanos":0,"hist":[1,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}}}`

func TestExternalCountersSnapshot(t *testing.T) {
	t.Parallel()
	var c ExternalCounters
	require.NoError(t, json.Unmarshal([]byte(externalStatsJSON), &c))
	s := c.Snapshot()
	assert.Equal(t, ServeSnapshot{
		Pages:           3,
		SourcePages:     2,
		Bytes:           8192,
		WPFaults:        2,
		Deduped:         1,
		ServeTime:       602 * time.Microsecond,
		SourceServeTime: 600 * time.Microsecond,
		// The installs sit in the 256 to 512 us bucket, so the bound is 512.
		MaxServe: 512 * time.Microsecond,
	}, s)
}

func TestExternalCountersSubHandlesNewCells(t *testing.T) {
	t.Parallel()
	var cur ExternalCounters
	require.NoError(t, json.Unmarshal([]byte(externalStatsJSON), &cur))
	prev := ExternalCounters{Serve: map[string]map[string]ExternalCell{
		"new": {"installed": {Count: 1, Bytes: 4096, Nanos: 300000, Hist: []int64{0, 0, 0, 0, 0, 0, 0, 0, 0, 1}}},
	}}
	d := cur.Sub(prev)
	assert.Equal(t, int64(1), d.Serve["new"]["installed"].Count)
	assert.Equal(t, int64(4096), d.Serve["new"]["installed"].Bytes)
	assert.Equal(t, int64(1), d.Serve["new"]["installed"].Hist[9])
	assert.Equal(t, int64(1), d.Serve["new"]["deduped"].Count, "a cell absent before is a delta from zero")
	assert.Equal(t, int64(2), d.WP["resolved"].Count)
}

func TestBucketMidpointSitsInsideItsBucket(t *testing.T) {
	t.Parallel()
	assert.Equal(t, time.Duration(0), bucketMidpoint(0))
	for i := 1; i < 21; i++ {
		lo := time.Duration(1<<(i-1)) * time.Microsecond
		hi := time.Duration(1<<i) * time.Microsecond
		m := bucketMidpoint(i)
		assert.True(t, m >= lo && m < hi, "bucket %d: %v not in [%v, %v)", i, m, lo, hi)
	}
}

// A handler's write-protect cells are read under every label the in-process
// handler records, and a fault resolved by a copy counts as resolved, as it
// does in process.
func TestExternalWPOutcomesCoverTheInProcessLabels(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"resolved", "resolved_cow", "deferred", "closed", "error", "stale_removed"} {
		_, ok := externalWPOutcomes[name]
		assert.True(t, ok, name)
	}
	assert.Len(t, externalWPOutcomes, int(numWPResolveOutcome), "one label per outcome this package has")

	c := ExternalCounters{WP: map[string]ExternalCell{"resolved": {Count: 3}, "resolved_cow": {Count: 2}, "deferred": {Count: 7}}}
	s := c.Snapshot()
	assert.Equal(t, int64(5), s.WPFaults)
	assert.Equal(t, int64(7), s.WPDeferred)
}

// The histogram's length is the handler's word: a bucket far past the last
// real one still gives a duration, never one that overflowed into the past.
func TestALongHistogramDoesNotOverflowADuration(t *testing.T) {
	t.Parallel()
	for _, i := range []int{maxExternalBucket, maxExternalBucket + 1, 63, 64, 1000, 1 << 20} {
		assert.Equal(t, bucketMidpoint(maxExternalBucket), bucketMidpoint(i), "bucket %d", i)
	}
	assert.Positive(t, bucketMidpoint(maxExternalBucket))
	assert.Equal(t, time.Duration(0), bucketMidpoint(-1))

	hist := make([]int64, 1000)
	hist[999] = 1
	assert.Equal(t, time.Duration(1<<maxExternalBucket)*time.Microsecond, ExternalCell{Count: 1, Hist: hist}.maxBound())
	var took []time.Duration
	budget := int64(maxReplaySamples)
	replay(t.Context(), ExternalCell{Count: 1, Hist: hist}, &budget, func(d time.Duration, _ int64) { took = append(took, d) })
	require.Len(t, took, 1)
	assert.Positive(t, took[0])
}

// A cell is the handler's word, so the samples it replays are bounded
// whatever it claims: a count or a bucket near the top of int64 is cut at
// maxReplaySamples, and a negative bucket, which a reading smaller than the
// one before it produces, does not turn into samples.
func TestReplayIsBoundedWhateverTheCellClaims(t *testing.T) {
	t.Parallel()
	count := func(cell ExternalCell) (n int64) {
		negative := false
		budget := int64(maxReplaySamples)
		replay(t.Context(), cell, &budget, func(took time.Duration, bytes int64) {
			n++
			negative = negative || took < 0 || bytes < 0
		})
		assert.False(t, negative, "no sample has a negative duration or byte count")

		return n
	}

	assert.Equal(t, int64(3), count(ExternalCell{Count: 3, Bytes: 12288, Nanos: 3000, Hist: []int64{1, 2}}), "an honest cell replays its count")
	assert.Equal(t, int64(maxReplaySamples), count(ExternalCell{Count: 1 << 62, Hist: []int64{1 << 62}}), "a huge bucket")
	assert.Equal(t, int64(maxReplaySamples), count(ExternalCell{Count: 1 << 62}), "a huge count with no histogram")
	assert.Equal(t, int64(1), count(ExternalCell{Count: 1, Hist: []int64{-(1 << 62)}}), "a negative bucket adds no samples")
	assert.Equal(t, int64(2), count(ExternalCell{Count: 2, Bytes: -4096, Nanos: -5}), "negative totals replay as zero")

	// Totals near the top of int64 do not become one sample of 292 years
	// and 4 EiB: a sample is at most the top bucket's time and a huge page.
	budgetOne := int64(maxReplaySamples)
	replay(t.Context(), ExternalCell{Count: 1, Bytes: math.MaxInt64, Nanos: math.MaxInt64}, &budgetOne, func(took time.Duration, bytes int64) {
		assert.Equal(t, maxExternalDuration, took)
		assert.Equal(t, int64(header.HugepageSize), bytes)
	})

	// The budget is the reading's: cells that each stay under it do not
	// add up past it.
	budget, n := int64(10), 0
	for range 4 {
		replay(t.Context(), ExternalCell{Count: 4}, &budget, func(time.Duration, int64) { n++ })
	}
	assert.Equal(t, 10, n)
	assert.Zero(t, budget)
}

//nolint:paralleltest // swaps the package-level serve, prefault and WP instruments
func TestRecordExternalReplaysUnderTheServeInstruments(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	m := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/userfaultfd")
	prevServe, prevServeCount, prevPrefault, prevWPDuration, prevWPCount := serveTimer, serveCount, prefaultTimer, wpResolveDuration, wpResolveCount
	serveTimer = utils.Must(telemetry.NewTimerFactory(m, serveMetricName, "serve", "serve bytes", "serve count"))
	serveCount = utils.Must(m.Int64Counter(serveMetricName, metric.WithDescription("serve count")))
	prefaultTimer = utils.Must(telemetry.NewTimerFactory(m, prefaultMetricName, "prefault", "prefault bytes", "prefault count"))
	wpResolveDuration = utils.Must(m.Int64Histogram(wpResolveMetricName, metric.WithUnit("us")))
	wpResolveCount = utils.Must(m.Int64Counter(wpResolveMetricName))
	t.Cleanup(func() {
		serveTimer, serveCount, prefaultTimer, wpResolveDuration, wpResolveCount = prevServe, prevServeCount, prevPrefault, prevWPDuration, prevWPCount
	})
	var c ExternalCounters
	require.NoError(t, json.Unmarshal([]byte(externalStatsJSON), &c))
	RecordExternal(t.Context(), BalloonModeReporting, 7, c)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	type key struct{ name, class, result, mode, gen string }
	counts := map[key]int64{}
	histCounts := map[key]uint64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range data.DataPoints {
					assert.Equal(t, "external", attr(p.Attributes, "handler"), "%s carries the handler label", m.Name)
					if m.Unit == "By" {
						continue
					}
					counts[key{m.Name, attr(p.Attributes, "page_class"), attr(p.Attributes, "result"), attr(p.Attributes, "balloon_mode"), attr(p.Attributes, "generation_bucket")}] += p.Value
				}
			case metricdata.Histogram[int64]:
				for _, p := range data.DataPoints {
					assert.Equal(t, "external", attr(p.Attributes, "handler"), "%s carries the handler label", m.Name)
					histCounts[key{m.Name, attr(p.Attributes, "page_class"), attr(p.Attributes, "result"), attr(p.Attributes, "balloon_mode"), attr(p.Attributes, "generation_bucket")}] += p.Count
				}
			}
		}
	}
	assert.Equal(t, int64(2), counts[key{serveMetricName, "new", "installed", "reporting", "1-10"}])
	assert.Equal(t, uint64(2), histCounts[key{serveMetricName, "new", "installed", "reporting", "1-10"}])
	assert.Equal(t, int64(1), counts[key{serveMetricName, "new", "deduped", "reporting", "1-10"}])
	assert.Equal(t, uint64(0), histCounts[key{serveMetricName, "new", "deduped", "reporting", "1-10"}], "deduped faults add no latency sample")
	assert.Equal(t, int64(1), counts[key{serveMetricName, "resident", "present", "reporting", "1-10"}])
	assert.Equal(t, int64(2), counts[key{wpResolveMetricName, "", "resolved", "reporting", "1-10"}])
	assert.Equal(t, uint64(2), histCounts[key{wpResolveMetricName, "", "resolved", "reporting", "1-10"}])
	assert.Equal(t, int64(1), counts[key{prefaultMetricName, "", "skipped", "", "1-10"}])
}

func attr(set attribute.Set, k string) string {
	v, ok := set.Value(attribute.Key(k))
	if !ok {
		return ""
	}

	return v.AsString()
}
