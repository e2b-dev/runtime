//go:build linux

package fc

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// One metrics line as Firecracker writes it, trimmed to the block section.
// It carries the fields we do not export (read_agg, discard_count, ...) and the
// per-device "block_rootfs" key alongside the aggregate, so the fixture fails if
// a json tag drifts or the aggregate stops being the key we read.
const fcBlockMetricsLine = `{
  "block": {
    "activate_fails": 0,
    "cfg_fails": 0,
    "no_avail_buffer": 3,
    "event_fails": 1,
    "execute_fails": 2,
    "invalid_reqs_count": 0,
    "flush_count": 41,
    "queue_event_count": 8321,
    "rate_limiter_event_count": 12,
    "update_count": 0,
    "update_fails": 0,
    "read_bytes": 4194304,
    "write_bytes": 8388608,
    "read_count": 512,
    "write_count": 1024,
    "read_agg": {"min_us": 40, "max_us": 9100, "sum_us": 730000},
    "write_agg": {"min_us": 55, "max_us": 12000, "sum_us": 990000},
    "rate_limiter_throttled_events": 7,
    "io_engine_throttled_events": 0,
    "remaining_reqs_count": 96,
    "discard_count": 5,
    "write_zeroes_count": 6
  },
  "block_rootfs": {
    "queue_event_count": 4096
  }
}`

func TestFirecrackerBlockMetricsDecode(t *testing.T) {
	t.Parallel()

	var m firecrackerMetrics
	require.NoError(t, json.Unmarshal([]byte(fcBlockMetricsLine), &m))

	assert.Equal(t, firecrackerBlockMetrics{
		ReadBytes:                  4194304,
		WriteBytes:                 8388608,
		ReadCount:                  512,
		WriteCount:                 1024,
		QueueEventCount:            8321,
		RateLimiterThrottledEvents: 7,
		RateLimiterEventCount:      12,
		IOEngineThrottledEvents:    0,
		NoAvailBuffer:              3,
		ExecuteFails:               2,
		EventFails:                 1,
		RemainingReqsCount:         96,
	}, m.Block)
}

// A queue that receives no notifications is the signal a stalled block device
// produces, so zero must survive decoding as a value rather than being lost.
func TestFirecrackerBlockMetricsDecodeZeroQueueEvents(t *testing.T) {
	t.Parallel()

	var m firecrackerMetrics
	require.NoError(t, json.Unmarshal([]byte(`{"block":{"queue_event_count":0,"remaining_reqs_count":85}}`), &m))

	assert.Zero(t, m.Block.QueueEventCount)
	assert.Equal(t, uint64(85), m.Block.RemainingReqsCount)
}

// The vsock section as Firecracker writes it, with the fields we do not export,
// so the fixture fails if the json tag drifts.
const fcVsockMetricsLine = `{
  "vsock": {
    "activate_fails": 0,
    "rx_queue_event_count": 12,
    "tx_queue_event_count": 4096,
    "rx_bytes_count": 2048,
    "tx_bytes_count": 81920,
    "conns_added": 3,
    "conns_killed": 0,
    "tx_rate_limiter_throttled": 86
  }
}`

func TestFirecrackerVsockMetricsDecode(t *testing.T) {
	t.Parallel()

	var m firecrackerMetrics
	require.NoError(t, json.Unmarshal([]byte(fcVsockMetricsLine), &m))

	assert.Equal(t, firecrackerVsockMetrics{TxRateLimiterThrottled: 86}, m.Vsock)
}

// Releases without the vsock rate limiter, or VMs without the device, omit it.
func TestFirecrackerVsockMetricsDecodeAbsent(t *testing.T) {
	t.Parallel()

	var m firecrackerMetrics
	require.NoError(t, json.Unmarshal([]byte(`{"vsock":{"conns_added":1}}`), &m))
	assert.Zero(t, m.Vsock.TxRateLimiterThrottled)

	require.NoError(t, json.Unmarshal([]byte(`{"block":{"read_count":1}}`), &m))
	assert.Zero(t, m.Vsock.TxRateLimiterThrottled)
}

// Firecracker reports network bytes per flush, under the aggregate "net" key and
// again per device. The reader must sum the aggregate's flushes over the process's
// life and read nothing from the per-device key.
func TestMetricsReaderSumsNetBytes(t *testing.T) {
	t.Parallel()

	p := &Process{
		reaped:      make(chan struct{}),
		metricsDone: make(chan struct{}),
		files:       &storage.SandboxFiles{SandboxID: "test"},
		metricsPath: filepath.Join(t.TempDir(), "metrics.fifo"),
	}
	require.NoError(t, syscall.Mkfifo(p.metricsPath, 0o600))
	p.startMetricsFIFOReader(t.Context())

	w, err := os.OpenFile(p.metricsPath, os.O_WRONLY, os.ModeNamedPipe)
	require.NoError(t, err)

	for _, line := range []string{
		`{"utc_timestamp_ms":1,"net":{"rx_bytes_count":1000,"tx_bytes_count":20},"net_eth0":{"rx_bytes_count":1000,"tx_bytes_count":20}}`,
		`{"utc_timestamp_ms":2,"net":{"rx_bytes_count":0,"tx_bytes_count":0}}`,
		`{"utc_timestamp_ms":3,"net":{"rx_bytes_count":500,"tx_bytes_count":7}}`,
	} {
		_, err = w.WriteString(line + "\n")
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	close(p.reaped)
	<-p.metricsDone

	rx, tx := p.NetBytes()
	assert.Equal(t, uint64(1500), rx)
	assert.Equal(t, uint64(27), tx)
}

func TestMetricsReaderGrowsPastDefaultLineLimit(t *testing.T) {
	t.Parallel()

	// Use a file so a reader that stops at the default 64 KiB limit cannot
	// leave the test blocked writing the rest of the line to a FIFO.
	p := &Process{
		reaped:      make(chan struct{}),
		metricsDone: make(chan struct{}),
		files:       &storage.SandboxFiles{SandboxID: "test"},
		metricsPath: filepath.Join(t.TempDir(), "metrics"),
	}
	large := strings.Repeat(" ", 128<<10) + `{"net":{"rx_bytes_count":42}}`
	next := `{"net":{"tx_bytes_count":7}}`
	require.NoError(t, os.WriteFile(p.metricsPath, []byte(large+"\n"+next+"\n"), 0o600))

	p.startMetricsFIFOReader(t.Context())
	close(p.reaped)
	<-p.metricsDone

	rx, tx := p.NetBytes()
	assert.Equal(t, uint64(42), rx)
	assert.Equal(t, uint64(7), tx)
}
