//go:build linux

package handlers

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

const staleLogWarningMessage = "dropping envd log with a stale pre-resume timestamp"

func sandboxLogRouter(t *testing.T, collectorURL string) (*gin.Engine, *sandbox.Sandbox) {
	t.Helper()

	return sandboxLogRouterWithLogger(t, collectorURL, logger.NewNopLogger())
}

func sandboxLogRouterWithLogger(t *testing.T, collectorURL string, serviceLogger logger.Logger) (*gin.Engine, *sandbox.Sandbox) {
	t.Helper()
	hostIP := net.IPv4(127, 0, 0, 2)
	sbx := &sandbox.Sandbox{
		LifecycleStartedAt: time.Now().UTC().Add(-time.Minute),
		Metadata: &sandbox.Metadata{
			Runtime: sandboxtypes.RuntimeMetadata{
				SandboxID:  "sandbox-1",
				TemplateID: "template-1",
				TeamID:     "team-1",
				BuildID:    "build-1",
			},
		},
		Resources: &sandbox.Resources{
			Slot: &network.Slot{HostIP: hostIP},
		},
	}
	sandboxes := sandbox.NewSandboxesMap()
	sandboxes.AssignNetwork(t.Context(), sbx)

	store := NewHyperloopStore(serviceLogger, sandboxes, collectorURL, nil)
	router := gin.New()
	router.POST("/logs", store.Logs)

	return router, sbx
}

func TestAPIStoreLogsUsesSourceSandboxIdentity(t *testing.T) {
	t.Parallel()

	type collectorResult struct {
		payload map[string]any
		err     error
	}
	collectorResults := make(chan collectorResult, 1)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload := make(map[string]any)
		err := json.NewDecoder(r.Body).Decode(&payload)
		collectorResults <- collectorResult{payload: payload, err: err}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(collector.Close)

	router, sbx := sandboxLogRouter(t, collector.URL)
	sbx.Runtime.Workload = sandboxtypes.Workload{Type: "batch", ID: "job-1", Revision: "7"}
	payload := map[string]any{
		"instanceID":  sbx.Runtime.SandboxID,
		"sandboxID":   "untrusted-sandbox",
		"sandbox_id":  "untrusted-sandbox",
		"sandbox.id":  "untrusted-sandbox",
		"envID":       "untrusted-template",
		"env_id":      "untrusted-template",
		"env.id":      "untrusted-template",
		"templateID":  "untrusted-template",
		"template_id": "untrusted-template",
		"template.id": "untrusted-template",
		"teamID":      "untrusted-team",
		"team_id":     "untrusted-team",
		"team.id":     "untrusted-team",
		"buildID":     "untrusted-build",
		"build_id":    "untrusted-build",
		"build.id":    "untrusted-build",
		"internal":    true,
		"message":     "hello",

		"workload_id":       "untrusted-job",
		"workload_revision": 99,
		"workload_type":     "untrusted",
	}
	body, err := json.Marshal(payload)
	require.NoError(t, err)

	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/logs", strings.NewReader(string(body)))
	request.Header.Set("Content-Type", "application/json")
	request.RemoteAddr = net.JoinHostPort(sbx.Resources.Slot.HostIP.String(), "4321")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	require.Equal(t, http.StatusOK, response.Code)
	result := <-collectorResults
	require.NoError(t, result.err)
	assert.Equal(t, "hello", result.payload["message"])
	assert.Equal(t, sbx.Runtime.SandboxID, result.payload["instanceID"])
	assert.Equal(t, sbx.Runtime.TemplateID, result.payload["envID"])
	assert.Equal(t, sbx.Runtime.TeamID, result.payload["teamID"])
	assert.Equal(t, sbx.Runtime.BuildID, result.payload["buildID"])
	assert.Equal(t, "batch", result.payload["workload_type"])
	assert.Equal(t, "job-1", result.payload["workload_id"])
	assert.Equal(t, "7", result.payload["workload_revision"])

	for _, field := range []string{
		"sandboxID", "sandbox_id", "sandbox.id",
		"env_id", "env.id", "templateID", "template_id", "template.id",
		"team_id", "team.id",
		"build_id", "build.id",
		"internal",
	} {
		assert.NotContains(t, result.payload, field)
	}
}

func TestAPIStoreLogsWritesSandboxLogsToTheServiceLogWhenNoCollectorIsConfigured(t *testing.T) {
	t.Parallel()

	// A real JSON encoder shows the line as it reaches the process output.
	var output bytes.Buffer
	core := zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&output), zap.InfoLevel)
	router, sbx := sandboxLogRouterWithLogger(t, "", logger.NewTracedLoggerFromCore(core))
	request := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/logs", strings.NewReader(`{"instanceID":"sandbox-1","message":"hello","team_id":"forged"}`))
	request.Header.Set("Content-Type", "application/json")
	request.RemoteAddr = net.JoinHostPort(sbx.Resources.Slot.HostIP.String(), "4321")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	require.Equal(t, http.StatusOK, response.Code)
	var entry struct {
		Message string         `json:"msg"`
		Line    map[string]any `json:"sandbox_log"`
	}
	require.NoError(t, json.Unmarshal(output.Bytes(), &entry))
	assert.Equal(t, "sandbox log", entry.Message)
	line := entry.Line
	assert.Equal(t, "hello", line["message"])
	assert.Equal(t, sbx.Runtime.SandboxID, line["instanceID"])
	assert.Equal(t, sbx.Runtime.TeamID, line["teamID"])
	assert.NotContains(t, line, "team_id")
}

func TestAPIStoreLogsOmitsUnknownBuildAndCountsMissingTeam(t *testing.T) { //nolint:paralleltest // swaps package-global metric instrument
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, meterProvider.Shutdown(t.Context())) })
	testCounter, err := meterProvider.Meter(
		"github.com/e2b-dev/infra/packages/orchestrator/pkg/hyperloopserver/handlers",
	).Int64Counter(logForwardWriteCountName)
	require.NoError(t, err)
	previousCounter := logForwardWriteCount
	logForwardWriteCount = testCounter
	t.Cleanup(func() { logForwardWriteCount = previousCounter })

	type collectorResult struct {
		payload map[string]any
		err     error
	}

	collectorResults := make(chan collectorResult, 1)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		payload := make(map[string]any)
		err := json.NewDecoder(r.Body).Decode(&payload)
		collectorResults <- collectorResult{payload: payload, err: err}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(collector.Close)

	hostIP := net.IPv4(127, 0, 0, 4)
	sbx := &sandbox.Sandbox{
		LifecycleStartedAt: time.Now().UTC().Add(-time.Minute),
		Metadata: &sandbox.Metadata{
			Runtime: sandboxtypes.RuntimeMetadata{
				SandboxID:  "sandbox-1",
				TemplateID: "template-1",
			},
		},
		Resources: &sandbox.Resources{
			Slot: &network.Slot{HostIP: hostIP},
		},
	}
	sandboxes := sandbox.NewSandboxesMap()
	sandboxes.AssignNetwork(t.Context(), sbx)

	store := NewHyperloopStore(logger.NewNopLogger(), sandboxes, collector.URL, nil)
	router := gin.New()
	router.POST("/logs", store.Logs)

	request := httptest.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		"/logs",
		strings.NewReader(`{"instanceID":"sandbox-1","buildID":"untrusted-build","team_id":"untrusted-team","workload_id":"untrusted-job","workload_revision":99,"workload_type":"untrusted","message":"hello"}`),
	)
	request.Header.Set("Content-Type", "application/json")
	request.RemoteAddr = net.JoinHostPort(hostIP.String(), "4321")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	require.Equal(t, http.StatusOK, response.Code)
	result := <-collectorResults
	require.NoError(t, result.err)
	assert.NotContains(t, result.payload, "buildID")
	assert.NotContains(t, result.payload, "team_id")
	assert.Empty(t, result.payload["teamID"])
	assert.Empty(t, result.payload["workload_type"], "the guest cannot name a workload the sandbox does not have")
	assert.Empty(t, result.payload["workload_id"])
	assert.Empty(t, result.payload["workload_revision"])

	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &metrics))
	require.Len(t, metrics.ScopeMetrics, 1)
	require.Len(t, metrics.ScopeMetrics[0].Metrics, 1)
	sum, ok := metrics.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
	require.True(t, ok)
	degraded := attribute.NewSet(
		attribute.String("route", "ingest"),
		attribute.String("result", "degraded"),
		attribute.String("reason", "missing_team_id"),
	)
	var degradedCount int64
	for _, point := range sum.DataPoints {
		if point.Attributes.Equals(&degraded) {
			degradedCount = point.Value
		}
	}
	assert.Equal(t, int64(1), degradedCount)
}

func TestAPIStoreLogsRejectsMismatchedInstanceIDBeforeReplacingIdentity(t *testing.T) {
	t.Parallel()

	var collectorRequests atomic.Int64
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		collectorRequests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(collector.Close)

	hostIP := net.IPv4(127, 0, 0, 3)
	sbx := &sandbox.Sandbox{
		LifecycleStartedAt: time.Now().UTC().Add(-time.Minute),
		Metadata: &sandbox.Metadata{
			Runtime: sandboxtypes.RuntimeMetadata{
				SandboxID:  "sandbox-1",
				TemplateID: "template-1",
				TeamID:     "team-1",
			},
		},
		Resources: &sandbox.Resources{
			Slot: &network.Slot{HostIP: hostIP},
		},
	}
	sandboxes := sandbox.NewSandboxesMap()
	sandboxes.AssignNetwork(t.Context(), sbx)

	store := NewHyperloopStore(logger.NewNopLogger(), sandboxes, collector.URL, nil)
	router := gin.New()
	router.POST("/logs", store.Logs)

	request := httptest.NewRequestWithContext(
		t.Context(),
		http.MethodPost,
		"/logs",
		strings.NewReader(`{"instanceID":"other-sandbox","sandbox.id":"sandbox-1","message":"hello"}`),
	)
	request.Header.Set("Content-Type", "application/json")
	request.RemoteAddr = net.JoinHostPort(hostIP.String(), "4321")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)

	assert.Equal(t, http.StatusBadRequest, response.Code)
	assert.Zero(t, collectorRequests.Load())
}

func TestLogForwardWriteCountName(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "orchestrator.hyperloop.log_forward.write_count", logForwardWriteCountName)
}

func TestHasStaleLogTimestamp(t *testing.T) {
	t.Parallel()

	lifecycleStart, err := time.Parse(envdTimestampLayout, "2026-07-16T10:00:00Z")
	require.NoError(t, err)

	t.Run("timestamp from the snapshot-restored clock is stale", func(t *testing.T) {
		t.Parallel()

		payload := map[string]any{"timestamp": "2026-06-09T08:00:00.123456789Z"}

		assert.True(t, hasStaleLogTimestamp(payload, lifecycleStart))
	})

	t.Run("timestamp after lifecycle start is not stale", func(t *testing.T) {
		t.Parallel()

		freshRaw := lifecycleStart.Add(time.Second).Format(envdTimestampLayout)
		payload := map[string]any{"timestamp": freshRaw}

		assert.False(t, hasStaleLogTimestamp(payload, lifecycleStart))
	})

	t.Run("timestamp at lifecycle start is not stale", func(t *testing.T) {
		t.Parallel()

		payload := map[string]any{"timestamp": lifecycleStart.Format(envdTimestampLayout)}

		assert.False(t, hasStaleLogTimestamp(payload, lifecycleStart))
	})

	t.Run("timestamp at the cutoff is not stale", func(t *testing.T) {
		t.Parallel()

		cutoffRaw := lifecycleStart.Add(-clockSkewTolerance).Format(envdTimestampLayout)
		payload := map[string]any{"timestamp": cutoffRaw}

		assert.False(t, hasStaleLogTimestamp(payload, lifecycleStart))
	})

	t.Run("timestamp within clock-skew tolerance is not stale", func(t *testing.T) {
		t.Parallel()

		withinToleranceRaw := lifecycleStart.Add(-clockSkewTolerance / 2).Format(envdTimestampLayout)
		payload := map[string]any{"timestamp": withinToleranceRaw}

		assert.False(t, hasStaleLogTimestamp(payload, lifecycleStart))
	})

	t.Run("timestamp past the cutoff is stale", func(t *testing.T) {
		t.Parallel()

		staleRaw := lifecycleStart.Add(-clockSkewTolerance - time.Second).Format(envdTimestampLayout)
		payload := map[string]any{"timestamp": staleRaw}

		assert.True(t, hasStaleLogTimestamp(payload, lifecycleStart))
	})

	t.Run("zero lifecycle start disables stale detection", func(t *testing.T) {
		t.Parallel()

		payload := map[string]any{"timestamp": "2026-06-09T08:00:00Z"}

		assert.False(t, hasStaleLogTimestamp(payload, time.Time{}))
	})

	t.Run("missing timestamp is not stale", func(t *testing.T) {
		t.Parallel()

		payload := map[string]any{"message": "hello"}

		assert.False(t, hasStaleLogTimestamp(payload, lifecycleStart))
	})

	t.Run("non-string timestamp is not stale", func(t *testing.T) {
		t.Parallel()

		payload := map[string]any{"timestamp": 12345}

		assert.False(t, hasStaleLogTimestamp(payload, lifecycleStart))
	})

	t.Run("invalid timestamp is not stale", func(t *testing.T) {
		t.Parallel()

		payload := map[string]any{"timestamp": "not-a-time"}

		assert.False(t, hasStaleLogTimestamp(payload, lifecycleStart))
	})
}

func TestAPIStoreLogsSamplesStaleTimestampWarning(t *testing.T) { //nolint:paralleltest // swaps package-global metric instrument
	reader := sdkmetric.NewManualReader()
	meterProvider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, meterProvider.Shutdown(t.Context())) })
	testCounter, err := meterProvider.Meter(
		"github.com/e2b-dev/infra/packages/orchestrator/pkg/hyperloopserver/handlers",
	).Int64Counter(logForwardWriteCountName)
	require.NoError(t, err)
	previousCounter := logForwardWriteCount
	logForwardWriteCount = testCounter
	t.Cleanup(func() { logForwardWriteCount = previousCounter })

	var collectorRequests atomic.Int64
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		collectorRequests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(collector.Close)

	core, observedLogs := observer.New(zap.WarnLevel)
	testLogger := logger.NewTracedLoggerFromCore(core)
	lifecycleStart := time.Now().UTC()
	hostIP := net.IPv4(127, 0, 0, 2)
	sbx := &sandbox.Sandbox{
		LifecycleStartedAt: lifecycleStart,
		Metadata: &sandbox.Metadata{
			Runtime: sandboxtypes.RuntimeMetadata{
				SandboxID:  "sandbox-1",
				TemplateID: "template-1",
				TeamID:     "team-1",
			},
		},
		Resources: &sandbox.Resources{
			Slot: &network.Slot{HostIP: hostIP},
		},
	}
	sandboxes := sandbox.NewSandboxesMap()
	sandboxes.AssignNetwork(t.Context(), sbx)

	store := NewHyperloopStore(testLogger, sandboxes, collector.URL, nil)
	router := gin.New()
	router.POST("/logs", store.Logs)

	postLog := func(timestamp time.Time) *httptest.ResponseRecorder {
		t.Helper()

		request := httptest.NewRequestWithContext(
			t.Context(),
			http.MethodPost,
			"/logs",
			strings.NewReader(fmt.Sprintf(
				`{"instanceID":"sandbox-1","timestamp":%q,"message":"hello"}`,
				timestamp.Format(envdTimestampLayout),
			)),
		)
		request.Header.Set("Content-Type", "application/json")
		request.RemoteAddr = net.JoinHostPort(hostIP.String(), "4321")
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)

		return response
	}

	staleTimestamp := lifecycleStart.Add(-clockSkewTolerance - time.Second)
	for range 50 {
		response := postLog(staleTimestamp)
		assert.Equal(t, http.StatusBadRequest, response.Code)
	}

	warnings := observedLogs.FilterMessage(staleLogWarningMessage).All()
	require.Len(t, warnings, 1)
	assert.Equal(t, sbx.Runtime.SandboxID, warnings[0].ContextMap()["sandbox.id"])
	assert.NotContains(t, warnings[0].ContextMap(), "suppressed_since_last")
	assert.Zero(t, collectorRequests.Load())

	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &metrics))
	require.Len(t, metrics.ScopeMetrics, 1)
	require.Len(t, metrics.ScopeMetrics[0].Metrics, 1)
	metric := metrics.ScopeMetrics[0].Metrics[0]
	assert.Equal(t, logForwardWriteCountName, metric.Name)
	sum, ok := metric.Data.(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, sum.DataPoints, 1)
	assert.Equal(t, int64(50), sum.DataPoints[0].Value)
	assert.Equal(t, attribute.NewSet(
		attribute.String("route", "ingest"),
		attribute.String("result", "dropped"),
		attribute.String("reason", "stale_timestamp"),
	), sum.DataPoints[0].Attributes)

	response := postLog(lifecycleStart.Add(time.Second))
	assert.Equal(t, http.StatusOK, response.Code)
	assert.Equal(t, int64(1), collectorRequests.Load())
}

func TestHyperloopStoreSharesCollectorConnections(t *testing.T) {
	t.Parallel()

	const forwards = 96
	started := make(chan struct{}, forwards)
	release := make(chan struct{}, forwards)
	stop := make(chan struct{})
	var newConns atomic.Int64
	collector := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		started <- struct{}{}
		select {
		case <-release:
		case <-stop:
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	collector.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	collector.Start()
	t.Cleanup(collector.Close)

	router, sbx := sandboxLogRouter(t, collector.URL)
	body := fmt.Sprintf(`{"instanceID":%q,"message":"line"}`, sbx.Runtime.SandboxID)
	source := net.JoinHostPort(sbx.Resources.Slot.HostIP.String(), "4321")
	var wg sync.WaitGroup
	t.Cleanup(func() {
		close(stop)
		wg.Wait()
	})
	for range 2 {
		for range forwards {
			wg.Go(func() {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/logs", strings.NewReader(body))
				req.RemoteAddr = source
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				assert.Equal(t, http.StatusOK, rec.Code)
			})
		}
		deadline := time.After(3 * time.Second)
		for range forwards {
			select {
			case <-started:
			case <-deadline:
				require.Fail(t, "primary forwards queued behind slow requests")
			}
		}
		for range forwards {
			release <- struct{}{}
		}
		wg.Wait()
	}

	assert.LessOrEqual(t, newConns.Load(), int64(forwards+forwards/2), "the next burst should reuse the previous burst's connections")
}
