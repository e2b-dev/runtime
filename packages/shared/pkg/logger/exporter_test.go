package logger

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestPostLogStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		status  int
		wantErr bool
	}{
		{name: "success", status: http.StatusNoContent},
		{name: "accepted", status: http.StatusAccepted},
		{name: "unprocessable", status: http.StatusUnprocessableEntity, wantErr: true},
		{name: "bad gateway", status: http.StatusBadGateway, wantErr: true},
		{name: "client error", status: http.StatusBadRequest, wantErr: true},
		{name: "server error", status: http.StatusServiceUnavailable, wantErr: true},
		{name: "rate limited", status: http.StatusTooManyRequests, wantErr: true},
		{name: "internal server error", status: http.StatusInternalServerError, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte("collector diagnostic"))
			}))
			t.Cleanup(server.Close)

			err := PostLog(t.Context(), server.Client(), server.URL, []byte(`{"secret":"not-in-error"}`), 0)
			if tt.wantErr {
				require.Error(t, err)
				require.NotContains(t, err.Error(), "not-in-error", "error contains request payload")
				require.NotContains(t, err.Error(), "collector diagnostic")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestPostLogTimeouts(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		<-release
	}))
	t.Cleanup(func() {
		close(release)
		server.Close()
	})

	for _, tc := range []struct {
		name          string
		clientTimeout time.Duration
		routeTimeout  time.Duration
	}{
		{"route deadline", 10 * time.Second, 50 * time.Millisecond},
		{"client deadline", 50 * time.Millisecond, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := &http.Client{Timeout: tc.clientTimeout}
			start := time.Now()
			err := PostLog(t.Context(), client, server.URL, []byte(`{}`), tc.routeTimeout)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Less(t, time.Since(start), 2*time.Second)
		})
	}
}

// TestHTTPWriterWaitGroupReuse tests the race condition where WaitGroup is reused
// before previous Wait has returned, which should panic with:
// "sync: WaitGroup is reused before previous Wait has returned"
func TestHTTPWriterWaitGroupReuse(t *testing.T) {
	t.Parallel()
	// Create a mock HTTP server that responds slowly to increase chance of race
	requestCount := atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requestCount.Add(1)
		// Small delay to simulate network latency and increase race window
		time.Sleep(1 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(func() {
		server.Close()
	})

	ctx := t.Context()
	writer := NewHTTPWriter(ctx, server.URL)

	// Use a channel to detect panics
	panicChan := make(chan any, 1)
	done := make(chan bool)

	go func() {
		defer func() {
			if r := recover(); r != nil {
				panicChan <- r
			}
			close(done)
		}()

		// Run multiple iterations to increase likelihood of hitting the race
		for range 20 {
			var wg sync.WaitGroup

			// Spawn multiple goroutines that write concurrently
			numWriters := 5
			for i := range numWriters {
				wg.Go(func() {
					// Write multiple log lines
					for j := range 3 {
						logLine := fmt.Sprintf(`{"level":"info","msg":"test log %d-%d"}`+"\n", i, j)
						_, err := writer.Write([]byte(logLine))
						assert.NoError(t, err) //nolint:testifylint // runs on a wg.Go goroutine, not the test goroutine
						// Yield to increase chance of interleaving
						runtime.Gosched()
					}
				})
			}

			// Spawn multiple goroutines that call Sync() concurrently
			numSyncers := 2
			for range numSyncers {
				wg.Go(func() {
					runtime.Gosched() // Let some Write() calls happen first
					err := writer.Sync()
					assert.NoError(t, err) //nolint:testifylint // runs on a wg.Go goroutine, not the test goroutine
					// Immediately try to write again after sync
					// This creates the race: Sync() is waiting on WaitGroup,
					// but Write() immediately tries to reuse it
					logLine := `{"level":"info","msg":"post-sync log"}` + "\n"
					_, err = writer.Write([]byte(logLine))
					assert.NoError(t, err, "write after sync")
				})
			}

			// Wait for all goroutines to complete
			wg.Wait()

			// Final sync to wait for any pending writes
			err := writer.Sync()
			assert.NoError(t, err, "final sync")
		}
	}()

	// Wait for test to complete or timeout
	select {
	case panicMsg := <-panicChan:
		require.Failf(t, "PANIC detected", "%v", panicMsg)
	case <-done:
	case <-time.After(30 * time.Second):
		require.Fail(t, "Test timed out")
	}
}

// TestHTTPWriterConcurrentWriteSync tests heavy concurrent usage
// This is a more aggressive test that tries to trigger the race condition
func TestHTTPWriterConcurrentWriteSync(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(func() {
		server.Close()
	})

	ctx := t.Context()
	writer := NewHTTPWriter(ctx, server.URL)

	// Detect if panic occurs
	var panicDetected atomic.Bool

	// Run the test for a short duration with moderate concurrency
	stopChan := make(chan struct{})
	var testWg sync.WaitGroup

	// Writer goroutines
	for range 5 {
		testWg.Go(func() {
			defer func() {
				if r := recover(); r != nil {
					panicDetected.Store(true)
					t.Logf("PANIC in writer: %v", r)
				}
			}()

			for {
				select {
				case <-stopChan:
					return
				default:
					logLine := `{"level":"info","msg":"test"}` + "\n"
					writer.Write([]byte(logLine))
					// Small sleep to avoid overwhelming the server
					time.Sleep(1 * time.Millisecond)
					runtime.Gosched()
				}
			}
		})
	}

	// Sync goroutines - these call Sync() repeatedly
	for range 3 {
		testWg.Go(func() {
			defer func() {
				if r := recover(); r != nil {
					panicDetected.Store(true)
					t.Logf("PANIC in syncer: %v", r)
				}
			}()

			for {
				select {
				case <-stopChan:
					return
				default:
					writer.Sync()
					// Small sleep to avoid overwhelming the server
					time.Sleep(2 * time.Millisecond)
					runtime.Gosched()
				}
			}
		})
	}

	// Let the test run for a short duration
	time.Sleep(500 * time.Millisecond)
	close(stopChan)
	testWg.Wait()

	// Final sync
	err := writer.Sync()
	require.NoError(t, err, "final sync")

	require.False(t, panicDetected.Load(), "Race condition detected: WaitGroup reuse panic occurred")
}

// TestHTTPWriterSequentialWrites tests basic sequential write and sync
func TestHTTPWriterSequentialWrites(t *testing.T) {
	t.Parallel()
	var requestCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requestCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(func() {
		server.Close()
	})

	ctx := t.Context()
	writer := NewHTTPWriter(ctx, server.URL)

	// Write multiple log lines
	logLines := []string{
		`{"level":"info","msg":"line 1"}` + "\n",
		`{"level":"warn","msg":"line 2"}` + "\n",
		`{"level":"error","msg":"line 3"}` + "\n",
	}

	for _, line := range logLines {
		n, err := writer.Write([]byte(line))
		require.NoError(t, err)
		assert.Equal(t, len(line), n)
	}

	// Sync to ensure all writes complete
	err := writer.Sync()
	require.NoError(t, err)

	// Give a moment for async operations to complete
	time.Sleep(100 * time.Millisecond)

	assert.Equal(t, int32(len(logLines)), requestCount.Load())
}

func TestHTTPWriterReusesConnectionsAcrossCollectors(t *testing.T) {
	t.Parallel()

	const burst = collectorConnsPerHost
	release := make(chan struct{}, burst)
	stop := make(chan struct{})
	startCollector := func() (*httptest.Server, <-chan string) {
		peers := make(chan string, burst)
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			peers <- r.RemoteAddr
			select {
			case <-release:
			case <-stop:
			}
		}))
		t.Cleanup(server.Close)

		return server, peers
	}
	first, firstPeers := startCollector()
	second, secondPeers := startCollector()
	t.Cleanup(func() { close(stop) })

	var target atomic.Pointer[httptest.Server]
	writer := NewDynamicHTTPWriter(t.Context(), first.URL, func(context.Context) LogRoute {
		return LogRoute{PrimaryURL: target.Load().URL}
	})
	writeBurst := func(server *httptest.Server, peers <-chan string) []string {
		t.Helper()
		target.Store(server)
		for range burst {
			_, err := writer.Write([]byte(`{"msg":"line"}`))
			require.NoError(t, err)
		}
		var addrs []string
		deadline := time.After(3 * time.Second)
		for range burst {
			select {
			case addr := <-peers:
				addrs = append(addrs, addr)
			case <-deadline:
				require.Fail(t, "collector did not receive the burst")
			}
		}
		for range burst {
			release <- struct{}{}
		}
		require.NoError(t, writer.Sync())

		return addrs
	}

	warm := writeBurst(first, firstPeers)
	writeBurst(second, secondPeers)
	assert.ElementsMatch(t, warm, writeBurst(first, firstPeers))
}

func TestHTTPWriterBoundsPendingWritesWhileCollectorStalls(t *testing.T) {
	t.Parallel()

	release := make(chan struct{})
	releaseAll := sync.OnceFunc(func() { close(release) })

	var mu sync.Mutex
	var inflight, maxInflight int
	var delivered atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		inflight++
		maxInflight = max(maxInflight, inflight)
		mu.Unlock()

		<-release

		mu.Lock()
		inflight--
		mu.Unlock()
		delivered.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(func() {
		releaseAll()
		server.Close()
	})

	writer := NewHTTPWriter(t.Context(), server.URL)

	line := append(bytes.Repeat([]byte("x"), 64<<10), '\n')
	const writes = 400
	for range writes {
		_, err := writer.Write(line)
		require.NoError(t, err)
	}

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()

		return inflight >= maxSenders
	}, 5*time.Second, time.Millisecond)
	releaseAll()
	require.NoError(t, writer.Sync())

	mu.Lock()
	assert.LessOrEqual(t, maxInflight, maxSenders)
	mu.Unlock()

	// Senders take writes off the queue while the loop above still runs, so up
	// to maxSenders more than the queue holds can be accepted.
	queueCapacity := int64(maxQueuedBytes / len(line))
	assert.GreaterOrEqual(t, delivered.Load(), queueCapacity)
	assert.LessOrEqual(t, delivered.Load(), queueCapacity+maxSenders)
}

func TestQueueOverflowCountsEachMissedDestination(t *testing.T) { //nolint:paralleltest // swaps the package counter
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	counter, err := provider.Meter("github.com/e2b-dev/infra/packages/shared/pkg/logger").Int64Counter("writes")
	require.NoError(t, err)
	original := logWriterWriteCount
	logWriterWriteCount = counter
	t.Cleanup(func() {
		logWriterWriteCount = original
		require.NoError(t, provider.Shutdown(t.Context()))
	})

	writer := NewDynamicHTTPWriter(t.Context(), "http://primary.invalid", func(context.Context) LogRoute {
		return LogRoute{ShadowURLs: []string{"http://shadow.invalid/a", "http://shadow.invalid/b"}}
	})
	payload := bytes.Repeat([]byte{'x'}, maxQueuedBytes+1)
	copy(payload, "a\n\n")
	_, err = writer.Write(payload)
	require.NoError(t, err)

	var metrics metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &metrics))
	require.Len(t, metrics.ScopeMetrics, 1)
	require.Len(t, metrics.ScopeMetrics[0].Metrics, 1)
	sum, ok := metrics.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
	require.True(t, ok)
	drops := make(map[string]int64)
	for _, point := range sum.DataPoints {
		route, _ := point.Attributes.Value("route")
		result, _ := point.Attributes.Value("result")
		reason, _ := point.Attributes.Value("reason")
		assert.Equal(t, "dropped", result.AsString())
		assert.Equal(t, "saturated", reason.AsString())
		drops[route.AsString()] = point.Value
	}
	assert.Equal(t, map[string]int64{"primary": 2, "shadow": 4}, drops)
}

type slowCollector struct{ delivered atomic.Int64 }

func (s *slowCollector) RoundTrip(req *http.Request) (*http.Response, error) {
	defer req.Body.Close()
	select {
	case <-time.After(6 * time.Second):
		s.delivered.Add(1)

		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
}

func TestHTTPWriterDrainIncludesTimedOutSyncs(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		collector := &slowCollector{}
		writer := NewCollectorWriter(t.Context(), "http://collector.test", nil)
		writer.primaryClient.Transport = collector

		_, err := writer.Write(bytes.Repeat([]byte("build\n"), 6))
		require.NoError(t, err)
		for range 2 {
			start := time.Now()
			require.NoError(t, writer.Sync())
			require.Equal(t, writer.primaryClient.Timeout, time.Since(start))
		}

		_, err = writer.Write([]byte("another build"))
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		require.NoError(t, writer.Drain(ctx))
		assert.EqualValues(t, 7, collector.delivered.Load(), "shutdown must also wait for the unfinished build")
	})
}

// TestDynamicHTTPWriterPrimaryAndShadow verifies primary + shadow fan-out.
func TestDynamicHTTPWriterPrimaryAndShadow(t *testing.T) {
	t.Parallel()

	var primaryCount, shadowCount atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		primaryCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(primary.Close)
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		shadowCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(shadow.Close)

	resolve := func(context.Context) LogRoute {
		return LogRoute{
			PrimaryURL:              primary.URL,
			ShadowURLs:              []string{shadow.URL},
			Timeout:                 2 * time.Second,
			MaxInflightShadowWrites: 1,
		}
	}

	writer := NewDynamicHTTPWriter(t.Context(), primary.URL, resolve)
	_, err := writer.Write([]byte(`{"level":"info","msg":"line"}` + "\n"))
	require.NoError(t, err)
	require.NoError(t, writer.Sync())

	assert.Equal(t, int32(1), primaryCount.Load())
	require.Eventually(t, func() bool { return shadowCount.Load() == 1 }, 3*time.Second, time.Millisecond)
}

// TestDynamicHTTPWriterShadowFailureIgnored verifies a broken shadow does not
// affect the primary write.
func TestDynamicHTTPWriterShadowFailureIgnored(t *testing.T) {
	t.Parallel()

	var primaryCount atomic.Int32
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		primaryCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(primary.Close)
	shadowAttempted := make(chan struct{}, 1)
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		shadowAttempted <- struct{}{}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(shadow.Close)

	resolve := func(context.Context) LogRoute {
		return LogRoute{
			PrimaryURL:              primary.URL,
			ShadowURLs:              []string{shadow.URL},
			Timeout:                 500 * time.Millisecond,
			MaxInflightShadowWrites: 1,
		}
	}

	writer := NewDynamicHTTPWriter(t.Context(), primary.URL, resolve).(*HTTPWriter)
	require.NoError(t, writer.routeLogLine([]byte(`{"msg":"x"}`)), "primary failed because shadow returned an error")

	select {
	case <-shadowAttempted:
	case <-time.After(time.Second):
		require.Fail(t, "shadow request was not attempted")
	}

	assert.Equal(t, int32(1), primaryCount.Load(), "expected 1 primary request despite shadow failure")
}

func TestHTTPWriterPrimaryDoesNotWaitForShadowOnSameHost(t *testing.T) {
	t.Parallel()

	const shadowLimit = collectorConnsPerHost + 1
	started := make(chan struct{}, shadowLimit)
	release := make(chan struct{})
	delivered := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/shadow" {
			started <- struct{}{}
			<-release

			return
		}
		body, _ := io.ReadAll(r.Body)
		if string(body) == "probe" {
			close(delivered)
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	writer := NewDynamicHTTPWriter(t.Context(), server.URL, func(context.Context) LogRoute {
		return LogRoute{ShadowURLs: []string{server.URL + "/shadow"}, MaxInflightShadowWrites: shadowLimit}
	})
	for range shadowLimit {
		_, err := writer.Write([]byte("warm"))
		require.NoError(t, err)
	}
	deadline := time.After(3 * time.Second)
	for range shadowLimit {
		select {
		case <-started:
		case <-deadline:
			require.Fail(t, "shadow connections did not fill")
		}
	}
	_, err := writer.Write([]byte("probe"))
	require.NoError(t, err)
	select {
	case <-delivered:
	case <-time.After(2 * time.Second):
		require.Fail(t, "primary write waited for the stalled shadow")
	}
}

// TestDynamicHTTPWriterShadowFanoutBounded verifies shadow writes are capped by
// the resolved limit: when it is saturated by in-flight (blocked) shadow
// requests, additional shadow writes are dropped while the primary always
// succeeds.
func TestDynamicHTTPWriterShadowFanoutBounded(t *testing.T) {
	t.Parallel()

	var primaryCount, shadowStarted atomic.Int32

	// release gates the shadow handler so we can hold the semaphore slots.
	release := make(chan struct{})
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		primaryCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(primary.Close)
	shadow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		shadowStarted.Add(1)
		<-release // block, holding a semaphore slot
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(shadow.Close)
	t.Cleanup(func() { close(release) })

	const shadowCap = 2
	resolve := func(context.Context) LogRoute {
		return LogRoute{
			PrimaryURL:              primary.URL,
			ShadowURLs:              []string{shadow.URL},
			Timeout:                 5 * time.Second,
			MaxInflightShadowWrites: shadowCap,
		}
	}

	writer := NewDynamicHTTPWriter(t.Context(), primary.URL, resolve)

	const writes = 50
	for range writes {
		_, err := writer.Write([]byte(`{"msg":"x"}` + "\n"))
		require.NoError(t, err)
	}
	require.NoError(t, writer.Sync())

	// Wait until the shadow slots are saturated (bounded, no unbounded growth).
	deadline := time.Now().Add(5 * time.Second)
	for shadowStarted.Load() < int32(shadowCap) && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}

	assert.LessOrEqual(t, shadowStarted.Load(), int32(shadowCap), "concurrent shadow writes")
	assert.Equal(t, int32(writes), primaryCount.Load())
}

// TestDynamicHTTPWriterNilResolverIsLegacy verifies a nil resolver behaves like
// the legacy writer (sends to the fixed endpoint).
func TestDynamicHTTPWriterNilResolverIsLegacy(t *testing.T) {
	t.Parallel()

	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		count.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	writer := NewDynamicHTTPWriter(t.Context(), server.URL, nil)
	_, err := writer.Write([]byte(`{"msg":"x"}` + "\n"))
	require.NoError(t, err)
	require.NoError(t, writer.Sync())
	time.Sleep(100 * time.Millisecond)

	assert.Equal(t, int32(1), count.Load(), "expected 1 request with nil resolver")
}

// TestHTTPWriterWriteContinuesAfterFailedLine verifies a line the collector
// rejects does not stop the remaining lines of the same Write from being sent.
func TestHTTPWriterWriteContinuesAfterFailedLine(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var delivered []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if string(body) == "rejected" {
			w.WriteHeader(http.StatusInternalServerError)

			return
		}
		mu.Lock()
		delivered = append(delivered, string(body))
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	writer := NewHTTPWriter(t.Context(), server.URL)
	_, err := writer.Write([]byte("first\nrejected\nsecond\nthird"))
	require.NoError(t, err)
	require.NoError(t, writer.Sync())

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []string{"first", "second", "third"}, delivered)
}

// TestRouteFailureLogReportsAtMostOncePerInterval verifies failures from many
// Writes are folded into one stderr report per interval, with nothing lost
// from the counts.
func TestRouteFailureLogReportsAtMostOncePerInterval(t *testing.T) {
	t.Parallel()

	var failures routeFailureLog
	start := time.Now()
	sendErr := errors.New("collector down")

	msg, ok := failures.record(start, 1, 10, sendErr)
	require.True(t, ok, "first failure must be reported immediately")
	assert.Equal(t, "dropped 1 log line(s) (10 bytes) while routing since the last report; last error: collector down", msg)

	_, ok = failures.record(start.Add(time.Second), 2, 20, sendErr)
	assert.False(t, ok)
	_, ok = failures.record(start.Add(routeFailureLogInterval-time.Nanosecond), 1, 5, sendErr)
	assert.False(t, ok)

	msg, ok = failures.record(start.Add(routeFailureLogInterval), 1, 7, sendErr)
	require.True(t, ok, "a failure after the interval must be reported")
	assert.Contains(t, msg, "dropped 4 log line(s) (32 bytes)")
}
