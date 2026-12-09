package loki

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/e2b-dev/infra/packages/shared/pkg/logs"
)

const (
	emptyStreamsBody = `{"status":"success","data":{"resultType":"streams","result":[]}}`
	oneEntryBody     = `{"status":"success","data":{"resultType":"streams","result":[{"stream":{},"values":[["1764400000000000001","line"]]}]}}`
)

func respondWith(t *testing.T, status int, body string) (*httptest.Server, *atomic.Int32) {
	t.Helper()

	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	return server, &requests
}

func stallingServer(t *testing.T, partialBody string) *httptest.Server {
	t.Helper()

	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if partialBody != "" {
			_, _ = w.Write([]byte(partialBody))
			_ = http.NewResponseController(w).Flush()
		}

		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { close(release) })

	return server
}

func droppingServer(t *testing.T) *httptest.Server {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}

		_ = conn.Close()
	}))
	t.Cleanup(server.Close)

	return server
}

func queryOnce(ctx context.Context, c *client) (*QueryResponse, error) {
	return c.queryRange(ctx, "{a=`b`}", 10, time.Unix(1, 0), time.Unix(2, 0), logs.DirectionForward)
}

func TestNewClient_IgnoresEnvironmentProxy(t *testing.T) {
	t.Parallel()

	transport, ok := newClient("http://loki.example", "", "").httpClient.Transport.(*http.Transport)
	require.True(t, ok)
	assert.Nil(t, transport.Proxy)
}

func TestQueryRange_Request(t *testing.T) {
	t.Parallel()

	start := time.Unix(1764400000, 123456789)
	end := time.Unix(1764403600, 987654321)

	testCases := []struct {
		name          string
		addressSuffix string
		direction     logs.Direction
		expectedPath  string
		expectedDir   string
	}{
		{name: "bare_address", addressSuffix: "", direction: logs.DirectionForward, expectedPath: "/loki/api/v1/query_range", expectedDir: "FORWARD"},
		{name: "trailing_slash", addressSuffix: "/", direction: logs.DirectionBackward, expectedPath: "/loki/api/v1/query_range", expectedDir: "BACKWARD"},
		{name: "path_prefix", addressSuffix: "/prefix", direction: logs.DirectionForward, expectedPath: "/prefix/loki/api/v1/query_range", expectedDir: "FORWARD"},
		{name: "path_prefix_trailing_slash", addressSuffix: "/prefix/", direction: logs.DirectionBackward, expectedPath: "/prefix/loki/api/v1/query_range", expectedDir: "BACKWARD"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			received := make(chan *http.Request, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received <- r
				_, _ = w.Write([]byte(emptyStreamsBody))
			}))
			t.Cleanup(server.Close)

			query := "{teamID=`team`, sandboxID=`sbx`} | json | message =~ `.*a\\.b&c=d e.*`"
			_, err := newClient(server.URL+tc.addressSuffix, "", "").queryRange(t.Context(), query, 25, start, end, tc.direction)
			require.NoError(t, err)

			r := <-received
			assert.Equal(t, http.MethodGet, r.Method)
			assert.Equal(t, tc.expectedPath, r.URL.Path)
			assert.Equal(t, map[string][]string{
				"query":     {query},
				"limit":     {"25"},
				"start":     {"1764400000123456789"},
				"end":       {"1764403600987654321"},
				"direction": {tc.expectedDir},
			}, map[string][]string(r.URL.Query()))
		})
	}
}

func TestQueryRange_BasicAuth(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name         string
		username     string
		password     string
		expectedAuth bool
	}{
		{name: "username_and_password", username: "user", password: "secret", expectedAuth: true},
		{name: "username_only", username: "user", password: "", expectedAuth: false},
		{name: "password_only", username: "", password: "secret", expectedAuth: false},
		{name: "none", username: "", password: "", expectedAuth: false},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			received := make(chan *http.Request, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				received <- r
				_, _ = w.Write([]byte(emptyStreamsBody))
			}))
			t.Cleanup(server.Close)

			_, err := queryOnce(t.Context(), newClient(server.URL, tc.username, tc.password))
			require.NoError(t, err)

			username, password, ok := (<-received).BasicAuth()
			assert.Equal(t, tc.expectedAuth, ok)
			if tc.expectedAuth {
				assert.Equal(t, tc.username, username)
				assert.Equal(t, tc.password, password)
			}
		})
	}
}

func TestQueryRange_DecodesStreams(t *testing.T) {
	t.Parallel()

	server, _ := respondWith(t, http.StatusOK, `{"status":"success","data":{"resultType":"streams","result":[
		{"stream":{"category":"stdout"},"values":[["1764400000000000002","second"],["1764400000000000001","first"]]},
		{"stream":{"category":"stderr"},"values":[["1764400000000000003","{\"message\":\"third\"}"]]}
	],"stats":{"summary":{"totalEntriesReturned":3}}}}`)

	res, err := queryOnce(t.Context(), newClient(server.URL, "", ""))
	require.NoError(t, err)

	assert.Equal(t, &QueryResponse{
		ResultType: ResultTypeStreams,
		Streams: []Stream{
			{Entries: []Entry{
				{Timestamp: time.Unix(0, 1764400000000000002), Line: "second"},
				{Timestamp: time.Unix(0, 1764400000000000001), Line: "first"},
			}},
			{Entries: []Entry{
				{Timestamp: time.Unix(0, 1764400000000000003), Line: `{"message":"third"}`},
			}},
		},
	}, res)
}

func TestQueryRange_IgnoresElementsAfterTimestampAndLine(t *testing.T) {
	t.Parallel()

	server, _ := respondWith(t, http.StatusOK, strings.Replace(oneEntryBody, `"line"`, `"line",{"structuredMetadata":{"trace":"abc"}},"extra"`, 1))

	res, err := queryOnce(t.Context(), newClient(server.URL, "", ""))
	require.NoError(t, err)
	assert.Equal(t, []Stream{{Entries: []Entry{{Timestamp: time.Unix(0, 1764400000000000001), Line: "line"}}}}, res.Streams)
}

func TestQueryRange_ResponseErrors(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name          string
		status        int
		body          string
		expectedError string
	}{
		{name: "server_error_status", status: http.StatusInternalServerError, body: oneEntryBody, expectedError: "status 500"},
		{name: "too_many_requests_status", status: http.StatusTooManyRequests, body: oneEntryBody, expectedError: "status 429"},
		{name: "body_not_json", status: http.StatusOK, body: "<html>bad gateway</html>", expectedError: "failed to decode loki query response"},
		{name: "empty_body", status: http.StatusOK, body: "", expectedError: "failed to decode loki query response"},
		{name: "status_field_error", status: http.StatusOK, body: strings.Replace(oneEntryBody, "success", "error", 1), expectedError: `status field "error"`},
		{name: "status_field_missing", status: http.StatusOK, body: `{"data":{"resultType":"streams","result":[]}}`, expectedError: `status field ""`},
		{name: "result_type_matrix", status: http.StatusOK, body: `{"status":"success","data":{"resultType":"matrix","result":[]}}`, expectedError: `result type "matrix"`},
		{name: "result_type_missing", status: http.StatusOK, body: `{"status":"success"}`, expectedError: `result type ""`},
		{name: "timestamp_not_integer", status: http.StatusOK, body: strings.Replace(oneEntryBody, "1764400000000000001", "1764400000.5", 1), expectedError: "timestamp is not an integer"},
		{name: "timestamp_not_string", status: http.StatusOK, body: strings.Replace(oneEntryBody, `"1764400000000000001"`, "1764400000000000001", 1), expectedError: errEntryShape.Error()},
		{name: "line_not_string", status: http.StatusOK, body: strings.Replace(oneEntryBody, `"line"`, "5", 1), expectedError: errEntryShape.Error()},
		{name: "line_null", status: http.StatusOK, body: strings.Replace(oneEntryBody, `"line"`, "null", 1), expectedError: errEntryShape.Error()},
		{name: "value_with_one_element", status: http.StatusOK, body: strings.Replace(oneEntryBody, `,"line"`, "", 1), expectedError: errEntryShape.Error()},
		{name: "value_with_no_elements", status: http.StatusOK, body: strings.Replace(oneEntryBody, `"1764400000000000001","line"`, "", 1), expectedError: errEntryShape.Error()},
		{name: "value_not_array", status: http.StatusOK, body: strings.Replace(oneEntryBody, `["1764400000000000001","line"]`, `"line"`, 1), expectedError: errEntryShape.Error()},
		{name: "timestamp_null", status: http.StatusOK, body: strings.Replace(oneEntryBody, `"1764400000000000001"`, "null", 1), expectedError: errEntryShape.Error()},
		{name: "bytes_after_json_value", status: http.StatusOK, body: oneEntryBody + " trailing", expectedError: "failed to decode loki query response"},
		{name: "bad_entry_after_good_entry", status: http.StatusOK, body: strings.Replace(oneEntryBody, `]]`, `],["later","line"]]`, 1), expectedError: "timestamp is not an integer"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			server, requests := respondWith(t, tc.status, tc.body)

			res, err := queryOnce(t.Context(), newClient(server.URL, "", ""))
			require.ErrorContains(t, err, tc.expectedError)
			assert.Nil(t, res)
			assert.Equal(t, int32(1), requests.Load())
		})
	}
}

func TestQueryRange_DoesNotFollowRedirects(t *testing.T) {
	t.Parallel()

	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, "/elsewhere", http.StatusFound)
	}))
	t.Cleanup(server.Close)

	res, err := queryOnce(t.Context(), newClient(server.URL, "", ""))
	require.ErrorContains(t, err, "status 302")
	assert.Nil(t, res)
	assert.Equal(t, int32(1), requests.Load())
}

func TestQueryRange_StatusErrorBoundsBody(t *testing.T) {
	t.Parallel()

	server, _ := respondWith(t, http.StatusBadGateway, "upstream failed: "+strings.Repeat("x", 1<<20))

	_, err := queryOnce(t.Context(), newClient(server.URL, "", ""))
	require.ErrorContains(t, err, "status 502: upstream failed: xxx")
	assert.Less(t, len(err.Error()), 2*errorBodyLimit)
}

func TestQueryRange_TransportError(t *testing.T) {
	t.Parallel()

	server := droppingServer(t)

	res, err := queryOnce(t.Context(), newClient(server.URL, "", ""))
	require.ErrorContains(t, err, "loki query request failed")
	assert.Nil(t, res)
}

func TestQueryRange_ContextCancelled(t *testing.T) {
	t.Parallel()

	server := stallingServer(t, "")

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	res, err := queryOnce(ctx, newClient(server.URL, "", ""))
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, res)
}

func TestQueryRange_ContextDeadline(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name        string
		partialBody string
	}{
		{name: "no_response_headers", partialBody: ""},
		{name: "stalled_body", partialBody: `{"status":"success","data":{"resultType":"streams","result":[`},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			server := stallingServer(t, tc.partialBody)

			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()

			res, err := queryOnce(ctx, newClient(server.URL, "", ""))
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Nil(t, res)
		})
	}
}

func TestQueryRange_ClientTimeout(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name        string
		partialBody string
	}{
		{name: "no_response_headers", partialBody: ""},
		{name: "stalled_body", partialBody: `{"status":"success","data":{"resultType":"streams","result":[`},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			server := stallingServer(t, tc.partialBody)

			c := newClient(server.URL, "", "")
			require.Equal(t, queryTimeout, c.httpClient.Timeout)
			c.httpClient.Timeout = 100 * time.Millisecond

			res, err := queryOnce(t.Context(), c)
			require.ErrorIs(t, err, context.DeadlineExceeded)
			assert.Nil(t, res)
		})
	}
}

func TestQueryRange_ErrorsOmitCredentials(t *testing.T) {
	t.Parallel()

	const password = "p4ssw0rd-in-config"

	dropping := droppingServer(t)
	failing, _ := respondWith(t, http.StatusInternalServerError, "boom")

	testCases := []struct {
		name    string
		address string
	}{
		{name: "transport_error", address: strings.Replace(dropping.URL, "http://", "http://user:"+password+"@", 1)},
		{name: "status_error", address: strings.Replace(failing.URL, "http://", "http://user:"+password+"@", 1)},
		{name: "invalid_address", address: "http://user:" + password + "@host:not-a-port"},
		{name: "invalid_address_control_character", address: "http://user:" + password + "@host/\x7f"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			_, err := queryOnce(t.Context(), newClient(tc.address, "user", password))
			require.Error(t, err)
			assert.NotContains(t, err.Error(), password)
			assert.NotContains(t, err.Error(), "user")
		})
	}
}

func TestLokiQueryProvider_SwallowsQueryErrors(t *testing.T) {
	t.Parallel()

	server, requests := respondWith(t, http.StatusInternalServerError, "boom")

	provider, err := NewLokiQueryProvider(server.URL, "", "")
	require.NoError(t, err)

	buildLogs, err := provider.QueryBuildLogs(t.Context(), "template", "build", time.Unix(1, 0), time.Unix(2, 0), 10, 0, nil, logs.DirectionForward)
	require.NoError(t, err)
	assert.Equal(t, []logs.LogEntry{}, buildLogs)

	sandboxLogs, err := provider.QuerySandboxLogs(t.Context(), "team", "sandbox", time.Unix(1, 0), time.Unix(2, 0), 10, logs.DirectionForward, nil, nil)
	require.NoError(t, err)
	assert.Equal(t, []logs.LogEntry{}, sandboxLogs)

	assert.Equal(t, int32(2), requests.Load())
}

func TestLokiQueryProvider_ReportsQueryErrorsExceptCancellation(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name           string
		derive         func(context.Context) (context.Context, context.CancelFunc)
		expectedReport bool
	}{
		{
			name: "caller_cancelled",
			derive: func(ctx context.Context) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(ctx)
				cancel()

				return ctx, cancel
			},
			expectedReport: false,
		},
		{
			name: "deadline_expired",
			derive: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, 100*time.Millisecond)
			},
			expectedReport: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			server := stallingServer(t, "")
			provider, err := NewLokiQueryProvider(server.URL, "", "")
			require.NoError(t, err)

			recorder := tracetest.NewSpanRecorder()
			tracer := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)).Tracer("github.com/e2b-dev/infra/packages/shared/pkg/logs/loki")

			queries := map[string]func(context.Context) ([]logs.LogEntry, error){
				"build": func(ctx context.Context) ([]logs.LogEntry, error) {
					return provider.QueryBuildLogs(ctx, "template", "build", time.Unix(1, 0), time.Unix(2, 0), 10, 0, nil, logs.DirectionForward)
				},
				"sandbox": func(ctx context.Context) ([]logs.LogEntry, error) {
					return provider.QuerySandboxLogs(ctx, "team", "sandbox", time.Unix(1, 0), time.Unix(2, 0), 10, logs.DirectionForward, nil, nil)
				},
			}

			for name, query := range queries {
				spanCtx, span := tracer.Start(t.Context(), name)
				ctx, cancel := tc.derive(spanCtx)

				entries, err := query(ctx)
				cancel()
				span.End()

				require.NoError(t, err)
				assert.Equal(t, []logs.LogEntry{}, entries)
			}

			spans := recorder.Ended()
			require.Len(t, spans, len(queries))
			for _, span := range spans {
				assert.Equal(t, tc.expectedReport, len(span.Events()) > 0, span.Name())
			}
		})
	}
}

func TestLokiQueryProvider_MapsEntries(t *testing.T) {
	t.Parallel()

	server, _ := respondWith(t, http.StatusOK, `{"status":"success","data":{"resultType":"streams","result":[
		{"stream":{},"values":[["1764400000000000002","{\"level\":\"warn\",\"message\":\"second\",\"step\":\"2\"}"]]},
		{"stream":{},"values":[["1764400000000000003","not json"],["1764400000000000001","{\"message\":\"first\"}"]]}
	]}}`)

	provider, err := NewLokiQueryProvider(server.URL, "", "")
	require.NoError(t, err)

	entries, err := provider.QueryBuildLogs(t.Context(), "template", "build", time.Unix(1, 0), time.Unix(2, 0), 10, 1, nil, logs.DirectionBackward)
	require.NoError(t, err)

	assert.Equal(t, []logs.LogEntry{
		{Timestamp: time.Unix(0, 1764400000000000003), Raw: "not json", Level: logs.LevelInfo},
		{Timestamp: time.Unix(0, 1764400000000000001), Raw: `{"message":"first"}`, Level: logs.LevelInfo, Message: "first", Fields: map[string]string{}},
	}, entries)
}
