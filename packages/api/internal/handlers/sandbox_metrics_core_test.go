package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	clickhouse "github.com/e2b-dev/infra/packages/clickhouse/pkg"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
)

type metricsQuery struct {
	sandboxIDs []string
	teamID     string
	start, end time.Time
	step       time.Duration
}

// fakeSandboxMetrics answers each metrics query with rows for the sandboxes it
// names, and records the query.
type fakeSandboxMetrics struct {
	mu      sync.Mutex
	queries []metricsQuery
	err     error
	empty   bool
}

var metricsRangeStart = time.Date(2026, 12, 3, 11, 0, 0, 0, time.UTC)

func metricsRow(sandboxID, teamID string, at time.Time) clickhouse.Metrics {
	return clickhouse.Metrics{
		SandboxID: sandboxID, TeamID: teamID, Timestamp: at,
		CPUCount: 2, CPUUsedPercent: 12.5, MemTotal: 512 << 20, MemUsed: 256 << 20, MemCache: 64 << 20, DiskTotal: 10 << 30, DiskUsed: 1 << 30,
	}
}

func wantMetric(at time.Time) sandboxes.Metric {
	return sandboxes.Metric{
		Timestamp: at, TimestampUnix: at.Unix(),
		CPUCount: 2, CPUUsedPct: 12.5, MemTotal: 512 << 20, MemUsed: 256 << 20, MemCache: 64 << 20, DiskTotal: 10 << 30, DiskUsed: 1 << 30,
	}
}

func (f *fakeSandboxMetrics) record(q metricsQuery) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.queries = append(f.queries, q)

	return f.err
}

func (f *fakeSandboxMetrics) recorded() []metricsQuery {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]metricsQuery(nil), f.queries...)
}

func (f *fakeSandboxMetrics) QuerySandboxTimeRange(_ context.Context, _, _ string) (time.Time, time.Time, error) {
	return metricsRangeStart, metricsRangeStart.Add(10 * time.Second), nil
}

func (f *fakeSandboxMetrics) QuerySandboxMetrics(_ context.Context, sandboxID, teamID string, start, end time.Time, step time.Duration) ([]clickhouse.Metrics, error) {
	if err := f.record(metricsQuery{sandboxIDs: []string{sandboxID}, teamID: teamID, start: start, end: end, step: step}); err != nil {
		return nil, err
	}
	if f.empty {
		return nil, nil
	}

	return []clickhouse.Metrics{metricsRow(sandboxID, teamID, start.UTC()), metricsRow(sandboxID, teamID, start.UTC().Add(step))}, nil
}

func (f *fakeSandboxMetrics) QueryLatestMetrics(_ context.Context, sandboxIDs []string, teamID string) ([]clickhouse.Metrics, error) {
	if err := f.record(metricsQuery{sandboxIDs: append([]string(nil), sandboxIDs...), teamID: teamID}); err != nil {
		return nil, err
	}
	if f.empty || len(sandboxIDs) == 0 {
		return nil, nil
	}

	return []clickhouse.Metrics{metricsRow(sandboxIDs[0], teamID, metricsRangeStart)}, nil
}

// withMetrics serves the fixture team's metrics from a local cluster that
// reads them from the returned fake.
func (f killFixture) withMetrics(t *testing.T) *fakeSandboxMetrics {
	t.Helper()

	fake := &fakeSandboxMetrics{}
	f.api.clusters = clusters.NewTestPool(clusters.NewTestMetricsCluster(consts.LocalClusterID, fake))
	posthog, err := analyticscollector.NewPosthogClient(t.Context(), "")
	require.NoError(t, err)
	f.api.posthog = posthog

	return fake
}

func restMetricsRequest(t *testing.T, f killFixture, target string) *httptest.ResponseRecorder {
	t.Helper()

	r := gin.New()
	r.Use(func(c *gin.Context) { auth.SetTeamInfoForTest(t, c, f.team) })
	r.GET("/sandboxes/metrics", func(c *gin.Context) {
		var params api.GetSandboxesMetricsParams
		if ids := c.Query("sandbox_ids"); ids != "" {
			params.SandboxIds = strings.Split(ids, ",")
		}
		f.api.GetSandboxesMetrics(c, params)
	})
	r.GET("/sandboxes/:sandboxID/metrics", func(c *gin.Context) {
		var params api.GetSandboxesSandboxIDMetricsParams
		for name, param := range map[string]**int64{"start": &params.Start, "end": &params.End} {
			if raw, ok := c.GetQuery(name); ok {
				value, err := strconv.ParseInt(raw, 10, 64)
				require.NoError(t, err)
				*param = &value
			}
		}
		f.api.GetSandboxesSandboxIDMetrics(c, c.Param("sandboxID"), params)
	})
	recorder := httptest.NewRecorder()
	r.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, target, nil))

	return recorder
}

func TestSandboxesListMetrics(t *testing.T) {
	t.Parallel()

	t.Run("the latest metrics answer as REST answers them", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		fake := f.withMetrics(t)

		metrics, err := NewSandboxesService(f.api).ListMetrics(t.Context(), f.teamID, []string{"isandbox-6532622b", "iother"})
		require.NoError(t, err)
		assert.Equal(t, map[string]sandboxes.Metric{"isandbox": wantMetric(metricsRangeStart)}, metrics)

		recorder := restMetricsRequest(t, f, "/sandboxes/metrics?sandbox_ids=isandbox-6532622b,iother")
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var body api.SandboxesWithMetrics
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
		require.Len(t, body.Sandboxes, 1)
		assert.Equal(t, wantMetric(metricsRangeStart), mapMetric(body.Sandboxes["isandbox"]))

		want := metricsQuery{sandboxIDs: []string{"isandbox", "iother"}, teamID: f.teamID.String()}
		assert.Equal(t, []metricsQuery{want, want}, fake.recorded())
	})

	t.Run("the caller's IDs are not changed", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		f.withMetrics(t)
		ids := []string{"isandbox-6532622b"}

		_, err := NewSandboxesService(f.api).ListMetrics(t.Context(), f.teamID, ids)
		require.NoError(t, err)
		assert.Equal(t, []string{"isandbox-6532622b"}, ids)
	})

	t.Run("sandboxes without metrics answer an empty map", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		f.withMetrics(t).empty = true

		metrics, err := NewSandboxesService(f.api).ListMetrics(t.Context(), f.teamID, []string{"isandbox"})
		require.NoError(t, err)
		assert.NotNil(t, metrics)
		assert.Empty(t, metrics)
		assert.JSONEq(t, `{"sandboxes":{}}`, restMetricsRequest(t, f, "/sandboxes/metrics?sandbox_ids=isandbox").Body.String())
	})

	for name, tc := range map[string]struct {
		ids  []string
		code int
		msg  string
		fail error
	}{
		"more than 100 sandboxes is a bad request": {ids: manySandboxIDs(101), code: http.StatusBadRequest, msg: "Too many sandboxes requested, maximum is 100"},
		"an invalid sandbox ID is a bad request":   {ids: []string{"isandbox", "a-b-c"}, code: http.StatusBadRequest, msg: "Invalid sandbox ID"},
		"a query failure is a server error":        {ids: []string{"isandbox"}, code: http.StatusInternalServerError, msg: "Failed to fetch sandbox metrics", fail: errors.New("clickhouse down")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newKillFixture(t)
			f.withMetrics(t).err = tc.fail

			recorder := restMetricsRequest(t, f, "/sandboxes/metrics?sandbox_ids="+strings.Join(tc.ids, ","))
			require.Equal(t, tc.code, recorder.Code)
			_, err := NewSandboxesService(f.api).ListMetrics(t.Context(), f.teamID, tc.ids)
			requireAPIError(t, err, recorder.Code, errorMessage(t, recorder))
			requireAPIError(t, err, tc.code, tc.msg)
		})
	}

	t.Run("an unknown cluster is a server error", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		f.withMetrics(t)
		f.api.clusters = clusters.NewTestPool()

		_, err := NewSandboxesService(f.api).ListMetrics(t.Context(), f.teamID, []string{"isandbox"})
		requireAPIError(t, err, http.StatusInternalServerError, "cluster not found for sandbox metrics")
	})

	t.Run("an unknown team is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		f.withMetrics(t)

		_, err := NewSandboxesService(f.api).ListMetrics(t.Context(), uuid.New(), []string{"isandbox"})
		requireAPIError(t, err, http.StatusNotFound, "Team not found")
	})
}

func manySandboxIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = "isandbox" + strconv.Itoa(i)
	}

	return ids
}

func TestSandboxesGetMetrics(t *testing.T) {
	t.Parallel()

	t.Run("a range answers its metrics as REST answers them", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		fake := f.withMetrics(t)
		startSec, endSec := metricsRangeStart.Unix(), metricsRangeStart.Add(2*time.Hour).Unix()

		metrics, err := NewSandboxesService(f.api).GetMetrics(t.Context(), f.teamID, "isandbox-6532622b", &startSec, &endSec)
		require.NoError(t, err)
		want := []sandboxes.Metric{wantMetric(metricsRangeStart), wantMetric(metricsRangeStart.Add(30 * time.Second))}
		assert.Equal(t, want, metrics)

		recorder := restMetricsRequest(t, f, "/sandboxes/isandbox-6532622b/metrics?start="+strconv.FormatInt(startSec, 10)+"&end="+strconv.FormatInt(endSec, 10))
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var body []api.SandboxMetric
		require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &body))
		require.Len(t, body, len(want))
		for i := range body {
			assert.Equal(t, want[i], mapMetric(body[i]))
		}

		query := metricsQuery{sandboxIDs: []string{"isandbox"}, teamID: f.teamID.String(), start: time.Unix(startSec, 0), end: time.Unix(endSec, 0), step: 30 * time.Second}
		assert.Equal(t, []metricsQuery{query, query}, fake.recorded())
	})

	t.Run("an unset range is the sandbox's", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		fake := f.withMetrics(t)

		_, err := NewSandboxesService(f.api).GetMetrics(t.Context(), f.teamID, "isandbox", nil, nil)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, restMetricsRequest(t, f, "/sandboxes/isandbox/metrics").Code)

		query := metricsQuery{sandboxIDs: []string{"isandbox"}, teamID: f.teamID.String(), start: metricsRangeStart, end: metricsRangeStart.Add(10 * time.Second), step: 5 * time.Second}
		assert.Equal(t, []metricsQuery{query, query}, fake.recorded())
	})

	t.Run("a sandbox without metrics answers an empty list", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		f.withMetrics(t).empty = true

		metrics, err := NewSandboxesService(f.api).GetMetrics(t.Context(), f.teamID, "isandbox", nil, nil)
		require.NoError(t, err)
		assert.NotNil(t, metrics)
		assert.Empty(t, metrics)
		assert.JSONEq(t, `[]`, restMetricsRequest(t, f, "/sandboxes/isandbox/metrics").Body.String())
	})

	for name, tc := range map[string]struct {
		sandboxID  string
		start, end int64
		code       int
		msg        string
		fail       error
	}{
		"a start after the end is a bad request": {sandboxID: "isandbox", start: 200, end: 100, code: http.StatusBadRequest, msg: "Invalid time range for metrics"},
		"an invalid sandbox ID is a bad request": {sandboxID: "a-b-c", start: 100, end: 200, code: http.StatusBadRequest, msg: "Invalid sandbox ID"},
		"a query failure is a server error":      {sandboxID: "isandbox", start: 100, end: 200, code: http.StatusInternalServerError, msg: "Failed to fetch sandbox metrics", fail: errors.New("clickhouse down")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newKillFixture(t)
			f.withMetrics(t).err = tc.fail

			recorder := restMetricsRequest(t, f, "/sandboxes/"+tc.sandboxID+"/metrics?start="+strconv.FormatInt(tc.start, 10)+"&end="+strconv.FormatInt(tc.end, 10))
			require.Equal(t, tc.code, recorder.Code)
			_, err := NewSandboxesService(f.api).GetMetrics(t.Context(), f.teamID, tc.sandboxID, &tc.start, &tc.end)
			requireAPIError(t, err, recorder.Code, errorMessage(t, recorder))
			requireAPIError(t, err, tc.code, tc.msg)
		})
	}

	t.Run("an unknown cluster is a server error", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		f.withMetrics(t)
		f.api.clusters = clusters.NewTestPool()

		_, err := NewSandboxesService(f.api).GetMetrics(t.Context(), f.teamID, "isandbox", nil, nil)
		requireAPIError(t, err, http.StatusInternalServerError, "cluster not found for sandbox metrics")
	})
}
