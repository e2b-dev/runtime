package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/logs"
)

type logsQuery struct {
	teamID, sandboxID string
	start, end        *int64
	limit             *int32
	direction         *api.LogsDirection
	level             *logs.LogLevel
	search            *string
}

// logsResources answers every sandbox logs read with entries or apiErr and
// records the reads.
type logsResources struct {
	clusters.ClusterResource

	entries []api.SandboxLogEntry
	apiErr  *api.APIError

	mu    sync.Mutex
	reads []logsQuery
}

func (r *logsResources) GetSandboxLogs(_ context.Context, teamID string, sandboxID string, start *int64, end *int64, limit *int32, direction *api.LogsDirection, level *logs.LogLevel, search *string) (api.SandboxLogs, *api.APIError) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reads = append(r.reads, logsQuery{teamID, sandboxID, start, end, limit, direction, level, search})
	if r.apiErr != nil {
		return api.SandboxLogs{}, r.apiErr
	}

	return api.SandboxLogs{Logs: []api.SandboxLog{}, LogEntries: r.entries}, nil
}

func (r *logsResources) lastTwoReads(t *testing.T) (logsQuery, logsQuery) {
	t.Helper()

	r.mu.Lock()
	defer r.mu.Unlock()
	require.Len(t, r.reads, 2)
	first, second := r.reads[0], r.reads[1]
	r.reads = nil

	return first, second
}

func newLogsFixture(t *testing.T, resources *logsResources) killFixture {
	t.Helper()

	f := newKillFixture(t)
	f.api.clusters = clusters.NewTestPool(clusters.NewTestClusterWithResources(consts.LocalClusterID, resources))

	return f
}

func restSandboxLogs(t *testing.T, f killFixture, sandboxID string, params api.GetV2SandboxesSandboxIDLogsParams) *httptest.ResponseRecorder {
	t.Helper()

	team, err := f.api.authService.GetTeamByIDIncludingBanned(t.Context(), f.teamID)
	require.NoError(t, err)
	r := gin.New()
	r.GET("/v2/sandboxes/:sandboxID/logs", func(c *gin.Context) {
		auth.SetTeamInfoForTest(t, c, team)
		f.api.GetV2SandboxesSandboxIDLogs(c, c.Param("sandboxID"), params)
	})
	recorder := httptest.NewRecorder()
	r.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/sandboxes/"+sandboxID+"/logs", nil))

	return recorder
}

func TestSandboxesLogs(t *testing.T) {
	t.Parallel()

	first := time.Date(2026, 12, 21, 10, 0, 0, 123456789, time.UTC)
	entries := []api.SandboxLogEntry{
		{Timestamp: first.Add(time.Second), Level: api.LogLevelError, Message: "newest", Fields: map[string]string{"logger": "envd"}},
		{Timestamp: first, Level: api.LogLevelInfo, Message: "unparsed"},
	}

	t.Run("answers the page REST answers from the same read", func(t *testing.T) {
		t.Parallel()

		for name, tc := range map[string]struct {
			params api.GetV2SandboxesSandboxIDLogsParams
			req    sandboxes.LogsRequest
		}{
			"no query": {},
			"every parameter": {
				params: api.GetV2SandboxesSandboxIDLogsParams{
					Cursor:    new(first.UnixMilli()),
					Limit:     new(int32(10)),
					Direction: new(api.LogsDirectionForward),
					Level:     new(api.LogLevelWarn),
					Search:    new("needle"),
				},
				req: sandboxes.LogsRequest{
					Cursor:    new(first.UnixMilli()),
					Limit:     new(int32(10)),
					Direction: sandboxes.LogsDirectionForward,
					Level:     sandboxes.LogLevelWarn,
					Search:    new("needle"),
				},
			},
			"zero values": {
				params: api.GetV2SandboxesSandboxIDLogsParams{Cursor: new(int64(0)), Limit: new(int32(0)), Direction: new(api.LogsDirectionBackward), Search: new("")},
				req:    sandboxes.LogsRequest{Cursor: new(int64(0)), Limit: new(int32(0)), Direction: sandboxes.LogsDirectionBackward, Search: new("")},
			},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()

				resources := &logsResources{entries: entries}
				f := newLogsFixture(t, resources)
				sandboxID := "isandbox"

				recorder := restSandboxLogs(t, f, sandboxID+"-6532622b", tc.params)
				require.Equal(t, http.StatusOK, recorder.Code)
				got, err := NewSandboxesService(f.api).Logs(t.Context(), f.teamID, sandboxID+"-6532622b", tc.req)
				require.NoError(t, err)

				var rest api.SandboxLogsV2Response
				require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &rest))
				require.Len(t, got, len(rest.Logs))
				for i, entry := range rest.Logs {
					assert.True(t, entry.Timestamp.Equal(got[i].Timestamp))
					assert.Equal(t, string(entry.Level), string(got[i].Level))
					assert.Equal(t, entry.Message, got[i].Message)
					assert.Equal(t, entry.Fields, got[i].Fields)
				}
				assert.Nil(t, got[1].Fields, "fields REST answers as null stay nil")

				restRead, serviceRead := resources.lastTwoReads(t)
				assert.Equal(t, sandboxID, serviceRead.sandboxID)
				assert.Equal(t, f.teamID.String(), serviceRead.teamID)
				// The window is clamped to the retention before now, which moves
				// between the reads.
				assert.InDelta(t, *restRead.start, *serviceRead.start, float64(time.Minute.Milliseconds()))
				assert.InDelta(t, *restRead.end, *serviceRead.end, float64(time.Minute.Milliseconds()))
				restRead.start, restRead.end, serviceRead.start, serviceRead.end = nil, nil, nil, nil
				assert.Equal(t, restRead, serviceRead)
			})
		}
	})

	t.Run("refuses an invalid sandbox ID as REST does", func(t *testing.T) {
		t.Parallel()

		resources := &logsResources{entries: entries}
		f := newLogsFixture(t, resources)

		recorder := restSandboxLogs(t, f, "isandbox-a-b", api.GetV2SandboxesSandboxIDLogsParams{})
		require.Equal(t, http.StatusBadRequest, recorder.Code)
		_, err := NewSandboxesService(f.api).Logs(t.Context(), f.teamID, "isandbox-a-b", sandboxes.LogsRequest{})
		requireAPIError(t, err, recorder.Code, errorMessage(t, recorder))
		assert.Empty(t, resources.reads)
	})

	t.Run("answers a failed read as REST does", func(t *testing.T) {
		t.Parallel()

		resources := &logsResources{apiErr: &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Failed to fetch sandbox logs"}}
		f := newLogsFixture(t, resources)

		recorder := restSandboxLogs(t, f, "isandbox", api.GetV2SandboxesSandboxIDLogsParams{})
		require.Equal(t, http.StatusInternalServerError, recorder.Code)
		_, err := NewSandboxesService(f.api).Logs(t.Context(), f.teamID, "isandbox", sandboxes.LogsRequest{})
		requireAPIError(t, err, recorder.Code, errorMessage(t, recorder))
	})

	for name, update := range map[string]string{
		"banned":  "UPDATE public.teams SET is_banned = true WHERE id = $1",
		"blocked": "UPDATE public.teams SET is_blocked = true, blocked_reason = 'unpaid' WHERE id = $1",
	} {
		t.Run("serves a "+name+" team as REST does", func(t *testing.T) {
			t.Parallel()

			resources := &logsResources{entries: entries}
			f := newLogsFixture(t, resources)
			require.NoError(t, f.db.AuthDB.TestsRawSQL(t.Context(), update, f.teamID))

			assert.Equal(t, http.StatusNoContent, restTeamRequest(t, f, http.MethodGet, "/v2/sandboxes/:sandboxID/logs", "/v2/sandboxes/isandbox/logs").Code)
			got, err := NewSandboxesService(f.api).Logs(t.Context(), f.teamID, "isandbox", sandboxes.LogsRequest{})
			require.NoError(t, err)
			assert.Len(t, got, 2)
		})
	}
}
