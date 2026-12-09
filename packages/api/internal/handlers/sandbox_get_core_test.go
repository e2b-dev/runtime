package handlers

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func (f killFixture) runWith(t *testing.T, metadata map[string]string, network *dbtypes.SandboxNetworkConfig) (string, time.Time) {
	t.Helper()

	return f.runIn(t, sandbox.StateRunning, metadata, network)
}

func (f killFixture) runIn(t *testing.T, state sandbox.State, metadata map[string]string, network *dbtypes.SandboxNetworkConfig) (string, time.Time) {
	t.Helper()

	sandboxID := "i" + id.Generate()
	endTime := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	require.NoError(t, f.store.Add(t.Context(), sandbox.Sandbox{
		SandboxID:         sandboxID,
		TemplateID:        f.base,
		ExecutionID:       uuid.NewString(),
		TeamID:            f.teamID,
		BaseTemplateID:    f.base,
		MaxInstanceLength: time.Hour,
		StartTime:         endTime.Add(-time.Hour),
		EndTime:           endTime,
		VCpu:              2,
		RamMB:             512,
		NodeID:            "test-node",
		State:             state,
		EnvdVersion:       "0.5.0",
		Metadata:          metadata,
		Network:           network,
	}, nil))

	return sandboxID, endTime
}

func (f killFixture) pausedWithMetadata(t *testing.T) string {
	t.Helper()

	sandboxID := f.pausedWithExpiry(t, time.Hour)
	require.NoError(t, f.db.SqlcClient.TestsRawSQL(t.Context(), `UPDATE public.snapshots SET metadata = '{"owner":"core"}' WHERE sandbox_id = $1`, sandboxID))

	return sandboxID
}

func TestGetSandboxCore(t *testing.T) {
	t.Parallel()

	t.Run("a running sandbox is running", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, endTime := f.runWith(t, map[string]string{"owner": "core"}, nil)

		detail, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.Nil(t, apiErr)
		assert.Equal(t, sandboxID, detail.SandboxID)
		assert.Equal(t, f.base, detail.TemplateID)
		assert.Equal(t, api.Running, detail.State)
		assert.True(t, endTime.Equal(detail.EndAt), detail.EndAt)
		require.NotNil(t, detail.Metadata)
		assert.Equal(t, api.SandboxMetadata{"owner": "core"}, *detail.Metadata)
	})

	t.Run("a paused sandbox is paused", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithMetadata(t)

		detail, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.Nil(t, apiErr)
		assert.Equal(t, sandboxID, detail.SandboxID)
		assert.Equal(t, api.Paused, detail.State)
		assert.False(t, detail.EndAt.IsZero())
		require.NotNil(t, detail.Metadata)
		assert.Equal(t, api.SandboxMetadata{"owner": "core"}, *detail.Metadata)
	})

	t.Run("a pausing sandbox is paused", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runIn(t, sandbox.StatePausing, nil, nil)

		detail, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.Nil(t, apiErr)
		assert.Equal(t, api.Paused, detail.State)
	})

	t.Run("a killing sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runIn(t, sandbox.StateKilling, nil, nil)

		_, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), apiErr.ClientMsg)
		require.ErrorIs(t, apiErr.Err, sandbox.ErrSandboxKilled)

		recorder := getSandboxREST(t, f, sandboxID)
		require.Equal(t, http.StatusNotFound, recorder.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), errorMessage(t, recorder))
	})

	t.Run("an unknown sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := "i" + id.Generate()

		_, apiErr := f.api.getSandbox(t.Context(), f.team, sandboxID)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusNotFound, apiErr.Code)
		assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), apiErr.ClientMsg)
	})

	t.Run("another team's sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		running, _ := f.runWith(t, nil, nil)
		paused := f.pausedWithExpiry(t, time.Hour)
		other, err := f.api.authService.GetTeamByID(t.Context(), testutils.CreateTestTeam(t, f.db))
		require.NoError(t, err)

		for _, sandboxID := range []string{running, paused} {
			_, apiErr := f.api.getSandbox(t.Context(), other, sandboxID)
			require.NotNil(t, apiErr, sandboxID)
			assert.Equal(t, http.StatusNotFound, apiErr.Code)
			assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), apiErr.ClientMsg)
		}
	})

	t.Run("an invalid sandbox ID is a bad request", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)

		_, apiErr := f.api.getSandbox(t.Context(), f.team, "a-b-c")
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusBadRequest, apiErr.Code)
		assert.Equal(t, "Invalid sandbox ID", apiErr.ClientMsg)
	})
}

func getSandboxREST(t *testing.T, f killFixture, sandboxID string) *httptest.ResponseRecorder {
	t.Helper()

	r := gin.New()
	r.Use(func(c *gin.Context) { auth.SetTeamInfoForTest(t, c, f.team) })
	r.GET("/sandboxes/:sandboxID", func(c *gin.Context) { f.api.GetSandboxesSandboxID(c, c.Param("sandboxID")) })
	recorder := httptest.NewRecorder()
	r.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/sandboxes/"+sandboxID, nil))

	return recorder
}

func TestGetSandboxesSandboxID_Errors(t *testing.T) {
	t.Parallel()

	f := newKillFixture(t)
	sandboxID := "i" + id.Generate()

	recorder := getSandboxREST(t, f, sandboxID)
	require.Equal(t, http.StatusNotFound, recorder.Code)
	assert.Equal(t, utils.SandboxNotFoundMsg(sandboxID), errorMessage(t, recorder))

	recorder = getSandboxREST(t, f, "a-b-c")
	require.Equal(t, http.StatusBadRequest, recorder.Code)
	assert.Equal(t, "Invalid sandbox ID", errorMessage(t, recorder))
}

func TestSandboxesGet(t *testing.T) {
	t.Parallel()

	t.Run("a running sandbox is read", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, endTime := f.runWith(t, map[string]string{"owner": "seam"}, nil)

		sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
		require.NoError(t, err)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, f.base, sbx.TemplateID)
		assert.Equal(t, "0.5.0", sbx.EnvdVersion)
		assert.Equal(t, sandboxes.StateRunning, sbx.State)
		assert.True(t, endTime.Equal(sbx.EndTime), sbx.EndTime)
		assert.Equal(t, map[string]string{"owner": "seam"}, sbx.Metadata)
		assert.Empty(t, sbx.TrafficAccessToken)
		assert.Empty(t, sbx.EnvdAccessToken)
	})

	t.Run("a private sandbox has the traffic access token create gives it", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runWith(t, nil, &dbtypes.SandboxNetworkConfig{Ingress: &dbtypes.SandboxNetworkIngressConfig{AllowPublicAccess: new(false)}})
		want, err := f.api.accessTokenGenerator.GenerateTrafficAccessToken(sandboxID)
		require.NoError(t, err)

		sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
		require.NoError(t, err)
		assert.Equal(t, want, sbx.TrafficAccessToken)
		assert.NotEmpty(t, sbx.TrafficAccessToken)
	})

	t.Run("a public sandbox has no traffic access token", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID, _ := f.runWith(t, nil, &dbtypes.SandboxNetworkConfig{Ingress: &dbtypes.SandboxNetworkIngressConfig{AllowPublicAccess: new(true)}})

		sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
		require.NoError(t, err)
		assert.Empty(t, sbx.TrafficAccessToken)
	})

	t.Run("a paused sandbox is read", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithMetadata(t)

		sbx, err := NewSandboxesService(f.api).Get(t.Context(), f.teamID, sandboxID)
		require.NoError(t, err)
		assert.Equal(t, sandboxID, sbx.SandboxID)
		assert.Equal(t, sandboxes.StatePaused, sbx.State)
		assert.True(t, sbx.EndTime.IsZero(), sbx.EndTime)
		assert.Equal(t, map[string]string{"owner": "core"}, sbx.Metadata)
	})

	t.Run("another team's sandbox is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)
		sandboxID := f.pausedWithExpiry(t, time.Hour)

		_, err := NewSandboxesService(f.api).Get(t.Context(), testutils.CreateTestTeam(t, f.db), sandboxID)
		requireAPIError(t, err, http.StatusNotFound, utils.SandboxNotFoundMsg(sandboxID))
	})

	t.Run("an unknown team is not found", func(t *testing.T) {
		t.Parallel()

		f := newKillFixture(t)

		_, err := NewSandboxesService(f.api).Get(t.Context(), uuid.New(), "i"+id.Generate())
		requireAPIError(t, err, http.StatusNotFound, "Team not found")
	})
}

func TestSandboxDetailResult(t *testing.T) {
	t.Parallel()

	endAt := time.Date(2026, 12, 3, 10, 0, 0, 0, time.UTC)
	tests := []struct {
		name string
		in   *api.SandboxDetail
		want sandboxes.Sandbox
	}{
		{
			name: "absent optional fields are empty and a paused sandbox has no end time",
			in:   &api.SandboxDetail{SandboxID: "isandbox", TemplateID: "base", EnvdVersion: "0.5.0", State: api.Paused, EndAt: endAt},
			want: sandboxes.Sandbox{SandboxID: "isandbox", TemplateID: "base", EnvdVersion: "0.5.0", State: sandboxes.StatePaused},
		},
		{
			name: "present optional fields are copied except the envd access token",
			in:   &api.SandboxDetail{SandboxID: "isandbox", State: api.Running, EndAt: endAt, EnvdAccessToken: new("envd"), Domain: new("example.test"), Metadata: new(api.SandboxMetadata{"owner": "test"})},
			want: sandboxes.Sandbox{SandboxID: "isandbox", State: sandboxes.StateRunning, EndTime: endAt, Domain: "example.test", Metadata: map[string]string{"owner": "test"}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, sandboxDetailResult(tt.in))
		})
	}
}
