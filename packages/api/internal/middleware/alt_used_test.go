package middleware

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/altused"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

// newAltUsedRouter serves GET / behind AltUsedMiddleware, authenticated as
// team unless it is nil.
func newAltUsedRouter(t *testing.T, team *types.Team, projectControlPlaneHostDomain, projectDataPlaneHostDomain string) *gin.Engine {
	t.Helper()

	r := gin.New()
	if team != nil {
		r.Use(func(c *gin.Context) { auth.SetTeamInfoForTest(t, c, team) })
	}
	r.Use(AltUsedMiddleware(projectControlPlaneHostDomain, projectDataPlaneHostDomain))
	r.GET("/", func(c *gin.Context) { c.Status(http.StatusOK) })

	return r
}

func Test_AltUsedMiddleware(t *testing.T) {
	t.Parallel()

	t.Run("should name the project hosts of the team", func(t *testing.T) {
		t.Parallel()

		// Arrange
		team := &types.Team{Team: &dbtypes.Team{ID: uuid.New()}}
		label := id.ProjectID(team.ID).Label()
		r := newAltUsedRouter(t, team, "api.test", "sandbox.test")
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		actualResponse := httptest.NewRecorder()

		// Act
		r.ServeHTTP(actualResponse, req)

		// Assert
		assert.Equal(t, http.StatusOK, actualResponse.Code)
		assert.JSONEq(t,
			fmt.Sprintf(`{"control_plane":["%[1]s.api.test"],"data_plane":["%[1]s.sandbox.test"]}`, label),
			actualResponse.Header().Get(altused.Header),
		)
	})

	ownClusterID := uuid.New()
	namesNoHost := []struct {
		name                          string
		team                          *types.Team
		projectControlPlaneHostDomain string
		projectDataPlaneHostDomain    string
	}{
		{
			name:                          "should name no host without a team",
			projectControlPlaneHostDomain: "api.test",
			projectDataPlaneHostDomain:    "sandbox.test",
		},
		{
			name:                          "should name no host for a team on its own cluster",
			team:                          &types.Team{Team: &dbtypes.Team{ID: uuid.New(), ClusterID: &ownClusterID}},
			projectControlPlaneHostDomain: "api.test",
			projectDataPlaneHostDomain:    "sandbox.test",
		},
		{
			name:                       "should name no host without a control plane domain",
			team:                       &types.Team{Team: &dbtypes.Team{ID: uuid.New()}},
			projectDataPlaneHostDomain: "sandbox.test",
		},
		{
			name:                          "should name no host without a data plane domain",
			team:                          &types.Team{Team: &dbtypes.Team{ID: uuid.New()}},
			projectControlPlaneHostDomain: "api.test",
		},
	}

	for _, tt := range namesNoHost {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// Arrange
			r := newAltUsedRouter(t, tt.team, tt.projectControlPlaneHostDomain, tt.projectDataPlaneHostDomain)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			actualResponse := httptest.NewRecorder()

			// Act
			r.ServeHTTP(actualResponse, req)

			// Assert
			assert.Equal(t, http.StatusOK, actualResponse.Code)
			assert.Empty(t, actualResponse.Header().Values(altused.Header))
		})
	}
}
