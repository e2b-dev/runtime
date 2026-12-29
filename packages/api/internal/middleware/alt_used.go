package middleware

import (
	"github.com/gin-gonic/gin"

	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/altused"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// AltUsedMiddleware names the project hosts of the request's team in
// X-E2B-Alt-Used, or none unless both domains are set. A team on its own cluster
// gets none: its data plane project host does not reach its sandboxes. It must
// run after auth, which populates team info on the gin context.
func AltUsedMiddleware(projectControlPlaneHostDomain, projectDataPlaneHostDomain string) gin.HandlerFunc {
	if projectControlPlaneHostDomain == "" || projectDataPlaneHostDomain == "" {
		return func(*gin.Context) {}
	}

	return func(c *gin.Context) {
		if team, ok := auth.GetTeamInfo(c); ok && team != nil && team.Team != nil && clusters.WithClusterFallback(team.ClusterID) == consts.LocalClusterID {
			project := id.ConvertTeamIDToProjectID(team.ID)
			utils.Must0(altused.Set(c.Writer.Header(), altused.Hosts{
				ControlPlane: []string{project.Host(projectControlPlaneHostDomain)},
				DataPlane:    []string{project.Host(projectDataPlaneHostDomain)},
			}))
		}

		c.Next()
	}
}
