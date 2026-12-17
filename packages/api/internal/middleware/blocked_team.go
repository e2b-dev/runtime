package middleware

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
)

// blockedTeamAllowlist enumerates routes a blocked team MAY still reach on
// the api service. Admin and user-bearer-only routes are omitted: they
// have no team on the gin context so the middleware short-circuits.
var blockedTeamAllowlist = auth.BlockedTeamAllowlist{
	http.MethodGet: {
		"/api-keys":                                     {},
		"/default-templates":                            {},
		"/events/sandboxes":                             {},
		"/events/sandboxes/:sandboxID":                  {},
		"/events/webhooks":                              {},
		"/events/webhooks/:webhookID":                   {},
		"/events/webhooks/:webhookID/deliveries":        {},
		"/events/webhooks/:webhookID/stats":             {},
		"/sandboxes":                                    {},
		"/sandboxes/metrics":                            {},
		"/sandboxes/:sandboxID":                         {},
		"/sandboxes/:sandboxID/logs":                    {},
		"/sandboxes/:sandboxID/metrics":                 {},
		"/secrets":                                      {},
		"/secrets/:secretID":                            {},
		"/snapshots":                                    {},
		"/teams/:teamID/metrics":                        {},
		"/teams/:teamID/metrics/max":                    {},
		"/unstable/sandboxes/:sandboxID/record":         {},
		"/unstable/teams/:teamID/limits":                {},
		"/unstable/teams/:teamID/status":                {},
		"/templates":                                    {},
		"/templates/:templateID":                        {},
		"/templates/:templateID/builds":                 {},
		"/templates/:templateID/tags":                   {},
		"/templates/:templateID/tags/count":             {},
		"/templates/:templateID/tags/exists":            {},
		"/templates/:templateID/tags/groups":            {},
		"/templates/:templateID/tags/:tag/assignments":  {},
		"/templates/aliases/:alias":                     {},
		"/trust-bindings":                               {},
		"/unstable/templates/search":                    {},
		"/unstable/builds":                              {},
		"/unstable/builds/statuses":                     {},
		"/unstable/builds/:buildID":                     {},
		"/templates/:templateID/builds/:buildID/logs":   {},
		"/templates/:templateID/builds/:buildID/status": {},
		"/v2/sandboxes":                                 {},
		"/v2/templates":                                 {},
		"/v2/templates/:templateID":                     {},
		"/v2/sandboxes/:sandboxID/logs":                 {},
		"/volumes":                                      {},
		"/volumes/:volumeID":                            {},
	},
	http.MethodDelete: {
		"/sandboxes/:sandboxID":  {},
		"/templates/:templateID": {},
		"/templates/tags":        {},
		"/volumes/:volumeID":     {},
		"/api-keys/:apiKeyID":    {},
		// A blocked project can still revoke a workload it no longer trusts.
		"/trust-bindings/:bindingID": {},
	},
}

// EnforceBlockedTeam returns the gin middleware for the api service,
// configured with the api-specific blocked-team allowlist.
func EnforceBlockedTeam() gin.HandlerFunc {
	return auth.EnforceBlockedTeam(blockedTeamAllowlist)
}

// CheckTeamAccessForRoute applies CheckTeamBanned, the api blocked-team
// allowlist and the read-only member check to a late-resolved team.
func CheckTeamAccessForRoute(c *gin.Context, team *types.Team) error {
	if err := auth.CheckTeamAccess(c, team, blockedTeamAllowlist); err != nil {
		return err
	}

	return auth.CheckReadOnlyMemberForRoute(c, team, readOnlyDeniedReads)
}
