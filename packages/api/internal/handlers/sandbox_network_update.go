package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/ginutils"
	sandbox_network "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-network"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func (a *APIStore) PutSandboxesSandboxIDNetwork(c *gin.Context, sandboxID string) {
	ctx := c.Request.Context()

	var err error
	sandboxID, err = utils.ShortID(sandboxID)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, "Invalid sandbox ID")

		return
	}

	teamID := auth.MustGetTeamID(c)

	body, err := ginutils.ParseBody[api.SandboxNetworkUpdateConfig](ctx, c)
	if err != nil {
		a.sendAPIStoreError(c, http.StatusBadRequest, fmt.Sprintf("Error when parsing request: %s", err))
		telemetry.ReportCriticalError(ctx, "error when parsing request", err)

		return
	}

	if apiErr := a.updateSandboxNetwork(ctx, teamID, sandboxID, body, c.Request.Header); apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	c.Status(http.StatusNoContent)
}

// updateSandboxNetwork replaces the egress configuration of the team's running
// sandbox, answering as PUT /sandboxes/{sandboxID}/network does. header is the
// request's, for analytics; nil when there is none.
func (a *APIStore) updateSandboxNetwork(ctx context.Context, teamID uuid.UUID, sandboxID string, body api.SandboxNetworkUpdateConfig, header http.Header) *api.APIError {
	var allowedEntries []string
	if body.AllowOut != nil {
		allowedEntries = *body.AllowOut
	}

	var deniedEntries []string
	if body.DenyOut != nil {
		deniedEntries = *body.DenyOut
	}

	if apiErr := validateEgressRules(allowedEntries, deniedEntries); apiErr != nil {
		return apiErr
	}

	if apiErr := validateDNSServers(body.DnsServers); apiErr != nil {
		return apiErr
	}

	var egressProxy *sandbox_network.EgressProxyConfig
	if ep := body.EgressProxy; ep != nil {
		if !a.featureFlags.BoolFlag(ctx, featureflags.BYOPProxyEnabledFlag) {
			telemetry.ReportEvent(ctx, "egressProxy update rejected by BYOPProxyEnabledFlag")

			return &api.APIError{Code: http.StatusForbidden, ClientMsg: "Egress proxy (egressProxy) is not enabled for this team."}
		}

		canonical, apiErr := parseAPIEgressProxyConfig(ep)
		if apiErr != nil {
			telemetry.ReportError(ctx, "invalid egress proxy config", apiErr.Err)

			return apiErr
		}

		egressProxy = canonical
	}

	if body.Rules != nil {
		sbxInfo, err := a.orchestrator.GetSandbox(ctx, teamID, sandboxID)
		if err != nil {
			if errors.Is(err, sandbox.ErrNotFound) {
				return &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(sandboxID), Err: err}
			}
			telemetry.ReportError(ctx, "error getting sandbox for network update", err)

			return &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Failed to get sandbox", Err: err}
		}

		if apiErr := validateNetworkRules(ctx, a.featureFlags, teamID, sbxInfo.EnvdVersion, a.networkRuleLimits(ctx, teamID), body.Rules); apiErr != nil {
			return apiErr
		}
	}

	rules := apiRulesToDBRules(body.Rules)

	if apiErr := a.orchestrator.UpdateSandboxNetworkConfig(ctx, teamID, sandboxID, allowedEntries, deniedEntries, rules, body.AllowInternetAccess, body.DnsServers, egressProxy); apiErr != nil {
		telemetry.ReportErrorByCode(ctx, apiErr.Code, "error updating sandbox network config", apiErr.Err)

		return apiErr
	}

	if len(rules) > 0 {
		domains := make([]string, 0, len(rules))
		for domain := range rules {
			domains = append(domains, domain)
		}

		a.posthog.CreateAnalyticsSandboxEvent(ctx, teamID.String(), sandboxID, "sandbox with network transform rules updated",
			a.posthog.GetPackageToPosthogProperties(&header).
				Set("sandbox_id", sandboxID).
				Set("domains", domains),
		)
	}

	// Reported off the canonical config rather than the request body, so the
	// event describes the proxy the sandbox actually runs with.
	if egressProxy != nil {
		a.posthog.CreateAnalyticsSandboxEvent(ctx, teamID.String(), sandboxID, "sandbox with egress proxy updated",
			a.posthog.GetPackageToPosthogProperties(&header).
				Set("sandbox_id", sandboxID).
				Set("egress_proxy_auth", egressProxy.Username != ""),
		)
	}

	return nil
}

// mapNetworkUpdate is the REST body of update, leaving out what update leaves
// out.
func mapNetworkUpdate(update sandboxes.NetworkUpdate) api.SandboxNetworkUpdateConfig {
	body := api.SandboxNetworkUpdateConfig{
		AllowOut:            update.AllowOut,
		DenyOut:             update.DenyOut,
		DnsServers:          update.DNSServers,
		AllowInternetAccess: update.AllowInternetAccess,
	}
	if proxy := update.EgressProxy; proxy != nil {
		body.EgressProxy = &api.SandboxEgressProxyConfig{
			Address:  proxy.Address,
			Username: proxy.Username,
			Password: proxy.Password,
		}
		if tls := proxy.TLS; tls != nil {
			body.EgressProxy.Tls = &api.SandboxEgressProxyTLSConfig{
				Enabled:    tls.Enabled,
				ServerName: tls.ServerName,
				CaCert:     tls.CACert,
			}
		}
	}
	if update.Rules != nil {
		rules := make(map[string][]api.SandboxNetworkRule, len(*update.Rules))
		for domain, domainRules := range *update.Rules {
			converted := make([]api.SandboxNetworkRule, 0, len(domainRules))
			for _, rule := range domainRules {
				var transform *api.SandboxNetworkTransform
				if t := rule.Transform; t != nil {
					transform = &api.SandboxNetworkTransform{Headers: t.Headers}
				}
				converted = append(converted, api.SandboxNetworkRule{Transform: transform})
			}
			rules[domain] = converted
		}
		body.Rules = &rules
	}

	return body
}
