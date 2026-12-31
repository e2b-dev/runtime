package handlers

import (
	"maps"
	"time"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

func mapCreateParams(req sandboxes.CreateSandboxRequest) createSandboxParams {
	secure := true
	params := createSandboxParams{
		NewSandbox: api.NewSandbox{
			TemplateID:          req.TemplateID,
			Secure:              &secure,
			AllowInternetAccess: req.AllowInternetAccess,
			CpuCount:            req.CPUCount,
			MemoryMB:            req.MemoryMB,
			AutoPause:           req.AutoPause,
			AutoPauseMemory:     req.AutoPauseMemory,
			Network:             mapNetworkConfig(req.Network, req.AllowPublicTraffic),
		},
		defaultTimeout: sandbox.SandboxTimeoutDefaultV2,
		pausedTTL:      req.PausedRetention,
		workload: sandboxtypes.Workload{
			Type:     req.WorkloadType,
			ID:       req.WorkloadID,
			Revision: req.WorkloadRevision,
		},
	}
	if req.Timeout > 0 {
		params.Timeout = new(int32(req.Timeout / time.Second))
	}
	if len(req.Metadata) > 0 {
		params.Metadata = new(api.SandboxMetadata(req.Metadata))
	}
	if len(req.EnvVars) > 0 {
		params.EnvVars = new(api.EnvVars(req.EnvVars))
	}
	if req.AutoResume != nil {
		params.AutoResume = &api.SandboxAutoResumeConfig{Enabled: *req.AutoResume}
	}
	if len(req.IAMTokens) > 0 {
		tokens := make(api.SandboxIamTokens, len(req.IAMTokens))
		for name, token := range req.IAMTokens {
			tokens[name] = api.SandboxIamToken{Audience: token.Audience, TokenType: token.TokenType}
		}
		params.Iam = &api.SandboxIam{Tokens: &tokens}
	}
	if len(req.VolumeMounts) > 0 {
		mounts := make([]api.SandboxVolumeMount, 0, len(req.VolumeMounts))
		for _, mount := range req.VolumeMounts {
			m := api.SandboxVolumeMount{Name: mount.Name, Path: mount.Path}
			if len(mount.Deny) > 0 {
				m.Deny = &mount.Deny
			}
			mounts = append(mounts, m)
		}
		params.VolumeMounts = &mounts
	}

	return params
}

// An absent network object differs from an empty one, so it is nil only when
// neither n nor allowPublicTraffic is set.
func mapNetworkConfig(n *sandboxes.Network, allowPublicTraffic *bool) *api.SandboxNetworkConfig {
	if n == nil {
		if allowPublicTraffic == nil {
			return nil
		}

		return &api.SandboxNetworkConfig{AllowPublicTraffic: allowPublicTraffic}
	}

	out := &api.SandboxNetworkConfig{
		AllowPublicTraffic:   allowPublicTraffic,
		MaskRequestHost:      n.MaskRequestHost,
		DnsServers:           n.DNSServers,
		ExposeLocalhostPorts: n.ExposeLocalhostPorts,
	}
	if len(n.AllowOut) > 0 {
		out.AllowOut = new(n.AllowOut)
	}
	if len(n.DenyOut) > 0 {
		out.DenyOut = new(n.DenyOut)
	}
	if len(n.HTTPSPorts) > 0 {
		out.HttpsPorts = new(n.HTTPSPorts)
	}
	if len(n.Rules) > 0 {
		rules := make(map[string][]api.SandboxNetworkRule, len(n.Rules))
		for domain, domainRules := range n.Rules {
			converted := make([]api.SandboxNetworkRule, 0, len(domainRules))
			for _, rule := range domainRules {
				var transform *api.SandboxNetworkTransform
				if rule.TransformHeaders != nil {
					transform = &api.SandboxNetworkTransform{Headers: new(maps.Clone(rule.TransformHeaders))}
				}
				converted = append(converted, api.SandboxNetworkRule{Transform: transform})
			}
			rules[domain] = converted
		}
		out.Rules = &rules
	}
	if proxy := n.EgressProxy; proxy != nil {
		out.EgressProxy = &api.SandboxEgressProxyConfig{
			Address:  proxy.Address,
			Username: proxy.Username,
			Password: proxy.Password,
		}
		if tls := proxy.TLS; tls != nil {
			out.EgressProxy.Tls = &api.SandboxEgressProxyTLSConfig{
				Enabled:    tls.Enabled,
				ServerName: tls.ServerName,
				CaCert:     tls.CACert,
			}
		}
	}

	return out
}
