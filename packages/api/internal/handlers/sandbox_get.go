package handlers

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	snapshotcache "github.com/e2b-dev/infra/packages/api/internal/cache/snapshots"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/api/pkg/sandboxes"
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	sharedUtils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

func mapDBLifecycleToLifecycle(autoPause bool, autoResumeConfig *dbtypes.SandboxAutoResumeConfig) *sandboxes.Lifecycle {
	onTimeout := sandboxes.OnTimeoutKill
	if autoPause {
		onTimeout = sandboxes.OnTimeoutPause
	}

	return &sandboxes.Lifecycle{
		AutoResume: autoResumeConfig != nil && autoResumeConfig.Policy == dbtypes.SandboxAutoResumeAny,
		OnTimeout:  onTimeout,
	}
}

// mapDBConfigToPauseMode names what a paused sandbox's snapshot holds. Rows
// from before filesystem-only pauses existed omit the flag, which decodes to a
// full snapshot, the only kind there was.
func mapDBConfigToPauseMode(config *dbtypes.PausedSandboxConfig) sandboxes.PauseMode {
	if config != nil && config.FilesystemOnly {
		return sandboxes.PauseModeFilesystem
	}

	return sandboxes.PauseModeFull
}

// mapDBMountsToVolumeMounts always answers a list, as GET answers one.
func mapDBMountsToVolumeMounts(mounts []*dbtypes.SandboxVolumeMountConfig) *[]sandboxes.VolumeMount {
	results := make([]sandboxes.VolumeMount, 0, len(mounts))
	for _, item := range mounts {
		if item == nil {
			continue
		}
		results = append(results, sandboxes.VolumeMount{Name: item.Name, Path: item.Path})
	}

	return &results
}

func mapDBNetworkToNetworkDetail(network *dbtypes.SandboxNetworkConfig) *sandboxes.NetworkDetail {
	if network == nil {
		return nil
	}

	result := &sandboxes.NetworkDetail{}

	if ingress := network.Ingress; ingress != nil {
		result.AllowPublicTraffic = ingress.AllowPublicAccess
		result.MaskRequestHost = ingress.MaskRequestHost
		result.ExposeLocalhostPorts = ingress.ExposeLocalhostPorts
		if ingress.HTTPSPorts != nil {
			result.HTTPSPorts = &ingress.HTTPSPorts
		}
	}

	if egress := network.Egress; egress != nil {
		if egress.AllowedAddresses != nil {
			result.AllowOut = &egress.AllowedAddresses
		}

		if egress.DeniedAddresses != nil {
			result.DenyOut = &egress.DeniedAddresses
		}

		result.DNSServers = egress.DnsServers

		if egress.Rules != nil {
			rules := make(map[string][]sandboxes.NetworkRuleDetail, len(egress.Rules))
			for domain, dbRules := range egress.Rules {
				domainRules := make([]sandboxes.NetworkRuleDetail, 0, len(dbRules))
				for _, r := range dbRules {
					rule := sandboxes.NetworkRuleDetail{}
					if r.Transform != nil {
						var h *map[string]string
						if r.Transform.Headers != nil {
							clone := maps.Clone(r.Transform.Headers)
							maps.DeleteFunc(clone, func(_, value string) bool {
								return utils.ContainsRandomizedPlaceholder(value)
							})
							h = &clone
						}
						rule.Transform = &sandboxes.NetworkTransform{Headers: h}
					}
					domainRules = append(domainRules, rule)
				}
				rules[domain] = domainRules
			}
			result.Rules = &rules
		}

		// Password is omitted so credentials never leak via GET.
		if egress.EgressProxyAddress != "" {
			proxy := &sandboxes.EgressProxy{Address: egress.EgressProxyAddress}
			if egress.EgressProxyUsername != "" {
				username := egress.EgressProxyUsername
				proxy.Username = &username
			}
			// The CA bundle is omitted too: the caller supplied it, and it is
			// multi-kilobyte.
			if t := egress.EgressProxyTLS; t != nil && t.Enabled {
				tls := &sandboxes.EgressProxyTLS{Enabled: true}
				if t.ServerName != "" {
					serverName := t.ServerName
					tls.ServerName = &serverName
				}
				proxy.TLS = tls
			}
			result.EgressProxy = proxy
		}
	}

	return result
}

func (a *APIStore) GetSandboxesSandboxID(c *gin.Context, id string) {
	teamInfo := auth.MustGetTeamInfo(c)

	sbx, apiErr := a.getSandbox(c.Request.Context(), teamInfo, id)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	sendSandboxDetail(c, teamInfo, mapSandboxToSandboxDetail(sbx))
}

// getSandbox returns the team's running or paused sandbox as
// GET /sandboxes/{sandboxID} does, before the read-only redaction.
func (a *APIStore) getSandbox(ctx context.Context, teamInfo *authtypes.Team, id string) (sandboxes.Sandbox, *api.APIError) {
	team := teamInfo.Team

	telemetry.ReportEvent(ctx, "get sandbox")

	sandboxId, err := utils.ShortID(id)
	if err != nil {
		return sandboxes.Sandbox{}, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid sandbox ID", Err: err}
	}

	var sbxDomain *string
	if team.ClusterID != nil {
		cluster, ok := a.clusters.GetClusterById(*team.ClusterID)
		if !ok {
			telemetry.ReportCriticalError(ctx, fmt.Sprintf("cluster with ID '%s' not found", *team.ClusterID), nil)

			return sandboxes.Sandbox{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("cluster with id %s not found", *team.ClusterID)}
		}

		sbxDomain = cluster.SandboxDomain
	}

	// Try to get the running sandbox first. Only a missing record falls
	// through to the snapshot: a store that cannot be read says nothing about
	// the sandbox, and the snapshot would answer 404 for a running sandbox
	// that never paused, or paused for one that resumed since.
	sbx, err := a.orchestrator.GetSandbox(ctx, team.ID, sandboxId)
	if err != nil && !errors.Is(err, sandbox.ErrNotFound) {
		telemetry.ReportCriticalError(ctx, "error getting running sandbox", err, telemetry.WithSandboxID(sandboxId))

		return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error getting sandbox", Err: err}
	}
	if err == nil {
		// Check if sandbox belongs to the team
		if sbx.TeamID != team.ID {
			telemetry.ReportCriticalError(ctx, fmt.Sprintf("sandbox '%s' doesn't belong to team '%s'", sandboxId, team.ID.String()), nil)

			return sandboxes.Sandbox{}, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(id)}
		}

		state := sandboxes.StateRunning
		switch sbx.State {
		// Sandbox is being paused or already is paused, user can work with that as if it's paused
		case sandbox.StatePausing:
			state = sandboxes.StatePaused
		// Sandbox is being stopped or already is stopped, user can't work with it anymore
		case sandbox.StateKilling:
			logger.L().Debug(ctx, "Sandbox is being killed", logger.WithSandboxID(sandboxId))

			return sandboxes.Sandbox{}, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(id), Err: fmt.Errorf("get of '%s' refused: %w", sandboxId, sandbox.ErrSandboxKilled)}
		}

		return mapRecordToSandbox(sbx, sbxDomain, state), nil
	}

	// If sandbox not found try to get the latest snapshot
	// TODO: ENG-3544 scope GetLastSnapshot query by teamID to avoid post-fetch ownership check.
	lastSnapshot, err := a.snapshotCache.Get(ctx, sandboxId)
	if err != nil {
		if errors.Is(err, snapshotcache.ErrSnapshotNotFound) {
			telemetry.ReportError(ctx, "snapshot not found", err, telemetry.WithSandboxID(sandboxId))

			return sandboxes.Sandbox{}, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(id), Err: err}
		}

		telemetry.ReportCriticalError(ctx, "error getting last snapshot", err)

		return sandboxes.Sandbox{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error getting sandbox", Err: err}
	}

	if lastSnapshot.Snapshot.TeamID != team.ID {
		telemetry.ReportError(ctx, fmt.Sprintf("snapshot for sandbox '%s' doesn't belong to team '%s'", sandboxId, team.ID.String()), nil)

		return sandboxes.Sandbox{}, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(id)}
	}

	memoryMB := pausedSandboxMemoryMB(lastSnapshot.EnvBuild.RamMb, lastSnapshot.EnvBuild.MaxRamMb, lastSnapshot.EnvBuild.StartMemoryMb)
	cpuCount := int32(lastSnapshot.EnvBuild.Vcpu)

	diskSize := int32(0)
	if lastSnapshot.EnvBuild.TotalDiskSizeMb != nil {
		diskSize = int32(*lastSnapshot.EnvBuild.TotalDiskSizeMb)
	} else {
		logger.L().Error(ctx, "disk size is not set for the sandbox", logger.WithSandboxID(id))
	}

	// This shouldn't happen - if yes, the data are in corrupted state,
	// still adding fallback to envd version v1.0.0 (should behave as if there are no features)
	envdVersion := "v1.0.0"
	if lastSnapshot.EnvBuild.EnvdVersion != nil {
		envdVersion = *lastSnapshot.EnvBuild.EnvdVersion
	} else {
		logger.L().Error(ctx, "envd version is not set for the sandbox", logger.WithSandboxID(id))
	}

	var envdAccessToken string
	if lastSnapshot.Snapshot.EnvSecure {
		key, err := a.accessTokenGenerator.GenerateEnvdAccessToken(lastSnapshot.Snapshot.SandboxID)
		if err != nil {
			telemetry.ReportError(ctx, "error generating sandbox access token", err)

			return sandboxes.Sandbox{}, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("error generating sandbox access token: %s", err), Err: err}
		}

		envdAccessToken = key
	}

	var autoResumeConfig *dbtypes.SandboxAutoResumeConfig
	var networkConfig *dbtypes.SandboxNetworkConfig
	var pausedTTL *int64
	if lastSnapshot.Snapshot.Config != nil {
		autoResumeConfig = lastSnapshot.Snapshot.Config.AutoResume
		networkConfig = lastSnapshot.Snapshot.Config.Network
		pausedTTL = lastSnapshot.Snapshot.Config.PausedTTL
	}

	paused := sandboxes.Sandbox{
		SandboxID:       lastSnapshot.Snapshot.SandboxID,
		TemplateID:      lastSnapshot.Snapshot.BaseEnvID,
		EnvdVersion:     envdVersion,
		EnvdAccessToken: envdAccessToken,
		State:           sandboxes.StatePaused,
		Metadata:        lastSnapshot.Snapshot.Metadata,
		// Always set, even to "", so a paused sandbox answers like a running one.
		Alias:     firstAlias(lastSnapshot.Aliases),
		HasAlias:  true,
		CPUCount:  cpuCount,
		MemoryMB:  memoryMB,
		ClientID:  consts.ClientID, // for backwards compatibility we need to return a client id
		StartTime: lastSnapshot.Snapshot.SandboxStartedAt.Time,
		Pause: &sandboxes.PauseInfo{
			EndTime:          lastSnapshot.EnvBuild.CreatedAt, // Latest build created_at represents last pause time
			Mode:             mapDBConfigToPauseMode(lastSnapshot.Snapshot.Config),
			ExpireTime:       lastSnapshot.Snapshot.ExpiresAt,
			EnvdUnresponsive: sharedUtils.DerefOrDefault(lastSnapshot.EnvBuild.EnvdUnresponsive, false),
		},
		MaxCPUCount:            resizeLimit(sharedUtils.DerefOrDefault(lastSnapshot.EnvBuild.MaxVcpu, 0)),
		MaxMemoryMB:            resizeLimit(sharedUtils.DerefOrDefault(lastSnapshot.EnvBuild.MaxRamMb, 0)),
		DiskSizeMB:             diskSize,
		AllowInternetAccess:    lastSnapshot.Snapshot.AllowInternetAccess,
		Network:                mapDBNetworkToNetworkDetail(networkConfig),
		Lifecycle:              mapDBLifecycleToLifecycle(lastSnapshot.Snapshot.AutoPause, autoResumeConfig),
		PausedRetentionSeconds: pausedTTL,
	}
	if lastSnapshot.Snapshot.Config != nil {
		paused.VolumeMounts = mapDBMountsToVolumeMounts(lastSnapshot.Snapshot.Config.VolumeMounts)
	}

	return paused, nil
}

// sendSandboxDetail answers a running or a paused sandbox. A read-only member
// is not given what the team's writers keep to themselves: the envd access
// token, which runs commands in the sandbox, and the headers its egress rules
// add to outbound requests, which carry the team's credentials for other
// services. detail.Network must not be shared with another response.
func sendSandboxDetail(c *gin.Context, team *authtypes.Team, detail api.SandboxDetail) {
	if team.ReadOnly() {
		detail.EnvdAccessToken = nil
		if detail.Network != nil && detail.Network.Rules != nil {
			for _, rules := range *detail.Network.Rules {
				for i := range rules {
					rules[i].Transform = nil
				}
			}
		}
	}

	c.JSON(http.StatusOK, detail)
}

// mapRecordToSandbox maps the sandbox store's record of a running or pausing
// sandbox. domain is the domain the sandbox is reachable on.
func mapRecordToSandbox(sbx sandbox.Sandbox, domain *string, state sandboxes.State) sandboxes.Sandbox {
	result := sandboxes.Sandbox{
		SandboxID:              sbx.SandboxID,
		TemplateID:             sbx.BaseTemplateID,
		EnvdVersion:            sbx.EnvdVersion,
		EnvdAccessToken:        sharedUtils.FromPtr(sbx.EnvdAccessToken),
		TrafficAccessToken:     sharedUtils.FromPtr(sbx.TrafficAccessToken),
		Domain:                 sharedUtils.FromPtr(domain),
		State:                  state,
		Metadata:               sbx.Metadata,
		Alias:                  sharedUtils.FromPtr(sbx.Alias),
		HasAlias:               sbx.Alias != nil,
		CPUCount:               int32(sbx.VCpu),
		MemoryMB:               int32(sbx.TotalMemoryMB()),
		ClientID:               sbx.ClientID,
		StartTime:              sbx.StartTime,
		MaxCPUCount:            resizeLimit(sbx.MaxVCpu),
		MaxMemoryMB:            resizeLimit(sbx.MaxMemoryMB),
		DiskSizeMB:             int32(sbx.TotalDiskSizeMB),
		AllowInternetAccess:    sbx.AllowInternetAccess,
		Network:                mapDBNetworkToNetworkDetail(sbx.Network),
		Lifecycle:              mapDBLifecycleToLifecycle(sbx.AutoPause, sbx.AutoResume),
		PausedRetentionSeconds: orchestrator.PausedTTLSeconds(sbx.PausedTTL),
		VolumeMounts:           mapDBMountsToVolumeMounts(sbx.VolumeMounts),
	}
	// A pausing sandbox answers as paused, with the time it would have timed
	// out as its pause's end.
	if state == sandboxes.StatePaused {
		result.Pause = &sandboxes.PauseInfo{EndTime: sbx.EndTime}
	} else {
		result.EndTime = sbx.EndTime
	}

	return result
}

// mapSandboxToSandboxDetail maps a sandbox to GET /sandboxes/{sandboxID}'s
// body.
func mapSandboxToSandboxDetail(sbx sandboxes.Sandbox) api.SandboxDetail {
	detail := api.SandboxDetail{
		ClientID:               sbx.ClientID,
		TemplateID:             sbx.TemplateID,
		SandboxID:              sbx.SandboxID,
		StartedAt:              sbx.StartTime,
		CpuCount:               sbx.CPUCount,
		MemoryMB:               sbx.MemoryMB,
		MaxCpuCount:            sbx.MaxCPUCount,
		MaxMemoryMB:            sbx.MaxMemoryMB,
		DiskSizeMB:             sbx.DiskSizeMB,
		EndAt:                  sbx.EndTime,
		State:                  api.SandboxState(sbx.State),
		EnvdVersion:            sbx.EnvdVersion,
		AllowInternetAccess:    sbx.AllowInternetAccess,
		Network:                mapNetworkDetailToNetworkConfig(sbx.Network),
		PausedRetentionSeconds: sbx.PausedRetentionSeconds,
	}
	if sbx.HasAlias {
		detail.Alias = new(sbx.Alias)
	}
	if sbx.EnvdAccessToken != "" {
		detail.EnvdAccessToken = new(sbx.EnvdAccessToken)
	}
	if sbx.Domain != "" {
		detail.Domain = new(sbx.Domain)
	}
	if sbx.Metadata != nil {
		detail.Metadata = new(api.SandboxMetadata(sbx.Metadata))
	}
	if l := sbx.Lifecycle; l != nil {
		detail.Lifecycle = &api.SandboxLifecycle{AutoResume: l.AutoResume, OnTimeout: api.SandboxOnTimeout(l.OnTimeout)}
	}
	if sbx.VolumeMounts != nil {
		mounts := make([]api.SandboxVolumeMount, 0, len(*sbx.VolumeMounts))
		for _, m := range *sbx.VolumeMounts {
			mounts = append(mounts, api.SandboxVolumeMount{Name: m.Name, Path: m.Path})
		}
		detail.VolumeMounts = &mounts
	}
	if p := sbx.Pause; p != nil {
		detail.EndAt = p.EndTime
		detail.ExpiresAt = p.ExpireTime
		if p.Mode != "" {
			detail.PauseMode = new(api.SandboxPauseMode(p.Mode))
		}
		if p.EnvdUnresponsive {
			detail.EnvdUnresponsiveAtPause = new(true)
		}
	}

	return detail
}

func mapNetworkDetailToNetworkConfig(n *sandboxes.NetworkDetail) *api.SandboxNetworkConfig {
	if n == nil {
		return nil
	}
	out := &api.SandboxNetworkConfig{
		AllowPublicTraffic:   n.AllowPublicTraffic,
		AllowOut:             n.AllowOut,
		DenyOut:              n.DenyOut,
		DnsServers:           n.DNSServers,
		ExposeLocalhostPorts: n.ExposeLocalhostPorts,
		HttpsPorts:           n.HTTPSPorts,
		MaskRequestHost:      n.MaskRequestHost,
	}
	if p := n.EgressProxy; p != nil {
		out.EgressProxy = &api.SandboxEgressProxyConfig{Address: p.Address, Username: p.Username}
		if t := p.TLS; t != nil {
			out.EgressProxy.Tls = &api.SandboxEgressProxyTLSConfig{Enabled: t.Enabled, ServerName: t.ServerName}
		}
	}
	if n.Rules != nil {
		rules := make(map[string][]api.SandboxNetworkRule, len(*n.Rules))
		for domain, domainRules := range *n.Rules {
			converted := make([]api.SandboxNetworkRule, 0, len(domainRules))
			for _, rule := range domainRules {
				var transform *api.SandboxNetworkTransform
				if rule.Transform != nil {
					transform = &api.SandboxNetworkTransform{Headers: rule.Transform.Headers}
				}
				converted = append(converted, api.SandboxNetworkRule{Transform: transform})
			}
			rules[domain] = converted
		}
		out.Rules = &rules
	}

	return out
}

// resizeLimit returns a resize limit, or nil for a fixed size (0).
func resizeLimit(limit int64) *int32 {
	if limit <= 0 {
		return nil
	}

	return new(int32(limit))
}
