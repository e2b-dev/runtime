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
	"github.com/e2b-dev/infra/packages/auth/pkg/auth"
	authtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	sharedUtils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

func sandboxLifecycleToAPI(autoPause bool, autoResumeConfig *dbtypes.SandboxAutoResumeConfig) *api.SandboxLifecycle {
	onTimeout := api.Kill
	if autoPause {
		onTimeout = api.Pause
	}

	return &api.SandboxLifecycle{
		AutoResume: autoResumeConfig != nil && autoResumeConfig.Policy == dbtypes.SandboxAutoResumeAny,
		OnTimeout:  onTimeout,
	}
}

// sandboxPauseModeToAPI names what a paused sandbox's snapshot holds. Rows
// from before filesystem-only pauses existed omit the flag, which decodes to a
// full snapshot, the only kind there was.
func sandboxPauseModeToAPI(config *dbtypes.PausedSandboxConfig) *api.SandboxPauseMode {
	pauseMode := api.Full
	if config != nil && config.FilesystemOnly {
		pauseMode = api.Filesystem
	}

	return &pauseMode
}

func dbNetworkConfigToAPI(network *dbtypes.SandboxNetworkConfig) *api.SandboxNetworkConfig {
	if network == nil {
		return nil
	}

	result := &api.SandboxNetworkConfig{}

	if ingress := network.Ingress; ingress != nil {
		result.AllowPublicTraffic = ingress.AllowPublicAccess
		result.MaskRequestHost = ingress.MaskRequestHost
		result.ExposeLocalhostPorts = ingress.ExposeLocalhostPorts
		if ingress.HTTPSPorts != nil {
			result.HttpsPorts = &ingress.HTTPSPorts
		}
	}

	if egress := network.Egress; egress != nil {
		if egress.AllowedAddresses != nil {
			result.AllowOut = &egress.AllowedAddresses
		}

		if egress.DeniedAddresses != nil {
			result.DenyOut = &egress.DeniedAddresses
		}

		result.DnsServers = egress.DnsServers

		if egress.Rules != nil {
			apiRules := make(map[string][]api.SandboxNetworkRule, len(egress.Rules))
			for domain, dbRules := range egress.Rules {
				apiDomainRules := make([]api.SandboxNetworkRule, 0, len(dbRules))
				for _, r := range dbRules {
					apiRule := api.SandboxNetworkRule{}
					if r.Transform != nil {
						var h *map[string]string
						if r.Transform.Headers != nil {
							clone := maps.Clone(r.Transform.Headers)
							maps.DeleteFunc(clone, func(_, value string) bool {
								return utils.ContainsRandomizedPlaceholder(value)
							})
							h = &clone
						}
						apiRule.Transform = &api.SandboxNetworkTransform{
							Headers: h,
						}
					}
					apiDomainRules = append(apiDomainRules, apiRule)
				}
				apiRules[domain] = apiDomainRules
			}
			result.Rules = &apiRules
		}

		// Password is omitted so credentials never leak via GET.
		if egress.EgressProxyAddress != "" {
			proxyCfg := &api.SandboxEgressProxyConfig{
				Address: egress.EgressProxyAddress,
			}
			if egress.EgressProxyUsername != "" {
				username := egress.EgressProxyUsername
				proxyCfg.Username = &username
			}
			// The CA bundle is omitted too: the caller supplied it, and it is
			// multi-kilobyte.
			if t := egress.EgressProxyTLS; t != nil && t.Enabled {
				tlsCfg := &api.SandboxEgressProxyTLSConfig{Enabled: true}
				if t.ServerName != "" {
					serverName := t.ServerName
					tlsCfg.ServerName = &serverName
				}
				proxyCfg.Tls = tlsCfg
			}
			result.EgressProxy = proxyCfg
		}
	}

	return result
}

func (a *APIStore) GetSandboxesSandboxID(c *gin.Context, id string) {
	teamInfo := auth.MustGetTeamInfo(c)

	detail, apiErr := a.getSandbox(c.Request.Context(), teamInfo, id)
	if apiErr != nil {
		a.sendAPIStoreError(c, apiErr.Code, apiErr.ClientMsg)

		return
	}

	sendSandboxDetail(c, teamInfo, *detail)
}

// getSandbox returns the team's running or paused sandbox as
// GET /sandboxes/{sandboxID} does, before the read-only redaction.
func (a *APIStore) getSandbox(ctx context.Context, teamInfo *authtypes.Team, id string) (*api.SandboxDetail, *api.APIError) {
	team := teamInfo.Team

	telemetry.ReportEvent(ctx, "get sandbox")

	sandboxId, err := utils.ShortID(id)
	if err != nil {
		return nil, &api.APIError{Code: http.StatusBadRequest, ClientMsg: "Invalid sandbox ID", Err: err}
	}

	var sbxDomain *string
	if team.ClusterID != nil {
		cluster, ok := a.clusters.GetClusterById(*team.ClusterID)
		if !ok {
			telemetry.ReportCriticalError(ctx, fmt.Sprintf("cluster with ID '%s' not found", *team.ClusterID), nil)

			return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("cluster with id %s not found", *team.ClusterID)}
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

			return nil, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(id)}
		}

		state := api.Running
		switch sbx.State {
		// Sandbox is being paused or already is paused, user can work with that as if it's paused
		case sandbox.StatePausing:
			state = api.Paused
		// Sandbox is being stopped or already is stopped, user can't work with it anymore
		case sandbox.StateKilling:
			logger.L().Debug(ctx, "Sandbox is being killed", logger.WithSandboxID(sandboxId))

			return nil, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(id), Err: fmt.Errorf("get of '%s' refused: %w", sandboxId, sandbox.ErrSandboxKilled)}
		}

		// Sandbox exists and belongs to the team - return running sandbox sbx
		sandbox := api.SandboxDetail{
			ClientID:               sbx.ClientID,
			TemplateID:             sbx.BaseTemplateID,
			Alias:                  sbx.Alias,
			SandboxID:              sbx.SandboxID,
			StartedAt:              sbx.StartTime,
			CpuCount:               api.CPUCount(sbx.VCpu),
			MemoryMB:               api.MemoryMB(sbx.TotalMemoryMB()),
			MaxCpuCount:            resizeLimit(sbx.MaxVCpu),
			MaxMemoryMB:            resizeLimit(sbx.MaxMemoryMB),
			DiskSizeMB:             api.DiskSizeMB(sbx.TotalDiskSizeMB),
			EndAt:                  sbx.EndTime,
			State:                  state,
			EnvdVersion:            sbx.EnvdVersion,
			EnvdAccessToken:        sbx.EnvdAccessToken,
			AllowInternetAccess:    sbx.AllowInternetAccess,
			Domain:                 sbxDomain,
			Network:                dbNetworkConfigToAPI(sbx.Network),
			Lifecycle:              sandboxLifecycleToAPI(sbx.AutoPause, sbx.AutoResume),
			VolumeMounts:           convertFromDBMountsToAPIMounts(sbx.VolumeMounts),
			PausedRetentionSeconds: orchestrator.PausedTTLSeconds(sbx.PausedTTL),
		}

		if sbx.Metadata != nil {
			meta := api.SandboxMetadata(sbx.Metadata)
			sandbox.Metadata = &meta
		}

		return &sandbox, nil
	}

	// If sandbox not found try to get the latest snapshot
	// TODO: ENG-3544 scope GetLastSnapshot query by teamID to avoid post-fetch ownership check.
	lastSnapshot, err := a.snapshotCache.Get(ctx, sandboxId)
	if err != nil {
		if errors.Is(err, snapshotcache.ErrSnapshotNotFound) {
			telemetry.ReportError(ctx, "snapshot not found", err, telemetry.WithSandboxID(sandboxId))

			return nil, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(id), Err: err}
		}

		telemetry.ReportCriticalError(ctx, "error getting last snapshot", err)

		return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: "Error getting sandbox", Err: err}
	}

	if lastSnapshot.Snapshot.TeamID != team.ID {
		telemetry.ReportError(ctx, fmt.Sprintf("snapshot for sandbox '%s' doesn't belong to team '%s'", sandboxId, team.ID.String()), nil)

		return nil, &api.APIError{Code: http.StatusNotFound, ClientMsg: utils.SandboxNotFoundMsg(id)}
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

	var sbxAccessToken *string = nil
	if lastSnapshot.Snapshot.EnvSecure {
		key, err := a.accessTokenGenerator.GenerateEnvdAccessToken(lastSnapshot.Snapshot.SandboxID)
		if err != nil {
			telemetry.ReportError(ctx, "error generating sandbox access token", err)

			return nil, &api.APIError{Code: http.StatusInternalServerError, ClientMsg: fmt.Sprintf("error generating sandbox access token: %s", err), Err: err}
		}

		sbxAccessToken = &key
	}

	var autoResumeConfig *dbtypes.SandboxAutoResumeConfig
	var networkConfig *dbtypes.SandboxNetworkConfig
	var pausedTTL *int64
	if lastSnapshot.Snapshot.Config != nil {
		autoResumeConfig = lastSnapshot.Snapshot.Config.AutoResume
		networkConfig = lastSnapshot.Snapshot.Config.Network
		pausedTTL = lastSnapshot.Snapshot.Config.PausedTTL
	}

	pausedAlias := firstAlias(lastSnapshot.Aliases)

	sandbox := api.SandboxDetail{
		ClientID:                consts.ClientID, // for backwards compatibility we need to return a client id
		TemplateID:              lastSnapshot.Snapshot.BaseEnvID,
		SandboxID:               lastSnapshot.Snapshot.SandboxID,
		StartedAt:               lastSnapshot.Snapshot.SandboxStartedAt.Time,
		CpuCount:                cpuCount,
		MaxCpuCount:             resizeLimit(sharedUtils.DerefOrDefault(lastSnapshot.EnvBuild.MaxVcpu, 0)),
		MemoryMB:                memoryMB,
		MaxMemoryMB:             resizeLimit(sharedUtils.DerefOrDefault(lastSnapshot.EnvBuild.MaxRamMb, 0)),
		DiskSizeMB:              diskSize,
		EndAt:                   lastSnapshot.EnvBuild.CreatedAt, // Latest build created_at represents last pause time
		State:                   api.Paused,
		EnvdVersion:             envdVersion,
		EnvdUnresponsiveAtPause: envdUnresponsiveAtPause(lastSnapshot.EnvBuild.EnvdUnresponsive),
		EnvdAccessToken:         sbxAccessToken,
		AllowInternetAccess:     lastSnapshot.Snapshot.AllowInternetAccess,
		Domain:                  nil,
		Network:                 dbNetworkConfigToAPI(networkConfig),
		Lifecycle:               sandboxLifecycleToAPI(lastSnapshot.Snapshot.AutoPause, autoResumeConfig),
		PauseMode:               sandboxPauseModeToAPI(lastSnapshot.Snapshot.Config),
		PausedRetentionSeconds:  pausedTTL,
		ExpiresAt:               lastSnapshot.Snapshot.ExpiresAt,
	}

	// Always set, even to "", so a paused sandbox answers like a running one.
	sandbox.Alias = &pausedAlias

	if lastSnapshot.Snapshot.Config != nil {
		sandbox.VolumeMounts = convertFromDBMountsToAPIMounts(lastSnapshot.Snapshot.Config.VolumeMounts)
	}

	if lastSnapshot.Snapshot.Metadata != nil {
		metadata := api.SandboxMetadata(lastSnapshot.Snapshot.Metadata)
		sandbox.Metadata = &metadata
	}

	return &sandbox, nil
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

// resizeLimit returns a resize limit, or nil for a fixed size (0).
func resizeLimit(limit int64) *int32 {
	if limit <= 0 {
		return nil
	}

	return new(int32(limit))
}
