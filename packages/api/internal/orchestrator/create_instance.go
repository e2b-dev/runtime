package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/e2b-dev/infra/packages/api/internal"
	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/builds"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/placement"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	teamtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/fcversion"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sandbox_network "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-network"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	ut "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Semantic error codes for the explicit filesystem-boot (memory:false) path,
// emitted in APIError.ErrorCode so callers and metrics can distinguish these
// from ambient 4xx/5xx on the same routes.
const (
	ErrCodeStartInFlight             = "sandbox_start_in_flight"
	ErrCodeFilesystemBootUnconfirmed = "sandbox_filesystem_boot_unconfirmed"
)

// SandboxDataFetcher is a callback that fetches sandbox metadata.
// It is called after the concurrency lock is acquired to ensure fresh data.
type SandboxDataFetcher func(ctx context.Context) (SandboxMetadata, *api.APIError)

type SandboxMetadata struct {
	Metadata            map[string]string
	EnvVars             map[string]string
	Build               queries.EnvBuild
	AllowInternetAccess *bool
	Network             *types.SandboxNetworkConfig
	Alias               string
	TemplateID          string
	BaseTemplateID      string
	AutoPause           bool
	// AutoPauseFilesystemOnly makes a timeout auto-pause take a filesystem-only
	// snapshot instead of a full memory one. Only meaningful when AutoPause.
	AutoPauseFilesystemOnly bool
	AutoResume              *types.SandboxAutoResumeConfig
	VolumeMounts            []*orchestrator.SandboxVolumeMount
	EnvdAccessToken         *string
	// Iam records the sandbox workload identity configuration requested at create
	// time. Nil means workload identity is disabled.
	Iam *types.SandboxIam
	// Workload is the workload the creator named, empty when it named none.
	Workload        sandboxtypes.Workload
	PausedTTL       *time.Duration
	PausedTTLStored bool
	NodeID          *string
	// FilesystemBoot demands a cold boot of a memory-inclusive snapshot
	// (explicit memory:false resume). Set only by the resume data fetchers;
	// template creates and auto-resume never set it.
	FilesystemBoot bool
	// FilesystemOnlySnapshot marks a resume whose snapshot persists only the
	// rootfs. Unlike FilesystemBoot it describes the stored artifact rather than
	// the request, so every path that resumes such a snapshot sets it. It is read
	// from the snapshot row, which also covers builds older than
	// Build.FilesystemOnly.
	FilesystemOnlySnapshot bool
}

// iamToProto maps the sandbox workload identity configuration into the
// orchestrator config. It returns nil when nothing is configured so older nodes
// and stored configs stay unchanged.
func iamToProto(iam *types.SandboxIam) *orchestrator.SandboxIam {
	if iam == nil || len(iam.Tokens) == 0 {
		return nil
	}

	protoTokens := make(map[string]*orchestrator.SandboxIamToken, len(iam.Tokens))
	for name, def := range iam.Tokens {
		protoTokens[name] = &orchestrator.SandboxIamToken{
			Audience:  def.Audience,
			TokenType: def.TokenType,
		}
	}

	return &orchestrator.SandboxIam{Tokens: protoTokens}
}

func nonEmpty(value string) *string {
	if value == "" {
		return nil
	}

	return &value
}

type SandboxEgress struct {
	TeamID       uuid.UUID
	SandboxID    string
	FeatureFlags *featureflags.Client
	Egress       *orchestrator.SandboxNetworkEgressConfig
	IAM          *orchestrator.SandboxIam
}

type EgressEnricher func(context.Context, *SandboxEgress)

func (o *Orchestrator) applyEgress(ctx context.Context, sbx *SandboxEgress, network *types.SandboxNetworkConfig) {
	if o.enrichEgress == nil {
		return
	}

	hadDomains := len(sbx.Egress.GetAllowedDomains()) > 0
	sbx.FeatureFlags = o.featureFlagsClient
	o.enrichEgress(ctx, sbx)
	if !hadDomains && len(sbx.Egress.GetAllowedDomains()) > 0 {
		var servers *[]string
		if network != nil && network.Egress != nil {
			servers = network.Egress.DnsServers
		}
		allowDNSServers(sbx.Egress, servers)
	}
}

// buildEgressConfig constructs the orchestrator egress configuration from
// allow/deny entry lists. It splits allowed entries into CIDRs and domains.
// If there are domains, it also allows the DNS servers so the sandbox can
// resolve them: the default nameserver when dnsServers is nil, otherwise the
// listed servers.
func buildEgressConfig(allowedEntries, deniedEntries []string, rules map[string][]types.SandboxNetworkRule, dnsServers *[]string) *orchestrator.SandboxNetworkEgressConfig {
	allowedAddresses, allowedDomains := sandbox_network.ParseAddressesAndDomains(allowedEntries)

	var orchRules map[string]*orchestrator.SandboxNetworkDomainRules
	if rules != nil {
		orchRules = make(map[string]*orchestrator.SandboxNetworkDomainRules, len(rules))
		for domain, domainRules := range rules {
			orchRuleList := make([]*orchestrator.SandboxNetworkRule, 0, len(domainRules))
			for _, r := range domainRules {
				orchRule := &orchestrator.SandboxNetworkRule{}
				if r.Transform != nil {
					orchRule.Transform = &orchestrator.SandboxNetworkTransform{
						Headers: maps.Clone(r.Transform.Headers),
					}
				}
				orchRuleList = append(orchRuleList, orchRule)
			}
			orchRules[domain] = &orchestrator.SandboxNetworkDomainRules{Rules: orchRuleList}
		}
	}

	egress := &orchestrator.SandboxNetworkEgressConfig{
		AllowedCidrs:   sandbox_network.AddressStringsToCIDRs(allowedAddresses),
		DeniedCidrs:    sandbox_network.AddressStringsToCIDRs(deniedEntries),
		AllowedDomains: allowedDomains,
		Rules:          orchRules,
	}
	if len(allowedDomains) > 0 {
		allowDNSServers(egress, dnsServers)
	}

	return egress
}

func allowDNSServers(egress *orchestrator.SandboxNetworkEgressConfig, dnsServers *[]string) {
	servers := ut.DerefOrDefault(dnsServers, []string{sandbox_network.DefaultNameserver})
	egress.AllowedCidrs = append(egress.AllowedCidrs, dnsServerCIDRs(servers, egress.GetAllowedCidrs())...)
}

// dnsServerCIDRs turns DNS server IPs into /32 CIDRs. It skips servers that
// an allowed CIDR already covers, and repeated servers, because the firewall
// rejects overlapping ranges. The API validates the entries, so anything that
// is not an IPv4 address is skipped.
func dnsServerCIDRs(servers []string, allowedCidrs []string) []string {
	covered := make([]netip.Prefix, 0, len(allowedCidrs))
	for _, cidr := range allowedCidrs {
		if prefix, err := netip.ParsePrefix(cidr); err == nil {
			covered = append(covered, prefix)
		}
	}

	added := make(map[netip.Addr]struct{}, len(servers))
	cidrs := make([]string, 0, len(servers))
	for _, server := range servers {
		addr, err := netip.ParseAddr(server)
		if err != nil {
			continue
		}

		if _, ok := added[addr]; ok || !addr.Is4() {
			continue
		}
		if slices.ContainsFunc(covered, func(p netip.Prefix) bool { return p.Contains(addr) }) {
			continue
		}

		added[addr] = struct{}{}
		cidrs = append(cidrs, netip.PrefixFrom(addr, 32).String())
	}

	return cidrs
}

// applyEgressProxy copies BYOP SOCKS5 fields from src to dst. No-op on nil.
func applyEgressProxy(dst *orchestrator.SandboxNetworkEgressConfig, src *types.SandboxNetworkEgressConfig) {
	if dst == nil || src == nil {
		return
	}
	dst.EgressProxyAddress = src.EgressProxyAddress
	dst.EgressProxyUsername = src.EgressProxyUsername
	dst.EgressProxyPassword = src.EgressProxyPassword

	if t := src.EgressProxyTLS; t != nil && t.Enabled {
		dst.EgressProxyTls = &orchestrator.SandboxNetworkEgressProxyTLS{
			Enabled:    true,
			ServerName: t.ServerName,
			CaCert:     []byte(t.CACert),
		}
	}
}

// ApplyValidatedEgressProxy copies a validated BYOP config onto its stored
// form. A nil src leaves dst untouched; on the PUT path that clears a proxy,
// dst is already a fresh config carrying none.
func ApplyValidatedEgressProxy(dst *types.SandboxNetworkEgressConfig, src *sandbox_network.EgressProxyConfig) {
	if dst == nil || src == nil {
		return
	}

	dst.EgressProxyAddress = src.Address
	dst.EgressProxyUsername = src.Username
	dst.EgressProxyPassword = src.Password

	if t := src.TLS; t != nil && t.Enabled {
		dst.EgressProxyTLS = &types.SandboxEgressProxyTLSConfig{
			Enabled:    true,
			ServerName: t.ServerName,
			CACert:     t.CACert,
		}
	}
}

// askNewSandboxForwardingOn makes a new sandbox that asked nothing send forwarding on, so one
// started from a snapshot template whose envd had it off forwards again, whichever team's
// flag the template came from. A resume sends what its create stored instead.
func askNewSandboxForwardingOn(ingress *orchestrator.SandboxNetworkIngressConfig) {
	if ingress != nil && ingress.ExposeLocalhostPorts == nil {
		ingress.ExposeLocalhostPorts = new(true)
	}
}

// buildNetworkConfig constructs the orchestrator network configuration from the input parameters
func buildNetworkConfig(network *types.SandboxNetworkConfig, allowInternetAccess *bool, trafficAccessToken *string) *orchestrator.SandboxNetworkConfig {
	orchNetwork := &orchestrator.SandboxNetworkConfig{
		Egress: &orchestrator.SandboxNetworkEgressConfig{},
		Ingress: &orchestrator.SandboxNetworkIngressConfig{
			TrafficAccessToken: trafficAccessToken,
		},
	}

	if network != nil && network.Egress != nil {
		egress := buildEgressConfig(
			network.Egress.AllowedAddresses,
			network.Egress.DeniedAddresses,
			network.Egress.Rules,
			network.Egress.DnsServers,
		)
		applyEgressProxy(egress, network.Egress)
		orchNetwork.Egress = egress
	}

	if network != nil && network.Ingress != nil {
		orchNetwork.Ingress.MaskRequestHost = network.Ingress.MaskRequestHost
		orchNetwork.Ingress.HttpsPorts = network.Ingress.HTTPSPorts
		orchNetwork.Ingress.ExposeLocalhostPorts = network.Ingress.ExposeLocalhostPorts
	}

	// Handle the case where internet access is explicitly disabled
	// This should be applied after copying the network config to preserve allowed addresses
	if allowInternetAccess != nil && !*allowInternetAccess {
		// Block all internet access - this overrides any other blocked addresses
		orchNetwork.Egress.DeniedCidrs = []string{sandbox_network.AllInternetTrafficCIDR}
	}

	return orchNetwork
}

// A resume create that runs on past its caller ends before the reservation
// can be reaped, leaving resumeBookkeepingBound for the store write and then
// resumePublishMargin for the result publish and for clock skew between API
// instances.
const (
	resumeBookkeepingBound = 5 * time.Second
	resumePublishMargin    = 5 * time.Second
)

// CreateOption adjusts one CreateSandbox call.
type CreateOption func(*createOptions)

type createOptions struct {
	completeStartedCreate bool
	cpuCount              *int32
	memoryMB              *int32
	diskSizeMB            int64
	onlyBuildID           uuid.UUID
	connect               bool
}

func WithCPUCount(cpuCount *int32) CreateOption {
	return func(o *createOptions) { o.cpuCount = cpuCount }
}

func WithMemoryMB(memoryMB *int32) CreateOption {
	return func(o *createOptions) { o.memoryMB = memoryMB }
}

// StartedSandboxRemoveTimeout bounds the removal of a sandbox that started on its
// node but cannot be used, when the request waits for it.
const StartedSandboxRemoveTimeout = 10 * time.Second

// startedSandboxNodeTimeout is what finding its node again may take of that time.
const startedSandboxNodeTimeout = StartedSandboxRemoveTimeout / 2

// removeStartedSandbox waits for that removal, past the end of ctx. placedOn is the
// node that started the sandbox.
func (o *Orchestrator) removeStartedSandbox(ctx context.Context, placedOn *nodemanager.Node, sbx sandbox.Sandbox) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), StartedSandboxRemoveTimeout)
	defer cancel()

	// A node that left the cache or reconnected since has a closed client, unless its
	// client belongs to its cluster.
	node := o.GetNode(sbx.ClusterID, sbx.NodeID)
	if node == nil && placedOn.DiscoveredByNodePlane() {
		findCtx, stopFinding := context.WithTimeout(ctx, startedSandboxNodeTimeout)
		node = o.getOrConnectNode(findCtx, sbx.ClusterID, sbx.NodeID)
		stopFinding()
	}
	if node == nil {
		node = placedOn
	}

	return o.killSandboxOnNode(ctx, node, sbx.ToNodeSandbox(), sandbox.KillReasonUnknown)
}

// WithDiskSizeMB grows the disk to sizeMB in total before the guest boots, for a
// start from a filesystem-only snapshot. A node that predates the field starts
// the sandbox with the disk it had, so the caller checks the size it returns.
func WithDiskSizeMB(sizeMB int64) CreateOption {
	return func(o *createOptions) { o.diskSizeMB = sizeMB }
}

// Connect marks a start asked for by connect. Its memoryMB and cpuCount, like
// memory, apply only when this request starts the sandbox: the connect handler
// has already refused a size the snapshot or the team cannot take
// (CheckSandboxMemory, CheckSandboxCPUCount); here they are checked again once
// the request holds the start, and ignored when the request joins another start
// of the sandbox, or finds it running. A connect that joins applies its own
// timeout to the sandbox it gets, as a connect to a running sandbox does.
// Create and resume keep refusing to join with a size.
func Connect() CreateOption {
	return func(o *createOptions) { o.connect = true }
}

// CompleteStartedCreate lets a resume create under way, and the bookkeeping
// that registers the sandbox, run on past a caller that left, until the
// reservation can be reaped: for a caller that comes back for the sandbox
// rather than for this answer, such as client-proxy's resume flight, which
// never demands a filesystem boot. Without it the create is cut with the
// caller, which a REST request's write timeout assumes.
func CompleteStartedCreate() CreateOption {
	return func(o *createOptions) { o.completeStartedCreate = true }
}

func (o *Orchestrator) CreateSandbox(
	ctx context.Context,
	sandboxID,
	executionID string,
	team *teamtypes.Team,
	getSandboxData SandboxDataFetcher,
	startTime time.Time,
	endTime time.Time,
	timeout time.Duration,
	isResume bool,
	demandFilesystemBoot bool,
	creationMeta sandbox.CreationMetadata,
	options ...CreateOption,
) (sbx sandbox.Sandbox, apiErr *api.APIError) {
	ctx, childSpan := tracer.Start(ctx, "create-sandbox")
	defer childSpan.End()

	var opts createOptions
	for _, option := range options {
		option(&opts)
	}

	// A connect's count, checked by its handler before the start, is checked
	// again only once it holds the start, as its size is.
	if opts.cpuCount != nil && !opts.connect {
		if apiErr := cpuCountDisabled(ctx, o.featureFlagsClient, team); apiErr != nil {
			o.recordCPUCountOverride(ctx, cpuCountOverrideRejected, apiErr.ErrorCode)

			return sandbox.Sandbox{}, apiErr
		}
	}

	// A connect's size, checked by its handler before the start, is checked
	// again only once it holds the start: joining another start, it is ignored.
	if opts.memoryMB != nil && !opts.connect {
		if apiErr := memoryDisabled(ctx, o.featureFlagsClient, team); apiErr != nil {
			o.recordMemoryOverride(ctx, memoryOverrideRejected, apiErr.ErrorCode, memorySourceNamed)

			return sandbox.Sandbox{}, apiErr
		}
	}

	// Calculate total concurrent instances including addons
	totalConcurrentInstances := team.Limits.SandboxConcurrency

	// Check if team has reached max instances
	var (
		reservedAt  time.Time
		finishStart func(sandbox.Sandbox, error)
	)
	for attempt := 0; ; attempt++ {
		reservedAt = time.Now()
		var waitForStart func(context.Context) (sandbox.Sandbox, error)
		var reserveErr *api.APIError
		finishStart, waitForStart, reserveErr = o.reserveStart(ctx, team, sandboxID, executionID, int(totalConcurrentInstances))
		if reserveErr != nil {
			return sandbox.Sandbox{}, reserveErr
		}
		if waitForStart == nil {
			break
		}

		joinedSbx, joinErr, retry := o.joinStart(ctx, team, sandboxID, timeout, demandFilesystemBoot, opts, waitForStart, attempt == 0)
		if retry {
			continue
		}

		return joinedSbx, joinErr
	}

	telemetry.ReportEvent(ctx, "Reserved sandbox for team")

	// A resume create under way completes for the client that comes back:
	// tracked, so a drain waits for it and for the result it publishes, and
	// ended with margin before the reservation can be reaped, so the run-on
	// never lets a fresh reservation start a second one. A caller that stays
	// keeps its own context's end, as before; a resume admitted behind a
	// drain keeps the caller's cut.
	var completeStartedCreateUntil, bookkeepingUntil time.Time
	if isResume && opts.completeStartedCreate {
		if releaseWork, ok := o.TrackWork(); ok {
			defer releaseWork()

			bookkeepingUntil = redisreservations.ReapableAt(reservedAt).Add(-resumePublishMargin)
			completeStartedCreateUntil = bookkeepingUntil.Add(-resumeBookkeepingBound)
		}
	}

	defer func() {
		// Don't change this handling
		// https://go.dev/play/p/4oy02s7BDMc
		if apiErr != nil {
			finishStart(sbx, publishedStartError(apiErr, opts))
		} else {
			finishStart(sbx, nil)
		}
	}()

	// Only the owner starts a new execution. Joins return above.
	if o.admission != nil {
		if refusal := o.checkStartLimit(ctx); refusal != nil {
			return sandbox.Sandbox{}, refusal
		}
	}

	sbxData, fetchErr := getSandboxData(ctx)
	if fetchErr != nil {
		return sandbox.Sandbox{}, fetchErr
	}
	if apiErr := checkOnlyBuild(sandboxID, opts, sbxData.Build.ID); apiErr != nil {
		return sandbox.Sandbox{}, apiErr
	}

	vcpu, cpuErr := o.resolveSandboxVcpu(ctx, o.featureFlagsClient, team, sandboxID, sbxData.TemplateID, sbxData.Build, opts.cpuCount)
	if cpuErr != nil {
		return sandbox.Sandbox{}, cpuErr
	}

	memoryMB, shrinkToMB, memoryKnown, memoryErr := o.resolveSandboxMemory(ctx, o.featureFlagsClient, team, sandboxID, sbxData.TemplateID, sbxData.Build, opts.memoryMB, !isResume)
	if memoryErr != nil {
		return sandbox.Sandbox{}, memoryErr
	}

	if _, err := fcversion.New(sbxData.Build.FirecrackerVersion); err != nil {
		errMsg := fmt.Errorf("failed to get fcSemver for firecracker fcSemver '%s': %w", sbxData.Build.FirecrackerVersion, err)

		return sandbox.Sandbox{}, &api.APIError{
			Code:      http.StatusInternalServerError,
			ClientMsg: "Failed to get build information for the template",
			Err:       errMsg,
			Retryable: apierrors.NoRetry,
		}
	}

	telemetry.ReportEvent(ctx, "Got FC info")

	var sbxDomain *string
	if team.ClusterID != nil {
		cluster, ok := o.clusters.GetClusterById(*team.ClusterID)
		if !ok {
			return sandbox.Sandbox{}, &api.APIError{
				Code:      http.StatusInternalServerError,
				ClientMsg: "Error while looking for sandbox cluster information",
				Err:       fmt.Errorf("cannot access cluster %s associated with team id %s that spawned sandbox %s", *team.ClusterID, team.ID, sandboxID),
				Retryable: apierrors.CanRetry,
			}
		}

		sbxDomain = cluster.SandboxDomain
	}

	var trafficAccessToken *string = nil
	network := sbxData.Network
	var allowPublicAccess *bool
	if network != nil && network.Ingress != nil {
		allowPublicAccess = network.Ingress.AllowPublicAccess
	}
	accessToken, apiErr := o.accessTokenGenerator.TrafficAccessTokenFor(sandboxID, allowPublicAccess)
	if apiErr != nil {
		return sandbox.Sandbox{}, apiErr
	}
	if accessToken != "" {
		trafficAccessToken = &accessToken
	}

	sbxNetwork := buildNetworkConfig(network, sbxData.AllowInternetAccess, trafficAccessToken)
	egress := SandboxEgress{TeamID: team.ID, SandboxID: sandboxID, Egress: sbxNetwork.GetEgress(), IAM: iamToProto(sbxData.Iam)}
	o.applyEgress(ctx, &egress, network)
	sbxNetwork.Egress = egress.Egress
	if !isResume {
		askNewSandboxForwardingOn(sbxNetwork.GetIngress())
	}

	var orchAutoResume *orchestrator.SandboxAutoResumeConfig
	if sbxData.AutoResume != nil {
		orchAutoResume = &orchestrator.SandboxAutoResumeConfig{
			Policy:         string(sbxData.AutoResume.Policy),
			TimeoutSeconds: sbxData.AutoResume.Timeout,
		}
	}

	sbxRequest := &orchestrator.SandboxCreateRequest{
		Sandbox: &orchestrator.SandboxConfig{
			BaseTemplateId:          sbxData.BaseTemplateID,
			TemplateId:              sbxData.TemplateID,
			Alias:                   &sbxData.Alias,
			TeamId:                  team.ID.String(),
			BuildId:                 sbxData.Build.ID.String(),
			SandboxId:               sandboxID,
			ExecutionId:             executionID,
			KernelVersion:           sbxData.Build.KernelVersion,
			FirecrackerVersion:      sbxData.Build.FirecrackerVersion,
			EnvdVersion:             *sbxData.Build.EnvdVersion,
			Metadata:                sbxData.Metadata,
			EnvVars:                 sbxData.EnvVars,
			EnvdAccessToken:         sbxData.EnvdAccessToken,
			MaxSandboxLength:        team.Limits.MaxLengthHours,
			EventsTtlDays:           team.Limits.EventsTTLDays,
			HugePages:               true, // orchestrators that predate ignoring the field still read it
			RamMb:                   sbxData.Build.RamMb,
			Vcpu:                    vcpu,
			MaxVcpus:                ut.FromPtr(sbxData.Build.MaxVcpu),
			Snapshot:                isResume,
			AutoPause:               sbxData.AutoPause,
			AutoPauseFilesystemOnly: sbxData.AutoPauseFilesystemOnly,
			AutoResume:              orchAutoResume,
			AllowInternetAccess:     sbxData.AllowInternetAccess,
			Network:                 sbxNetwork,
			TotalDiskSizeMb:         ut.FromPtr(sbxData.Build.TotalDiskSizeMb),
			VolumeMounts:            sbxData.VolumeMounts,
			Iam:                     egress.IAM,
			WorkloadType:            nonEmpty(sbxData.Workload.Type),
			WorkloadId:              nonEmpty(sbxData.Workload.ID),
			WorkloadRevision:        nonEmpty(sbxData.Workload.Revision),
		},
		StartTime: timestamppb.New(startTime),
		EndTime:   timestamppb.New(endTime),
	}
	if sbxData.FilesystemBoot {
		// Left absent otherwise, so requests without the rescue are
		// byte-identical to before the field existed.
		sbxRequest.FilesystemBoot = new(true)
	}
	if sbxData.Build.MaxRamMb != nil && memoryKnown {
		// Every start from a build with a memory maximum sends the size the API
		// accounts and bills, so the orchestrator enforces that number and the
		// placement gate covers the start. A build that does not record its size
		// sends none: the orchestrator keeps its snapshot's, which the API does
		// not know. A build that cannot grow runs at boot RAM, which needs no field.
		sbxRequest.Sandbox.MemoryMb = memoryMB
		if shrinkToMB > 0 {
			// The start goes out at the size the sandbox paused with, which a node that predates
			// the shrink, or whose shrinking is off, runs at; one that honours it unplugs towards
			// this size and answers with the size it kept.
			sbxRequest.Sandbox.MemoryShrinkToMb = &shrinkToMB
		}
	}
	if sbxData.Build.MaxRamMb != nil && !memoryKnown {
		reportMemorySizeUnknown(ctx, "start", sbxData.Build.RamMb, *sbxData.Build.MaxRamMb,
			logger.WithSandboxID(sandboxID),
			logger.WithTemplateID(sbxData.TemplateID),
			logger.WithBuildID(sbxData.Build.ID.String()),
		)
	}

	growDiskToMB := opts.diskSizeMB
	if growDiskToMB > 0 && len(sbxData.Build.DiskResizesMb) > 0 {
		// The disk may have grown without the guest's filesystem.
		growDiskToMB = max(growDiskToMB, ut.FromPtr(sbxData.Build.TotalDiskSizeMb))
	}
	if growDiskToMB >= ut.FromPtr(sbxData.Build.TotalDiskSizeMb) && growDiskToMB > 0 {
		// A guest resumed with its memory has the filesystem mounted already.
		if !sbxData.FilesystemOnlySnapshot {
			return sandbox.Sandbox{}, &api.APIError{
				Code:      http.StatusConflict,
				ErrorCode: ErrCodeSandboxNotRunning,
				ClientMsg: fmt.Sprintf("Sandbox '%s' is paused with its memory; resume it to resize its disk", sandboxID),
				Err:       fmt.Errorf("disk size for sandbox %q, whose snapshot has memory", sandboxID),
				Retryable: apierrors.NoRetry,
			}
		}
		sbxRequest.GrowDiskToMb = &growDiskToMB
	}

	cpuRequirement := o.resolveCPURequirement(ctx, sandboxID, team, sbxData)
	// Recorded before placement runs: a placement the pin starved is the case
	// worth querying.
	telemetry.SetAttributes(ctx, attribute.String("placement.cpu_model_pinned", cpuRequirement.PinnedModel))

	hostIsolation := o.resolveHostIsolation(ctx, sandboxID, team, sbxData)

	var node *nodemanager.Node

	// Only a resume is pinned to the node its snapshot was taken on; any other
	// start from a snapshot (a fork) is placed like a new sandbox.
	affinityRequested := isResume && sbxData.NodeID != nil
	if affinityRequested {
		telemetry.ReportEvent(ctx, "Placing sandbox on the node where the snapshot was taken")

		clusterID := clusters.WithClusterFallback(team.ClusterID)
		node = o.GetNode(clusterID, *sbxData.NodeID)
		if node != nil && !node.CanAcceptNewRequests() {
			node = nil
		}
		// Snapshot affinity skips the candidate filter below, and the origin node
		// can drift off the snapshot's own side of the partition when a timed-out
		// resume remaps it. Vetted here so it cannot outrank the partition.
		if node != nil && !hostIsolation.Allows(node) {
			node = nil
		}
	}

	nodeClusterID := clusters.WithClusterFallback(team.ClusterID)
	clusterNodes := o.GetClusterNodes(nodeClusterID)

	if hostIsolation.Enabled() {
		isolatedCandidates := hostIsolation.FilterNodes(clusterNodes)
		// Recorded because the partition starving placement surfaces as an
		// ordinary "no nodes available", which alone does not say the fence
		// caused it.
		telemetry.SetAttributes(ctx,
			attribute.Bool("placement.host_isolation.isolated_origin", hostIsolation.IsolatedOrigin()),
			attribute.Int("placement.host_isolation.nodes_before", len(clusterNodes)),
			attribute.Int("placement.host_isolation.nodes_after", len(isolatedCandidates)),
		)

		clusterNodes = isolatedCandidates
	}

	allLabels, labelFilteringEnabled := o.generateRequiredNodeLabels(ctx, sandboxID, team, sbxData)

	requirements := placement.Requirements{
		CPU:       cpuRequirement,
		Memory:    placement.MemoryRequirementFor(ctx, o.featureFlagsClient, team.ID, sandboxID),
		MemoryMiB: placementMemoryMiB(sbxData.Build, memoryMB, memoryKnown),
	}

	placed, err := placement.PlaceSandboxCompletingStartedCreate(ctx, o.placementAlgorithm, clusterNodes, node, sbxRequest, requirements, labelFilteringEnabled, allLabels, completeStartedCreateUntil)
	if err != nil {
		if isResume && placed.TimedOut {
			o.maybeRemapResumeOriginNode(ctx, sandboxID, team, sbxData.NodeID, placed.WarmedNode)
		}

		if unsupportedErr, ok := errors.AsType[placement.UnsupportedFeatureError](err); ok {
			o.featureUnsupportedCounter.Add(ctx, 1, metric.WithAttributes(
				telemetry.WithTeamID(team.TeamID()),
				attribute.String("feature", strings.Join(unsupportedErr.Features, ",")),
			), withCluster(nodeClusterID))
			logger.L().Warn(ctx, "No orchestrator in the cluster supports a feature the sandbox needs",
				logger.WithTeamID(team.TeamID()),
				logger.WithTemplateID(sbxData.TemplateID),
				logger.WithBuildID(sbxData.Build.ID.String()),
				logger.WithSandboxID(sandboxID),
				zap.Strings("features", unsupportedErr.Features),
				zap.String("required_version", unsupportedErr.MinVersion),
			)
		}

		// A refused size is the caller's only when it is below the size the API
		// records; at or above it the node and the API's record disagree. A shrink
		// goes out at the recorded size, so a refusal of it is a disagreement too.
		recordedMB, recordedKnown := BuildStartMemoryMB(sbxData.Build.RamMb, sbxData.Build.MaxRamMb, sbxData.Build.StartMemoryMb)
		// A size below the record that the API sent alone, for a new sandbox it expects to boot
		// from disk, is one it approved: a node that refuses it holds a memory snapshot the
		// build's record says it does not.
		callersSize := opts.memoryMB != nil && shrinkToMB == 0 && (!recordedKnown || int64(*opts.memoryMB) < recordedMB) &&
			!bootsBelowRecorded(sbxData.Build, !isResume, memoryMB)
		refusalCode := memoryRefusalCodeOf(err)
		apiErr := placementAPIError(err, callersSize)
		if opts.memoryMB != nil {
			outcome, code := placementMemoryOutcome(err, apiErr)
			if !callersSize && refusalCode != "" {
				outcome, code = memoryOverrideFailed, apiErr.ErrorCode
			}
			o.recordMemoryOverride(ctx, outcome, code, memorySourceNamed)
		}
		if !callersSize && refusalCode != "" {
			reportMemoryRecordMismatch(ctx, err, sandboxID, sbxData, refusalCode, sbxRequest.GetSandbox().GetMemoryMb())
		}

		return sandbox.Sandbox{}, apiErr
	}

	node = placed.Node
	if opts.memoryMB != nil {
		o.recordMemoryOverride(ctx, memoryOverrideAccepted, "", memorySourceNamed)
	}

	if !bookkeepingUntil.IsZero() {
		// The create completed; its bookkeeping must too, for the joiners of
		// the reservation, even if this caller has left meanwhile.
		var cancel context.CancelFunc
		ctx, cancel = ut.ContextExtendedTo(ctx, bookkeepingUntil)
		defer cancel()
	}

	// The sandbox was created successfully
	attributes := []attribute.KeyValue{
		attribute.Bool("is_resume", isResume),
		attribute.Bool("node_affinity_requested", affinityRequested),
		attribute.Bool("node_affinity_success", affinityRequested && node.ID == *sbxData.NodeID),
		telemetry.WithTeamID(team.TeamID()),
	}
	o.createdSandboxesCounter.Add(ctx, 1, metric.WithAttributes(attributes...), withCluster(node.ClusterID))

	if placed.MissingHugepageCeiling != "" {
		o.noCeilingPlacementsCounter.Add(ctx, 1, metric.WithAttributes(
			attribute.String("node.id", node.ID),
			attribute.String("reason", placed.MissingHugepageCeiling),
		), withCluster(node.ClusterID))
	}

	telemetry.SetAttributes(ctx, attribute.String("node.id", node.ID))
	telemetry.ReportEvent(ctx, "Created sandbox")

	// This is to compensate for the time it takes to start the instance
	// Otherwise it could cause the instance to expire before user has a chance to use it
	startTime = time.Now()
	endTime = startTime.Add(timeout)

	// The record carries the version the sandbox actually RUNS when the
	// orchestrator echoes it: the declared build version resolved through the
	// firecracker-versions flag at start and frozen for the sandbox's
	// lifetime. Version-gated paths branch on resolvedFCVersion — a resolved
	// version is exact, the declared fallback (old orchestrators) is only an
	// approximation of the running binary.
	recordFCVersion := placed.Response.GetResolvedFirecrackerVersion()
	resolvedFCVersion := recordFCVersion != ""
	if !resolvedFCVersion {
		recordFCVersion = sbxData.Build.FirecrackerVersion
	}

	sbx = sandbox.NewSandbox(
		sandboxID,
		sbxData.TemplateID,
		consts.ClientID,
		&sbxData.Alias,
		executionID,
		team.ID,
		sbxData.Build.ID,
		sbxData.Metadata,
		time.Duration(team.Limits.MaxLengthHours)*time.Hour,
		startTime,
		endTime,
		vcpu,
		*sbxData.Build.TotalDiskSizeMb,
		sbxData.Build.RamMb,
		sbxData.Build.KernelVersion,
		recordFCVersion,
		*sbxData.Build.EnvdVersion,
		node.ID,
		node.ClusterID,
		sbxData.AutoPause,
		sbxData.AutoPauseFilesystemOnly,
		sbxData.AutoResume,
		sbxData.EnvdAccessToken,
		sbxData.AllowInternetAccess,
		sbxData.BaseTemplateID,
		sbxDomain,
		sbxData.Network,
		trafficAccessToken,
		nodemanager.ConvertOrchestratorMountsToDatabaseMounts(sbxData.VolumeMounts),
		sbxData.Iam,
	)
	sbx.WorkloadType = sbxData.Workload.Type
	sbx.WorkloadID = sbxData.Workload.ID
	sbx.WorkloadRevision = sbxData.Workload.Revision
	sbx.FirecrackerVersionResolved = resolvedFCVersion
	sbx.NetworkPlacement = placed.Response.GetNetworkPlacement()
	sbx.PausedTTL = sbxData.PausedTTL
	sbx.PausedTTLStored = sbxData.PausedTTLStored
	sbx.DiskContentMB = diskContentMB(*sbxData.Build.TotalDiskSizeMb, sbxData.Build.FreeDiskSizeMb)
	sbx.DiskResizes = openDiskResizes(sbxData.Build.DiskResizesMb)
	if sbxRequest.GrowDiskToMb != nil {
		sbx = startedWithGrownDisk(ctx, sbx, growDiskToMB, placed.Response)
	}
	sbx.MaxVCpu = ut.FromPtr(sbxData.Build.MaxVcpu)
	sbx.MaxMemoryMB = ut.FromPtr(sbxData.Build.MaxRamMb)
	if sbxData.Build.MaxRamMb != nil && memoryKnown {
		// Set whenever the size is known, boot RAM included, so a record that
		// lost the field reads as unknown and its pause records no size.
		sbx.MemoryMB = memoryMB
	}
	if shrinkToMB > 0 && sbxData.Build.MaxRamMb != nil && memoryKnown {
		sbx.MemoryMB = shrinkResult(ctx, memoryMB, shrinkToMB, placed.Response, placed.Response != nil && placed.Response.MemoryMb != nil, !isResume)
	}
	if opts.memoryMB != nil && memoryKnown && bootsBelowRecorded(sbxData.Build, !isResume, memoryMB) {
		// It booted at the size it named: nothing was left to give back.
		recordMemoryShrink(ctx, memoryShrinkShrunkFully, true)
	}
	// A node that shrank counts only the kept size, so a kill releases that, not the paused size.
	if charged := requirements.MemoryMiB; charged > sbx.TotalMemoryMB() && shrinkToMB == 0 {
		sbx.PlacedMemoryMB = charged
	}
	if names := placement.RequestFeatureNames(sbxRequest); len(names) > 0 {
		sbx.RequiredFeatures = names
	}

	// An orchestrator that predates the filesystem_boot field ignores it and
	// memory-restores; only the echo proves the demand was honored. Kill the
	// wrong-path VM on the node (the snapshot row is untouched) and fail loudly
	// rather than hand back a silent memory restore.
	if demandFilesystemBoot && !placed.Response.GetFilesystemBootApplied() {
		// Torn down synchronously: the 503 invites a retry, and an async kill
		// would race it with the sandbox ID still live on the node.
		killErr := o.removeStartedSandbox(ctx, node, sbx)
		if killErr != nil {
			logger.L().Error(ctx, "Error removing memory-restored sandbox after unhonored filesystem-boot demand",
				zap.Error(killErr),
				logger.WithSandboxID(sbx.SandboxID),
			)
		}

		return sandbox.Sandbox{}, &api.APIError{
			Code:      http.StatusServiceUnavailable,
			ErrorCode: ErrCodeFilesystemBootUnconfirmed,
			ClientMsg: "This cluster cannot resume without memory yet (memory: false); the resume was rolled back and the snapshot is untouched — retry shortly",
			Err:       fmt.Errorf("filesystem-boot demand for '%s' not confirmed by node %s", sandboxID, node.ID),
		}
	}

	// Before the record exists, so no run end can stamp ahead of it. Without
	// it a failed stamp would leave the previous pause's expiry, and the
	// sandbox would be deleted right after this run.
	if isResume {
		if err := o.boundPausedExpiry(ctx, sbx); err != nil {
			// Torn down synchronously: the 503 invites a retry, and an async
			// kill would race it with the sandbox ID still live on the node.
			killErr := o.removeStartedSandbox(ctx, node, sbx)
			if killErr != nil {
				logger.L().Error(ctx, "Error removing resumed sandbox after its expiry bound failed",
					zap.Error(killErr),
					logger.WithSandboxID(sbx.SandboxID),
				)
			}

			// A retry would only find the snapshot gone again.
			if errors.Is(err, errPausedSnapshotDeleted) {
				return sandbox.Sandbox{}, &api.APIError{
					Code:      http.StatusNotFound,
					ClientMsg: utils.SandboxNotFoundMsg(sandboxID),
					Err:       fmt.Errorf("the snapshot of '%s' was deleted during its resume: %w", sandboxID, err),
				}
			}

			return sandbox.Sandbox{}, &api.APIError{
				Code:      http.StatusServiceUnavailable,
				ClientMsg: "Failed to resume sandbox, retry shortly",
				Err:       fmt.Errorf("failed to bound the paused expiry of '%s': %w", sandboxID, err),
				Retryable: apierrors.CanRetry,
			}
		}
	}

	sbx.RunAnalytics = o.runAnalytics(ctx, sbx, creationMeta)

	err = o.sandboxStore.Add(ctx, sbx, &creationMeta)
	if err != nil {
		telemetry.ReportError(ctx, "failed to add sandbox to store", err)

		// Clean up the sandbox from the node
		// Copy to a new variable to avoid race conditions
		sbxToRemove := sbx
		report := func(killErr error) {
			if killErr != nil {
				logger.L().Error(ctx, "Error removing sandbox",
					zap.Error(killErr),
					logger.WithSandboxID(sbxToRemove.SandboxID),
					zap.String("kill_reason", sandbox.KillReasonUnknown.String()),
				)
			}
		}
		// The caller of a start with a larger disk starts the sandbox again
		// without it, and the node's delete does not tell the two runs apart.
		if opts.diskSizeMB > 0 {
			report(o.removeStartedSandbox(ctx, node, sbxToRemove))
		} else {
			go func() {
				_, _, killErr := o.removeSandboxFromNode(
					context.WithoutCancel(ctx),
					&sbxToRemove,
					sandbox.RemoveOpts{Action: sandbox.StateActionKill, Reason: sandbox.KillReasonUnknown},
				)
				report(killErr)
			}()
		}

		return sandbox.Sandbox{}, &api.APIError{
			Code:      http.StatusInternalServerError,
			ClientMsg: "Failed to create sandbox",
			Err:       fmt.Errorf("failed to add sandbox to store: %w", err),
			Retryable: apierrors.NoRetry,
		}
	}

	return sbx, nil
}

// maybeRemapResumeOriginNode repoints the snapshot's origin_node_id to the
// fallback node a resume timed out on. Pinning the next resume attempt to avoid
// re-pulling the snapshot onto another node and spraying load across the cluster
//
// It only acts on placement timeouts (warmedNode is nil otherwise), and only
// when the warming node differs from the origin we already tried. The write runs
// on a detached context because the request context is already past its deadline
// (that is why placement timed out).
func (o *Orchestrator) maybeRemapResumeOriginNode(ctx context.Context, sandboxID string, team *teamtypes.Team, originNodeID *string, warmedNode *nodemanager.Node) {
	if warmedNode == nil {
		return
	}

	newNode := warmedNode
	if originNodeID != nil && *originNodeID == newNode.ID {
		return
	}

	// The request context is already past its deadline (that is why placement
	// timed out), so detach it for everything below: the feature-flag read, the
	// DB write, cache invalidation, the counter, and logging would all otherwise
	// observe a cancelled context.
	detached, done := sandbox.Detach(ctx)
	defer done()
	wctx, cancel := context.WithTimeout(detached, 5*time.Second)
	defer cancel()

	if !o.featureFlagsClient.BoolFlag(wctx, featureflags.ResumeOriginNodeRemapFlag, featureflags.TeamContext(team.ID.String()), featureflags.SandboxContext(sandboxID)) {
		return
	}

	if err := o.sqlcDB.UpdateSnapshotOriginNode(wctx, queries.UpdateSnapshotOriginNodeParams{
		OriginNodeID: newNode.ID,
		SandboxID:    sandboxID,
	}); err != nil {
		logger.L().Warn(wctx, "failed to remap resume origin node",
			zap.Error(err),
			logger.WithSandboxID(sandboxID),
		)

		return
	}

	// Drop the cached snapshot so the next resume reads the new origin node.
	o.snapshotCache.Invalidate(wctx, sandboxID)
	o.resumeOriginNodeRemapCounter.Add(wctx, 1, metric.WithAttributes(telemetry.WithTeamID(team.TeamID())), withCluster(newNode.ClusterID))

	oldNodeID := ""
	if originNodeID != nil {
		oldNodeID = *originNodeID
	}

	logger.L().Info(wctx, "remapped resume origin node to the node a previous resume timed out on",
		logger.WithSandboxID(sandboxID),
		zap.String("old_origin_node_id", oldNodeID),
		zap.String("new_origin_node_id", newNode.ID),
	)
}

// resolveCPURequirement builds the CPU constraint placement filters nodes with.
//
// A memory restore may move to the newer models IsCompatibleWith treats as
// supersets. A cold boot (any start from a filesystem-only build, including a
// sandbox created from a memory:false snapshot template, or a memory:false
// resume) is instead confined to one CPU model, keeping it on a single
// generation while that path is unproven across them. FsOnlyResumeCPUModelFlag
// names the model, and empty returns cold boots to the shared rule.
//
// ExtraCompatibleNodeModelsFlag adds model pairs to the shared rule for every
// placement; the pin still narrows on top of them.
func (o *Orchestrator) resolveCPURequirement(ctx context.Context, sandboxID string, team *teamtypes.Team, sbxData SandboxMetadata) placement.CPURequirement {
	requirement := placement.CPURequirement{
		Build: builds.ToMachineInfo(sbxData.Build),
		ExtraNodeModels: featureflags.GetExtraCompatibleNodeModels(ctx, o.featureFlagsClient,
			featureflags.TeamContext(team.ID.String()),
			featureflags.SandboxContext(sandboxID),
			featureflags.ClusterContext(clusters.WithClusterFallback(team.ClusterID)),
		),
	}

	coldBoot := sbxData.FilesystemOnlySnapshot || sbxData.Build.FilesystemOnly || sbxData.FilesystemBoot
	if !coldBoot {
		return requirement
	}

	requirement.PinnedModel = o.featureFlagsClient.StringFlag(ctx, featureflags.FsOnlyResumeCPUModelFlag,
		featureflags.TeamContext(team.ID.String()),
		featureflags.SandboxContext(sandboxID),
		featureflags.ClusterContext(clusters.WithClusterFallback(team.ClusterID)),
	)

	return requirement
}

// resolveHostIsolation builds the host-partition constraint placement filters
// candidates with. The origin is the build's cluster host: the node a template
// build ran on, or — because a pause copies its origin node into the snapshot's
// build row — the node a snapshot was taken on. A build with no recorded host
// lands on the non-isolated side.
func (o *Orchestrator) resolveHostIsolation(ctx context.Context, sandboxID string, team *teamtypes.Team, sbxData SandboxMetadata) placement.HostIsolation {
	return placement.HostIsolation{
		Hosts: featureflags.GetIsolatedSchedulingHosts(ctx, o.featureFlagsClient,
			featureflags.TeamContext(team.ID.String()),
			featureflags.SandboxContext(sandboxID),
			featureflags.ClusterContext(clusters.WithClusterFallback(team.ClusterID)),
		),
		OriginHost: ut.FromPtr(sbxData.Build.ClusterNodeID),
	}
}

func (o *Orchestrator) generateRequiredNodeLabels(ctx context.Context, sandboxID string, team *teamtypes.Team, sbxData SandboxMetadata) ([]string, bool) {
	labelFilteringEnabled := o.featureFlagsClient.BoolFlag(ctx, featureflags.SandboxLabelBasedSchedulingFlag, featureflags.TeamContext(team.ID.String()), featureflags.SandboxContext(sandboxID))
	if !labelFilteringEnabled {
		return nil, false
	}

	// if the team doesn't require a specific label, we default to "default",
	// which corresponds to all unoptimized nodes (nodes that don't expect
	// high cpu, high memory, long lifespan, etc)
	allLabels := append([]string{}, team.SandboxSchedulingLabels...)
	if len(allLabels) == 0 {
		allLabels = append(allLabels, "default")
	}

	clusterID := clusters.WithClusterFallback(team.ClusterID)
	volumeFilteringEnabled := o.featureFlagsClient.BoolFlag(ctx,
		featureflags.SandboxVolumeLabelBasedSchedulingFlag,
		featureflags.TeamContext(team.ID.String()),
		featureflags.ClusterContext(clusterID),
		featureflags.SandboxContext(sandboxID),
	)

	if volumeFilteringEnabled {
		for _, mount := range sbxData.VolumeMounts {
			label := internal.MakeVolumeTypeLabel(mount.GetType())
			allLabels = append(allLabels, label)
		}
	}

	return allLabels, labelFilteringEnabled
}
