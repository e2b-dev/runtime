package orchestrator

import (
	"context"
	"maps"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/posthog/posthog-go"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"google.golang.org/protobuf/types/known/timestamppb"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/middleware/otel/tracing"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	// reportTimeout is the timeout for the analytics report
	// This timeout is also set in the CloudRun for Analytics Collector, there it is 3 minutes.
	reportTimeout = 4 * time.Minute

	// createdInstanceEvent reports a sandbox start, or with the flag
	// SandboxRunAnalyticsEventFlag a whole run.
	createdInstanceEvent = "created_instance"

	// maxRunAnalyticsStringBytes bounds untrusted client-supplied header values
	// stored on the sandbox record inside RunAnalytics.Properties.
	maxRunAnalyticsStringBytes = 512
)

// diskSizeUnconfirmedCounter counts the sandboxes whose stopped event carries
// the last recorded disk size because a resize's outcome was never learned.
var diskSizeUnconfirmedCounter, _ = memoryMeter.Int64Counter("api.sandbox.disk_size_unconfirmed",
	metric.WithDescription("Number of stopped sandboxes whose final disk size could not be confirmed after a resize"))

// sbxStopTime returns the effective stop time, prevents stale record evicted late reporting incorrect data.
// A run past its end time counts only for as long as a node answered for it (see Sandbox.RanUntil).
func sbxStopTime(sbx sandbox.Sandbox, now time.Time) time.Time {
	if !sbx.EndTime.After(sbx.StartTime) {
		return sbx.StartTime
	}

	if stop := later(sbx.EndTime, sbx.RanUntil); stop.Before(now) {
		return stop
	}

	if now.Before(sbx.StartTime) {
		return sbx.StartTime
	}

	return now
}

func later(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}

	return a
}

// reportSandboxRemoved enqueues the run's PostHog event synchronously (in-memory
// enqueue, so pod shutdown cannot race an untracked goroutine before
// posthogClient.Close) and sends the gRPC InstanceStopped report asynchronously.
func (o *Orchestrator) reportSandboxRemoved(ctx context.Context, sbx sandbox.Sandbox, stateAction sandbox.StateAction) {
	stopTime := sbxStopTime(sbx, time.Now())
	duration := stopTime.Sub(sbx.StartTime).Seconds()

	o.emitRemovedInstancePosthog(ctx, sbx, stateAction, duration)
	go o.reportInstanceStopped(ctx, sbx, stopTime, duration)
}

func (o *Orchestrator) analyticsRemove(ctx context.Context, sbx sandbox.Sandbox, stateAction sandbox.StateAction) {
	stopTime := sbxStopTime(sbx, time.Now())
	duration := stopTime.Sub(sbx.StartTime).Seconds()

	o.emitRemovedInstancePosthog(ctx, sbx, stateAction, duration)
	o.reportInstanceStopped(ctx, sbx, stopTime, duration)
}

func (o *Orchestrator) emitRemovedInstancePosthog(ctx context.Context, sbx sandbox.Sandbox, stateAction sandbox.StateAction, duration float64) {
	if run, ok := endReportsStart(sbx); ok {
		o.posthogClient.CreateAnalyticsSandboxEventAt(
			ctx,
			sbx.TeamID.String(),
			sbx.SandboxID,
			createdInstanceEvent,
			runEventProperties(
				o.posthogClient.GetPackageToPosthogProperties(&http.Header{}),
				run, sbx, stateAction, duration,
			),
			run.StartedAt,
			run.ExecutionID,
		)

		return
	}

	o.posthogClient.CreateAnalyticsSandboxEvent(
		ctx,
		sbx.TeamID.String(),
		sbx.SandboxID,
		"closed_instance", posthog.NewProperties().
			Set("instance_id", sbx.SandboxID).
			Set("environment", sbx.TemplateID).
			Set("state_action", stateAction.Name).
			Set("duration", duration),
	)
}

func (o *Orchestrator) reportInstanceStopped(ctx context.Context, sbx sandbox.Sandbox, stopTime time.Time, duration float64) {
	ctx, cancel := context.WithTimeout(ctx, reportTimeout)
	defer cancel()

	diskSizeConfirmed := !sbx.DiskSizeInDoubt()
	if !diskSizeConfirmed {
		diskSizeUnconfirmedCounter.Add(ctx, 1)
	}

	_, err := o.analytics.InstanceStopped(ctx, &analyticscollector.InstanceStoppedEvent{
		TeamId:            sbx.TeamID.String(),
		EnvironmentId:     sbx.TemplateID,
		InstanceId:        sbx.SandboxID,
		ExecutionId:       sbx.ExecutionID,
		Timestamp:         timestamppb.New(stopTime),
		Duration:          float32(duration),
		CpuCount:          sbx.VCpu,
		RamMb:             sbx.TotalMemoryMB(),
		DiskSizeMb:        sbx.TotalDiskSizeMB,
		DiskSizeConfirmed: &diskSizeConfirmed,
	})
	if err != nil {
		logger.L().Error(ctx, "error sending Analytics event", zap.Error(err))
	}
}

func (o *Orchestrator) analyticsInsert(ctx context.Context, sandbox sandbox.Sandbox) {
	ctx, cancel := context.WithTimeout(ctx, reportTimeout)
	defer cancel()

	_, err := o.analytics.InstanceStarted(ctx, &analyticscollector.InstanceStartedEvent{
		InstanceId:    sandbox.SandboxID,
		ExecutionId:   sandbox.ExecutionID,
		EnvironmentId: sandbox.TemplateID,
		BuildId:       sandbox.BuildID.String(),
		TeamId:        sandbox.TeamID.String(),
		CpuCount:      sandbox.VCpu,
		RamMb:         sandbox.TotalMemoryMB(),
		DiskSizeMb:    sandbox.TotalDiskSizeMB,
		Timestamp:     timestamppb.Now(),
	})
	if err != nil {
		logger.L().Error(ctx, "Error sending Analytics event", zap.Error(err))
	}
}

func (o *Orchestrator) emitCreatedInstancePosthog(ctx context.Context, sbx sandbox.Sandbox, meta sandbox.CreationMetadata, startDuration time.Duration) {
	o.posthogClient.IdentifyAnalyticsTeam(ctx, sbx.TeamID.String(), meta.TeamName)

	// The run's end reports its start.
	if sbx.RunAnalytics != nil {
		return
	}

	props := createdInstanceProperties(
		o.posthogClient.GetPackageToPosthogProperties(&meta.RequestHeader),
		sbx, meta, startDuration,
	)

	o.posthogClient.CreateAnalyticsSandboxEvent(ctx, sbx.TeamID.String(), sbx.SandboxID, createdInstanceEvent, props)
}

// runAnalytics returns what the run's end needs to report its start as well,
// or nil when the team's start is reported as it happens. Called before the
// record is stored, so whichever API replica ends the run has it.
func (o *Orchestrator) runAnalytics(ctx context.Context, sbx sandbox.Sandbox, meta sandbox.CreationMetadata) *sandbox.RunAnalytics {
	if o.featureFlagsClient == nil ||
		!o.featureFlagsClient.BoolFlag(ctx, featureflags.SandboxRunAnalyticsEventFlag, featureflags.TeamContext(sbx.TeamID.String())) {
		return nil
	}

	var startDuration time.Duration
	if requestStartTime, ok := tracing.GetRequestStartTime(ctx); ok {
		startDuration = time.Since(requestStartTime)
	}

	return &sandbox.RunAnalytics{
		ExecutionID: sbx.ExecutionID,
		StartedAt:   time.Now().UTC(),
		Properties: compactRunProperties(
			startProperties(
				o.posthogClient.GetPackageToPosthogProperties(&meta.RequestHeader),
				sbx, meta, startDuration,
			),
			o.posthogClient.GetPackageToPosthogProperties(&http.Header{}),
		),
	}
}

// compactRunProperties omits keys that match defaults (reconstructed on emit)
// and caps client-supplied string lengths so untrusted request headers cannot
// bloat the stored sandbox record.
func compactRunProperties(props, defaults posthog.Properties) map[string]any {
	compacted := make(map[string]any, len(props))
	for k, v := range props {
		switch val := v.(type) {
		case string:
			if val == "" {
				if def, ok := defaults[k].(string); ok && def == "" {
					continue
				}
			}
			compacted[k] = truncateUTF8(val, maxRunAnalyticsStringBytes)
		case []string:
			trimmed := make([]string, len(val))
			for i, item := range val {
				trimmed[i] = truncateUTF8(item, maxRunAnalyticsStringBytes)
			}
			compacted[k] = trimmed
		default:
			compacted[k] = v
		}
	}

	return compacted
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}

	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}

	return s[:end]
}

// endReportsStart returns the start the run's end reports, if it reports one.
// Values left over from an earlier execution are not this run's.
func endReportsStart(sbx sandbox.Sandbox) (sandbox.RunAnalytics, bool) {
	if sbx.RunAnalytics == nil || sbx.ExecutionID == "" || sbx.RunAnalytics.ExecutionID != sbx.ExecutionID {
		return sandbox.RunAnalytics{}, false
	}

	return *sbx.RunAnalytics, true
}

// runEventProperties are the properties of the one event that reports a whole
// run: default SDK properties overlaid with the stored start properties, then
// the record properties, end action, and duration.
func runEventProperties(base posthog.Properties, run sandbox.RunAnalytics, sbx sandbox.Sandbox, stateAction sandbox.StateAction, duration float64) posthog.Properties {
	props := posthog.NewProperties()
	maps.Copy(props, base)
	maps.Copy(props, run.Properties)

	return recordProperties(props, sbx).
		Set("state_action", stateAction.Name).
		Set("duration", duration)
}

// createdInstanceProperties fills in the sandbox-specific properties of the
// created_instance event on top of the SDK properties parsed from the request
// header. Only the presence of an egress proxy is reported, never its endpoint
// or credentials.
func createdInstanceProperties(properties posthog.Properties, sbx sandbox.Sandbox, meta sandbox.CreationMetadata, startDuration time.Duration) posthog.Properties {
	return recordProperties(startProperties(properties, sbx, meta, startDuration), sbx)
}

// startProperties captures the created_instance properties that only the start
// knows, plus record fields that can mutate mid-run (NodeID via live migration
// and Network egress proxy via UpdateSandboxNetworkConfig), so a delayed run
// event still reports the creation-time state.
func startProperties(properties posthog.Properties, sbx sandbox.Sandbox, meta sandbox.CreationMetadata, startDuration time.Duration) posthog.Properties {
	props := properties.
		Set("resume", meta.IsResume).
		Set("node_id", sbx.NodeID).
		Set("egress_proxy", sbx.Network.HasEgressProxy())

	if sbx.Network.HasEgressProxy() {
		props = props.
			Set("egress_proxy_auth", sbx.Network.HasEgressProxyAuth()).
			Set("egress_proxy_tls", sbx.Network.HasEgressProxyTLS())
	}

	if startDuration > 0 {
		props = props.Set("start_time_ms", startDuration.Milliseconds())
	}

	if len(meta.MCPServerNames) > 0 {
		props = props.Set("mcp_servers", meta.MCPServerNames)
	}

	return props
}

// recordProperties adds the immutable created_instance properties read from
// the stored record.
func recordProperties(properties posthog.Properties, sbx sandbox.Sandbox) posthog.Properties {
	props := properties.
		Set("environment", sbx.TemplateID).
		Set("instance_id", sbx.SandboxID).
		Set("alias", sbx.Alias).
		Set("build_id", sbx.BuildID).
		Set("envd_version", sbx.EnvdVersion).
		Set("firecracker_version", sbx.FirecrackerVersion).
		Set("kernel_version", sbx.KernelVersion).
		Set("vcpu", sbx.VCpu).
		Set("ram_mb", sbx.TotalMemoryMB()).
		Set("total_disk_size_mb", sbx.TotalDiskSizeMB).
		Set("auto_pause", sbx.AutoPause)

	if len(sbx.VolumeMounts) > 0 {
		volumeNames := make([]string, 0, len(sbx.VolumeMounts))
		volumeIDs := make([]string, 0, len(sbx.VolumeMounts))
		for _, vol := range sbx.VolumeMounts {
			volumeNames = append(volumeNames, vol.Name)
			volumeIDs = append(volumeIDs, vol.ID)
		}
		props = props.
			Set("volume_names", volumeNames).
			Set("volume_ids", volumeIDs).
			Set("volume_count", len(sbx.VolumeMounts))
	}

	return props
}

func logSandboxCreated(ctx context.Context, sbx sandbox.Sandbox) {
	logMetadata := sbx.LoggerMetadata()

	endTimeStr := sbx.EndTime.Format("2006-01-02 15:04:05 -07:00")
	sbxlogger.E(logMetadata).Info(ctx, "Sandbox created", zap.String("end_time", endTimeStr))

	autoResumePolicy := "unset"
	if sbx.AutoResume != nil {
		autoResumePolicy = string(sbx.AutoResume.Policy)
	}

	sbxlogger.I(logMetadata).Info(
		ctx,
		"Sandbox created details",
		zap.String("end_time", endTimeStr),
		zap.String("auto_resume_policy", autoResumePolicy),
		zap.Bool("auto_pause", sbx.AutoPause),
		zap.String("template_id", sbx.BaseTemplateID),
	)
}

func (o *Orchestrator) handleNewlyCreatedSandbox(ctx context.Context, sbx sandbox.Sandbox, meta sandbox.CreationMetadata) {
	ctx, span := tracer.Start(ctx, "newly-created-sandbox-callback")
	defer span.End()

	// Calculate the time it took for the sandbox to start from request receipt
	var startDuration time.Duration
	if requestStartTime, ok := tracing.GetRequestStartTime(ctx); ok {
		startDuration = time.Since(requestStartTime)
	}

	o.analyticsInsert(ctx, sbx)
	o.emitCreatedInstancePosthog(ctx, sbx, meta, startDuration)
	o.teamMetricsObserver.Add(ctx, sbx.TeamID)
	o.createdCounter.Add(ctx, 1, metric.WithAttributes(telemetry.WithTeamID(sbx.TeamID.String())), withCluster(sbx.ClusterID))
	logSandboxCreated(ctx, sbx)
}
