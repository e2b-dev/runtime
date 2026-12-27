package orchestrator

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/posthog/posthog-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
)

func TestSbxStopTime(t *testing.T) {
	t.Parallel()

	now := time.Now()

	tests := []struct {
		name      string
		startTime time.Time
		endTime   time.Time
		ranUntil  time.Time
		want      time.Time
	}{
		{
			// Normal kill/pause before timeout: StartRemoving already moved
			// EndTime to now for non-expired sandboxes; stop time is now.
			name:      "end time in the future",
			startTime: now.Add(-time.Hour),
			endTime:   now.Add(time.Hour),
			want:      now,
		},
		{
			// Late eviction of a stale record
			name:      "end time long past",
			startTime: now.Add(-30 * 24 * time.Hour),
			endTime:   now.Add(-30*24*time.Hour + time.Hour),
			want:      now.Add(-30*24*time.Hour + time.Hour),
		},
		{
			name:      "end time just passed",
			startTime: now.Add(-time.Hour),
			endTime:   now.Add(-time.Minute),
			want:      now.Add(-time.Minute),
		},
		{
			name:      "a node answered for it hours past its end time, and not since",
			startTime: now.Add(-72 * time.Hour),
			endTime:   now.Add(-72*time.Hour + 5*time.Minute),
			ranUntil:  now.Add(-3 * time.Hour),
			want:      now.Add(-3 * time.Hour),
		},
		{
			name:      "a node answered for it before its end time only",
			startTime: now.Add(-72 * time.Hour),
			endTime:   now.Add(-time.Hour),
			ranUntil:  now.Add(-2 * time.Hour),
			want:      now.Add(-time.Hour),
		},
		{
			name:      "a node's answer stamped by a clock ahead of this one",
			startTime: now.Add(-72 * time.Hour),
			endTime:   now.Add(-time.Hour),
			ranUntil:  now.Add(time.Minute),
			want:      now,
		},
		{
			// Clock skew: record starts in the future.
			name:      "start time in the future",
			startTime: now.Add(time.Hour),
			endTime:   now.Add(2 * time.Hour),
			want:      now.Add(time.Hour),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sbx := sandbox.Sandbox{StartTime: tt.startTime, EndTime: tt.endTime, RanUntil: tt.ranUntil}
			got := sbxStopTime(sbx, now)
			require.True(t, tt.want.Equal(got), "want %v, got %v", tt.want, got)
			require.GreaterOrEqual(t, got.Sub(tt.startTime), time.Duration(0), "duration must never be negative")
		})
	}
}

func TestSbxStopTime_CorruptEndTime(t *testing.T) {
	t.Parallel()

	now := time.Now()
	start := now.Add(-30 * 24 * time.Hour)

	tests := []struct {
		name    string
		endTime time.Time
	}{
		{
			name:    "end time before start time",
			endTime: start.Add(-55 * time.Second),
		},
		{
			name:    "end time equal to start time",
			endTime: start,
		},
		{
			name:    "zero end time",
			endTime: time.Time{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sbx := sandbox.Sandbox{StartTime: start, EndTime: tt.endTime}
			got := sbxStopTime(sbx, now)

			// Corrupt record must be zero: stop time collapses to StartTime.
			require.True(t, start.Equal(got), "want StartTime %v, got %v", start, got)
			require.Zero(t, got.Sub(sbx.StartTime), "duration must be zero for corrupt records")
		})
	}
}

func TestCreatedInstancePropertiesEgressProxy(t *testing.T) {
	t.Parallel()

	const (
		proxyAddress  = "proxy.example.com:1080"
		proxyUsername = "proxy-user"
		proxyPassword = "proxy-secret"
	)

	tests := []struct {
		name        string
		network     *types.SandboxNetworkConfig
		wantAny     bool
		wantAuthSet bool
		wantAuth    bool
	}{
		{
			name: "no network config",
		},
		{
			name:    "no egress config",
			network: &types.SandboxNetworkConfig{},
		},
		{
			name:    "egress without proxy",
			network: &types.SandboxNetworkConfig{Egress: &types.SandboxNetworkEgressConfig{}},
		},
		{
			name: "proxy without credentials",
			network: &types.SandboxNetworkConfig{Egress: &types.SandboxNetworkEgressConfig{
				EgressProxyAddress: proxyAddress,
			}},
			wantAny:     true,
			wantAuthSet: true,
		},
		{
			name: "proxy with credentials",
			network: &types.SandboxNetworkConfig{Egress: &types.SandboxNetworkEgressConfig{
				EgressProxyAddress:  proxyAddress,
				EgressProxyUsername: proxyUsername,
				EgressProxyPassword: proxyPassword,
			}},
			wantAny:     true,
			wantAuthSet: true,
			wantAuth:    true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			props := createdInstanceProperties(
				posthog.NewProperties(),
				sandbox.Sandbox{Network: tt.network},
				sandbox.CreationMetadata{},
				0,
			)

			assert.Equal(t, tt.wantAny, props["egress_proxy"])

			if tt.wantAuthSet {
				assert.Equal(t, tt.wantAuth, props["egress_proxy_auth"])
			} else {
				assert.NotContains(t, props, "egress_proxy_auth")
			}

			// The endpoint and the credentials must never leave the cluster.
			for key, value := range props {
				assert.NotContains(t, fmt.Sprint(value), proxyAddress, "property %q leaks the proxy address", key)
				assert.NotContains(t, fmt.Sprint(value), proxyUsername, "property %q leaks the proxy username", key)
				assert.NotContains(t, fmt.Sprint(value), proxyPassword, "property %q leaks the proxy password", key)
			}
		})
	}
}

type memoryRecordingCollector struct {
	analyticscollector.AnalyticsCollectorClient

	started *analyticscollector.InstanceStartedEvent
	stopped *analyticscollector.InstanceStoppedEvent
}

func (r *memoryRecordingCollector) InstanceStarted(_ context.Context, in *analyticscollector.InstanceStartedEvent, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	r.started = in

	return &emptypb.Empty{}, nil
}

func (r *memoryRecordingCollector) InstanceStopped(_ context.Context, in *analyticscollector.InstanceStoppedEvent, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	r.stopped = in

	return &emptypb.Empty{}, nil
}

// Usage is billed from the stop event's ram_mb, so a sandbox that grew above
// boot RAM reports the whole memory it ran with.
func TestAnalyticsReportsTheWholeMemory(t *testing.T) {
	t.Parallel()

	posthog, err := analyticscollector.NewPosthogClient(t.Context(), "")
	require.NoError(t, err)
	rec := &memoryRecordingCollector{}
	o := &Orchestrator{posthogClient: posthog, analytics: analyticscollector.NewAnalyticsWithClient(rec)}

	start := time.Now().Add(-time.Minute)
	for _, tt := range []struct {
		memoryMB int64
		want     int64
	}{{memoryMB: 0, want: 1024}, {memoryMB: 3072, want: 3072}} {
		sbx := sandbox.Sandbox{SandboxID: "sbx-1", TeamID: uuid.New(), ExecutionID: uuid.NewString(), RamMB: 1024, MemoryMB: tt.memoryMB, StartTime: start, EndTime: start.Add(time.Hour)}

		o.analyticsInsert(t.Context(), sbx)
		o.analyticsRemove(t.Context(), sbx, sandbox.StateActionKill)

		require.NotNil(t, rec.started)
		require.NotNil(t, rec.stopped)
		assert.Equal(t, tt.want, rec.started.GetRamMb())
		assert.Equal(t, tt.want, rec.stopped.GetRamMb())
	}
}

// asSent is how PostHog receives properties: as JSON.
func asSent(t *testing.T, props posthog.Properties) map[string]any {
	t.Helper()

	data, err := json.Marshal(props)
	require.NoError(t, err)
	var sent map[string]any
	require.NoError(t, json.Unmarshal(data, &sent))

	return sent
}

// The one event that reports a whole run carries every property the start
// event carries, with the same values, even though the start-only ones pass
// through the stored record; a property added to the start event but not
// kept for the run's end fails here.
func TestRunEventCarriesEveryCreatedInstanceProperty(t *testing.T) {
	t.Parallel()

	posthogClient, err := analyticscollector.NewPosthogClient(t.Context(), "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = posthogClient.Close() })

	header := http.Header{}
	header.Set("lang", "python")
	header.Set("package_version", "2.32.0")
	header.Set("User-Agent", "e2b-python-sdk/2.32.0 e2b-cli/1.0.5")
	meta := sandbox.CreationMetadata{IsResume: true, RequestHeader: header, MCPServerNames: []string{"github"}}
	startDuration := 1500 * time.Millisecond

	for _, tt := range []struct {
		name  string
		alias string
	}{
		{name: "with alias", alias: "base"},
		{name: "empty alias", alias: ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			alias := tt.alias
			sbx := sandbox.Sandbox{
				SandboxID:   "sbx-1",
				ExecutionID: uuid.NewString(),
				TeamID:      uuid.New(),
				TemplateID:  "template-1",
				Alias:       &alias,
				NodeID:      "node-1",
				VCpu:        2,
				RamMB:       512,
				StartTime:   time.Now().UTC(),
				Network: &types.SandboxNetworkConfig{
					Egress: &types.SandboxNetworkEgressConfig{
						EgressProxyAddress:  "proxy.example.com:1080",
						EgressProxyUsername: "proxy-user",
						EgressProxyPassword: "proxy-secret",
						EgressProxyTLS:      &types.SandboxEgressProxyTLSConfig{Enabled: true},
					},
				},
				VolumeMounts: []*types.SandboxVolumeMountConfig{
					{ID: "vol-1", Name: "data", Path: "/mnt/data"},
				},
			}

			want := createdInstanceProperties(posthogClient.GetPackageToPosthogProperties(&header), sbx, meta, startDuration).
				Set("state_action", sandbox.StateActionPause.Name).
				Set("duration", 12.5)

			defaultPackageProps := posthogClient.GetPackageToPosthogProperties(&http.Header{})
			sbx.RunAnalytics = &sandbox.RunAnalytics{
				ExecutionID: sbx.ExecutionID,
				StartedAt:   time.Now().UTC(),
				Properties: compactRunProperties(
					startProperties(posthogClient.GetPackageToPosthogProperties(&header), sbx, meta, startDuration),
					defaultPackageProps,
				),
			}
			assert.NotContains(t, sbx.RunAnalytics.Properties, "browser")
			assert.NotContains(t, sbx.RunAnalytics.Properties, "os")

			data, err := json.Marshal(sbx)
			require.NoError(t, err)
			var stored sandbox.Sandbox
			require.NoError(t, json.Unmarshal(data, &stored))

			// Mid-run mutations to mutable fields must not overwrite the start-time values.
			stored.NodeID = "node-migrated"
			stored.Network = nil

			run, ok := endReportsStart(stored)
			require.True(t, ok)
			got := runEventProperties(
				defaultPackageProps,
				run, stored, sandbox.StateActionPause, 12.5,
			)

			assert.Equal(t, asSent(t, want), asSent(t, got))
		})
	}
}

func TestCompactRunPropertiesCapsLongHeaders(t *testing.T) {
	t.Parallel()

	// Place a 3-byte UTF-8 rune across the maxRunAnalyticsStringBytes boundary.
	oversized := strings.Repeat("a", maxRunAnalyticsStringBytes-1) + "€tail"
	defaults := posthog.NewProperties().Set("browser", "").Set("lang", "")
	props := posthog.NewProperties().
		Set("browser", "").
		Set("lang", "python").
		Set("node_id", "").
		Set("user_agent", oversized).
		Set("mcp_servers", []string{"ok", oversized}).
		Set("resume", true)

	got := compactRunProperties(props, defaults)

	assert.NotContains(t, got, "browser")
	assert.Contains(t, got, "node_id")
	assert.Equal(t, "python", got["lang"])
	assert.Equal(t, true, got["resume"])

	ua, ok := got["user_agent"].(string)
	require.True(t, ok)
	assert.LessOrEqual(t, len(ua), maxRunAnalyticsStringBytes)
	assert.True(t, utf8.ValidString(ua))
	assert.Equal(t, strings.Repeat("a", maxRunAnalyticsStringBytes-1), ua)

	mcp, ok := got["mcp_servers"].([]string)
	require.True(t, ok)
	require.Len(t, mcp, 2)
	assert.Equal(t, "ok", mcp[0])
	assert.LessOrEqual(t, len(mcp[1]), maxRunAnalyticsStringBytes)
	assert.True(t, utf8.ValidString(mcp[1]))
}

func TestEndReportsStartOnlyForItsOwnExecution(t *testing.T) {
	t.Parallel()

	executionID := uuid.NewString()
	for _, tt := range []struct {
		name        string
		executionID string
		run         *sandbox.RunAnalytics
		want        bool
	}{
		{name: "start reported when it happened", executionID: executionID, run: nil, want: false},
		{name: "values of an earlier execution", executionID: executionID, run: &sandbox.RunAnalytics{ExecutionID: uuid.NewString()}, want: false},
		{name: "empty execution IDs do not match", executionID: "", run: &sandbox.RunAnalytics{ExecutionID: ""}, want: false},
		{name: "this execution", executionID: executionID, run: &sandbox.RunAnalytics{ExecutionID: executionID}, want: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, ok := endReportsStart(sandbox.Sandbox{ExecutionID: tt.executionID, RunAnalytics: tt.run})
			assert.Equal(t, tt.want, ok)
		})
	}
}

// Only a team the flag names has its start held for the run's end, and the
// held values belong to the run being started.
func TestRunAnalyticsFollowsTheTeamFlag(t *testing.T) {
	t.Parallel()

	posthogClient, err := analyticscollector.NewPosthogClient(t.Context(), "")
	require.NoError(t, err)
	t.Cleanup(func() { _ = posthogClient.Close() })

	on, off := uuid.New(), uuid.New()
	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.SandboxRunAnalyticsEventFlag.Key()).
		VariationForAll(false).VariationForKey(featureflags.TeamKind, on.String(), true))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	o := &Orchestrator{featureFlagsClient: flags, posthogClient: posthogClient}
	meta := sandbox.CreationMetadata{IsResume: true}

	assert.Nil(t, o.runAnalytics(t.Context(), sandbox.Sandbox{TeamID: off, ExecutionID: uuid.NewString()}, meta))
	assert.Nil(t, (&Orchestrator{}).runAnalytics(t.Context(), sandbox.Sandbox{TeamID: on}, meta), "no flag client reports the start as it happens")

	defaultFlags, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
	require.NoError(t, err)
	defaultOrch := &Orchestrator{featureFlagsClient: defaultFlags, posthogClient: posthogClient}
	assert.NotNil(t, defaultOrch.runAnalytics(t.Context(), sandbox.Sandbox{TeamID: off, ExecutionID: uuid.NewString()}, meta), "unset flag defaults to one event per run")

	executionID := uuid.NewString()
	run := o.runAnalytics(t.Context(), sandbox.Sandbox{TeamID: on, ExecutionID: executionID}, meta)
	require.NotNil(t, run)
	assert.Equal(t, executionID, run.ExecutionID)
	assert.False(t, run.StartedAt.IsZero())
	assert.Equal(t, time.UTC, run.StartedAt.Location())
	assert.Equal(t, true, run.Properties["resume"])
}

type recordingPosthogClient struct {
	posthog.Client

	mu       sync.Mutex
	messages []posthog.Message
}

func (r *recordingPosthogClient) Enqueue(msg posthog.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.messages = append(r.messages, msg)

	return nil
}

func (r *recordingPosthogClient) Close() error {
	return nil
}

func (r *recordingPosthogClient) captures() []posthog.Capture {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []posthog.Capture
	for _, msg := range r.messages {
		if c, ok := msg.(posthog.Capture); ok {
			out = append(out, c)
		}
	}

	return out
}

func (r *recordingPosthogClient) groupIdentifies() []posthog.GroupIdentify {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []posthog.GroupIdentify
	for _, msg := range r.messages {
		if g, ok := msg.(posthog.GroupIdentify); ok {
			out = append(out, g)
		}
	}

	return out
}

// End-to-end check of emitCreatedInstancePosthog + analyticsRemove across a
// JSON round trip of the stored sandbox record.
func TestRunAnalyticsEndToEndPosthogEvents(t *testing.T) {
	t.Parallel()

	newOrchestrator := func(t *testing.T, flagOn bool, teamID uuid.UUID) (*Orchestrator, *recordingPosthogClient) {
		t.Helper()

		rec := &recordingPosthogClient{}
		posthogClient := analyticscollector.NewPosthogClientWithClient(rec)
		t.Cleanup(func() { _ = posthogClient.Close() })

		source := ldtestdata.DataSource()
		source.Update(source.Flag(featureflags.SandboxRunAnalyticsEventFlag.Key()).
			VariationForAll(false).VariationForKey(featureflags.TeamKind, teamID.String(), flagOn))
		flags, err := featureflags.NewClientWithDatasource(source)
		require.NoError(t, err)

		o := &Orchestrator{
			featureFlagsClient: flags,
			posthogClient:      posthogClient,
			analytics:          analyticscollector.NewAnalyticsWithClient(&memoryRecordingCollector{}),
		}

		return o, rec
	}

	roundTrip := func(t *testing.T, sbx sandbox.Sandbox) sandbox.Sandbox {
		t.Helper()

		data, err := json.Marshal(sbx)
		require.NoError(t, err)
		var out sandbox.Sandbox
		require.NoError(t, json.Unmarshal(data, &out))

		return out
	}

	header := http.Header{}
	header.Set("lang", "python")
	header.Set("User-Agent", "e2b-python-sdk/2.32.0")

	t.Run("flag on sends one created_instance at end timestamped at start", func(t *testing.T) {
		t.Parallel()

		teamID := uuid.New()
		o, rec := newOrchestrator(t, true, teamID)
		meta := sandbox.CreationMetadata{IsResume: true, TeamName: "team-on", RequestHeader: header}
		start := time.Now().UTC().Add(-15 * time.Second)
		sbx := sandbox.Sandbox{
			SandboxID:   "sbx-on",
			ExecutionID: uuid.NewString(),
			TeamID:      teamID,
			TemplateID:  "tpl-1",
			NodeID:      "node-initial",
			StartTime:   start,
			EndTime:     start.Add(time.Hour),
		}

		sbx.RunAnalytics = o.runAnalytics(t.Context(), sbx, meta)
		require.NotNil(t, sbx.RunAnalytics)
		startedAt := sbx.RunAnalytics.StartedAt

		o.emitCreatedInstancePosthog(t.Context(), sbx, meta, 200*time.Millisecond)
		require.Len(t, rec.groupIdentifies(), 1, "team is still identified at start")
		assert.Empty(t, rec.captures(), "start emits no capture event when flagged")

		stored := roundTrip(t, sbx)
		stored.NodeID = "node-after-move"
		o.analyticsRemove(t.Context(), stored, sandbox.StateActionPause)

		captures := rec.captures()
		require.Len(t, captures, 1)
		c := captures[0]
		assert.Equal(t, createdInstanceEvent, c.Event)
		assert.Equal(t, sbx.ExecutionID, c.Uuid)
		assert.True(t, startedAt.Equal(c.Timestamp), "want %v, got %v", startedAt, c.Timestamp)
		assert.Equal(t, "sandbox_sbx-on", c.DistinctId)
		assert.Equal(t, teamID.String(), c.Groups["team"])
		assert.Equal(t, sbx.NodeID, c.Properties["node_id"])
		assert.Equal(t, sandbox.StateActionPause.Name, c.Properties["state_action"])
		assert.Positive(t, c.Properties["duration"])
		assert.Equal(t, "python", c.Properties["lang"])
		assert.Contains(t, c.Properties, "browser")
		assert.Empty(t, c.Properties["browser"])
		assert.Equal(t, true, c.Properties["resume"])
	})

	t.Run("flag off sends created_instance at start and closed_instance at end", func(t *testing.T) {
		t.Parallel()

		teamID := uuid.New()
		o, rec := newOrchestrator(t, false, teamID)
		meta := sandbox.CreationMetadata{TeamName: "team-off", RequestHeader: header}
		start := time.Now().UTC().Add(-10 * time.Second)
		sbx := sandbox.Sandbox{
			SandboxID:   "sbx-off",
			ExecutionID: uuid.NewString(),
			TeamID:      teamID,
			TemplateID:  "tpl-1",
			StartTime:   start,
			EndTime:     start.Add(time.Hour),
		}

		sbx.RunAnalytics = o.runAnalytics(t.Context(), sbx, meta)
		require.Nil(t, sbx.RunAnalytics)

		o.emitCreatedInstancePosthog(t.Context(), sbx, meta, 200*time.Millisecond)
		o.analyticsRemove(t.Context(), roundTrip(t, sbx), sandbox.StateActionKill)

		captures := rec.captures()
		require.Len(t, captures, 2)
		assert.Equal(t, createdInstanceEvent, captures[0].Event)
		assert.True(t, captures[0].Timestamp.IsZero())
		assert.Equal(t, "closed_instance", captures[1].Event)
		assert.Equal(t, sandbox.StateActionKill.Name, captures[1].Properties["state_action"])
	})

	t.Run("execution mismatch falls back to closed_instance", func(t *testing.T) {
		t.Parallel()

		teamID := uuid.New()
		o, rec := newOrchestrator(t, true, teamID)
		start := time.Now().UTC().Add(-5 * time.Second)
		sbx := sandbox.Sandbox{
			SandboxID:   "sbx-mismatch",
			ExecutionID: uuid.NewString(),
			TeamID:      teamID,
			TemplateID:  "tpl-1",
			StartTime:   start,
			EndTime:     start.Add(time.Hour),
			RunAnalytics: &sandbox.RunAnalytics{
				ExecutionID: uuid.NewString(),
				StartedAt:   start,
				Properties:  map[string]any{"lang": "python"},
			},
		}

		o.analyticsRemove(t.Context(), roundTrip(t, sbx), sandbox.StateActionKill)

		captures := rec.captures()
		require.Len(t, captures, 1)
		assert.Equal(t, "closed_instance", captures[0].Event)
		assert.Equal(t, sandbox.StateActionKill.Name, captures[0].Properties["state_action"])
	})
}

// A sandbox's created line names the workload its creator named, and a
// sandbox whose creator named none names itself.
func TestLogSandboxCreatedNamesTheWorkload(t *testing.T) { //nolint:paralleltest // swaps the process-wide sandbox loggers
	core, logs := observer.New(zapcore.DebugLevel)
	sbxlogger.SetSandboxLoggerExternal(logger.NewTracedLoggerFromCore(core))
	sbxlogger.SetSandboxLoggerInternal(logger.NewTracedLoggerFromCore(core))
	t.Cleanup(func() {
		sbxlogger.SetSandboxLoggerExternal(logger.NewNopLogger())
		sbxlogger.SetSandboxLoggerInternal(logger.NewNopLogger())
	})

	logSandboxCreated(t.Context(), sandbox.Sandbox{SandboxID: "sbx-plain", TemplateID: "tpl", TeamID: uuid.New()})
	logSandboxCreated(t.Context(), sandbox.Sandbox{
		SandboxID:        "sbx-workload",
		TemplateID:       "tpl",
		TeamID:           uuid.New(),
		WorkloadType:     "batch",
		WorkloadID:       "job-1",
		WorkloadRevision: "7",
	})

	want := map[any]map[string]any{
		"sbx-plain":    {"workload_type": "sandbox", "workload_id": "sbx-plain", "workload_revision": ""},
		"sbx-workload": {"workload_type": "batch", "workload_id": "job-1", "workload_revision": "7"},
	}
	entries := logs.All()
	require.Len(t, entries, 4)
	for _, entry := range entries {
		fields := entry.ContextMap()
		require.Contains(t, want, fields["sandbox.id"])
		for key, value := range want[fields["sandbox.id"]] {
			assert.Equal(t, value, fields[key], "%s %s", entry.Message, key)
		}
	}
}
