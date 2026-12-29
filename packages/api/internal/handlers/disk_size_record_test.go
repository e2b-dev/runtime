package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"

	analyticscollector "github.com/e2b-dev/infra/packages/api/internal/analytics_collector"
	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	orchestratorgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

const (
	testSnapshotKeyPrefix = "snapshot:last:v2:"
	testTemplateKeyPrefix = "template:info:"
)

type silentCollector struct {
	analyticscollector.AnalyticsCollectorClient
}

func (silentCollector) InstanceStopped(context.Context, *analyticscollector.InstanceStoppedEvent, ...grpc.CallOption) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

// runSandbox puts a running sandbox behind the API's own pause and resume, on
// the fixture's store and database. Only the node is a fake.
func (f killFixture) runSandbox(t *testing.T, client orchestratorgrpc.SandboxServiceClient, flags *featureflags.Client) sandbox.Sandbox {
	t.Helper()

	node := nodemanager.NewTestNode("test-node", "ready", 0, 4)
	node.ClusterID = consts.LocalClusterID
	node.SetSandboxClient(client)
	f.api.featureFlags = flags
	f.api.templateSpawnCounter = testSpawnCounter(t)
	o, err := orchestrator.NewTestOrchestratorForPauseAndResume(f.store, f.db.SqlcClient, f.api.snapshotCache, flags, analyticscollector.NewAnalyticsWithClient(silentCollector{}), node)
	require.NoError(t, err)
	f.api.orchestrator = o

	sbx := sandbox.Sandbox{
		SandboxID: "i" + id.Generate(), TemplateID: f.base, BaseTemplateID: f.base, ExecutionID: uuid.NewString(), TeamID: f.teamID,
		BuildID: testutils.CreateTestBuild(t, t.Context(), f.db, f.base, dbtypes.BuildStatusGroupReady), Metadata: map[string]string{"owner": "test"},
		MaxInstanceLength: time.Hour, StartTime: time.Now().Add(-time.Minute), EndTime: time.Now().Add(30 * time.Minute),
		VCpu: 2, RamMB: 512, TotalDiskSizeMB: 1024, DiskContentMB: 1024, AutoPause: true,
		KernelVersion: "vmlinux-6.1.102", FirecrackerVersion: "v1.12.1_210cbac", EnvdVersion: "0.5.0",
		NodeID: "test-node", State: sandbox.StateRunning,
	}
	require.NoError(t, f.store.Add(t.Context(), sbx, nil))

	return sbx
}

// startingAndStoppingNode knows nothing of disk sizes.
type startingAndStoppingNode struct {
	orchestratorgrpc.SandboxServiceClient

	mu     sync.Mutex
	starts int
}

func (n *startingAndStoppingNode) Update(context.Context, *orchestratorgrpc.SandboxUpdateRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (n *startingAndStoppingNode) Pause(_ context.Context, req *orchestratorgrpc.SandboxPauseRequest, _ ...grpc.CallOption) (*orchestratorgrpc.SandboxPauseResponse, error) {
	return &orchestratorgrpc.SandboxPauseResponse{FilesystemOnly: req.GetFilesystemOnly()}, nil
}

func (n *startingAndStoppingNode) Checkpoint(context.Context, *orchestratorgrpc.SandboxCheckpointRequest, ...grpc.CallOption) (*orchestratorgrpc.SandboxCheckpointResponse, error) {
	return &orchestratorgrpc.SandboxCheckpointResponse{}, nil
}

func (n *startingAndStoppingNode) Create(context.Context, *orchestratorgrpc.SandboxCreateRequest, ...grpc.CallOption) (*orchestratorgrpc.SandboxCreateResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.starts++

	return &orchestratorgrpc.SandboxCreateResponse{}, nil
}

// dropDiskResizes rewrites a cached entry as a replica that knows neither the
// build's disk_resizes_mb nor the format that marks it leaves it.
func (f killFixture) dropDiskResizes(t *testing.T, key, buildField string) {
	t.Helper()

	data, err := f.api.redisClient.Get(t.Context(), key).Bytes()
	require.NoError(t, err)
	var entry map[string]any
	require.NoError(t, json.Unmarshal(data, &entry))
	build, ok := entry[buildField].(map[string]any)
	require.True(t, ok, string(data))
	require.Contains(t, build, "DiskResizesMb")
	delete(build, "DiskResizesMb")
	format, ok := entry["format"].(float64)
	require.True(t, ok, string(data))
	entry["format"] = format - 1
	data, err = json.Marshal(entry)
	require.NoError(t, err)
	require.NoError(t, f.api.redisClient.Set(t.Context(), key, data, time.Minute).Err())
}

// A process that does not resize disks itself keeps what one that does put on
// record: through rewrites of the running record, a pause, its caches and a
// resume, and into a sandbox started from a snapshot template or a fork.
func TestDiskSizeRecord_OutlastsAProcessThatDoesNotResize(t *testing.T) {
	t.Parallel()

	const contentMB, totalMB = int64(1024), int64(4096)
	unfinished := []sandbox.DiskResize{{SizeMB: totalMB}}
	requireKept := func(t *testing.T, sbx sandbox.Sandbox, what string) {
		t.Helper()

		assert.Equal(t, totalMB, sbx.TotalDiskSizeMB, what)
		assert.Equal(t, contentMB, sbx.DiskContentMB, what)
		assert.Equal(t, unfinished, sbx.DiskResizes, what)
	}

	for name, filesystemOnly := range map[string]bool{"with its memory": false, "without its memory": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newKillFixture(t)
			flags, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })
			sbx := f.runSandbox(t, &startingAndStoppingNode{}, flags)
			_, err = f.store.Update(t.Context(), f.teamID, sbx.SandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
				sbx.TotalDiskSizeMB, sbx.DiskResizes = totalMB, unfinished

				return sbx, nil
			})
			require.NoError(t, err)

			extended, apiErr := f.api.orchestrator.KeepAliveFor(t.Context(), f.teamID, sbx.SandboxID, 45*time.Minute, false)
			require.Nil(t, apiErr)
			requireKept(t, *extended, "a new timeout")

			template, err := f.api.orchestrator.CreateSnapshotTemplate(t.Context(), f.teamID, sbx.SandboxID, orchestrator.SnapshotTemplateOpts{Tag: id.DefaultTag})
			require.NoError(t, err)
			stored, err := f.store.Get(t.Context(), f.teamID, sbx.SandboxID)
			require.NoError(t, err)
			requireKept(t, stored, "a checkpoint")

			child := createSandboxParams{NewSandbox: api.NewSandbox{TemplateID: template.TemplateID}}
			started, apiErr := f.api.startNewSandbox(t.Context(), f.team, child)
			require.Nil(t, apiErr)
			requireKept(t, *started, "a start from the template")
			f.dropDiskResizes(t, testTemplateKeyPrefix+"{"+template.TemplateID+"}:default", "build")
			started, apiErr = f.api.startNewSandbox(t.Context(), f.team, child)
			require.Nil(t, apiErr)
			requireKept(t, *started, "a start from an entry an older replica cached")

			fork, err := f.api.orchestrator.CreateForkCheckpoint(t.Context(), f.teamID, sbx.SandboxID)
			require.NoError(t, err)
			started, apiErr = f.api.startSandboxFromBuild(t.Context(), f.team, createSandboxParams{}, sandboxSource{envID: fork.EnvID, build: fork.Build, forkConfig: &fork.Config})
			require.Nil(t, apiErr)
			requireKept(t, *started, "a fork")

			require.Nil(t, f.api.pauseSandbox(t.Context(), f.teamID, sbx.SandboxID, pauseOptions{filesystemOnly: filesystemOnly}))
			_, err = f.api.snapshotCache.Get(t.Context(), sbx.SandboxID)
			require.NoError(t, err)
			f.dropDiskResizes(t, testSnapshotKeyPrefix+sbx.SandboxID, "env_build")
			resumed, apiErr := f.api.startSandboxInternal(t.Context(), sbx.SandboxID, time.Hour, f.team, f.api.buildResumeSandboxData(sbx.SandboxID, nil, nil), &http.Header{}, true, false, nil)
			require.Nil(t, apiErr)
			requireKept(t, resumed, "a pause and a resume")
		})
	}
}
