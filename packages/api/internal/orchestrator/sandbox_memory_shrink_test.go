package orchestrator

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
)

func shrinkFlags(t *testing.T, shrink bool) *featureflags.Client {
	t.Helper()
	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.ResizableTemplatesFlag.Key()).VariationForAll(true))
	source.Update(source.Flag(featureflags.MemoryShrinkAtResumeFlag.Key()).VariationForAll(shrink))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })

	return flags
}

func TestPickSandboxMemoryShrink(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		shrink    bool
		requested int32
		create    bool
		wantCode  string
		wantMB    int64
	}{
		{name: "off, a shrink is refused as before", requested: 2048, wantCode: errCodeSandboxMemoryShrinkUnsupported},
		{name: "on, a resume may shrink", shrink: true, requested: 2048, wantMB: 2048},
		{name: "never below boot RAM", shrink: true, requested: 512, wantCode: errCodeSandboxMemoryOutOfRange},
		{name: "on, a create from a snapshot template may shrink", shrink: true, requested: 2048, create: true, wantMB: 2048},
		{name: "off, a create from a snapshot template is refused", requested: 2048, create: true, wantCode: errCodeSandboxMemoryShrinkUnsupported},
		{name: "a create never goes below boot RAM", shrink: true, requested: 512, create: true, wantCode: errCodeSandboxMemoryOutOfRange},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, known, apiErr := pickSandboxMemory(t.Context(), shrinkFlags(t, tt.shrink), memoryTeam(), growableBuild(4096, 3072), new(tt.requested), tt.create)
			if tt.wantCode != "" {
				require.NotNil(t, apiErr)
				assert.Equal(t, tt.wantCode, apiErr.ErrorCode)

				return
			}
			require.Nil(t, apiErr)
			assert.True(t, known)
			assert.Equal(t, tt.wantMB, got)
		})
	}
}

// A new sandbox that asks for less than its snapshot template records still starts at the recorded
// size and may keep all of it, so the team limit and the envd floor are checked against that size,
// as they are for a create that names none. A resume keeps the size its sandbox already has.
func TestPickSandboxMemoryShrinkOnCreateIsHeldToTheRecordedSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		teamMax   int64
		build     queries.EnvBuild
		requested *int32
		create    bool
		wantCode  string
		wantMB    int64
	}{
		{name: "a create below a snapshot above the team limit is refused", teamMax: 2048, build: growableBuild(4096, 3072), requested: new(int32(2048)), create: true, wantCode: errCodeSandboxMemoryTeamLimit},
		{name: "a create down to boot RAM from a snapshot above the team limit is refused", teamMax: 2048, build: growableBuild(4096, 3072), requested: new(int32(1024)), create: true, wantCode: errCodeSandboxMemoryTeamLimit},
		{name: "a create naming no size from that snapshot is refused the same way", teamMax: 2048, build: growableBuild(4096, 3072), create: true, wantCode: errCodeSandboxMemoryTeamLimit},
		{name: "a create below a snapshot at the team limit shrinks", teamMax: 3072, build: growableBuild(4096, 3072), requested: new(int32(2048)), create: true, wantMB: 2048},
		{name: "a resume below its own size above a lowered team limit shrinks", teamMax: 2048, build: growableBuild(4096, 3072), requested: new(int32(2048)), wantMB: 2048},
		{name: "a create below a snapshot whose envd cannot use its size is refused", teamMax: 8192, build: withEnvd(growableBuild(4096, 3072), "0.10.2"), requested: new(int32(2048)), create: true, wantCode: errCodeSandboxMemoryEnvdOutdated},
		{name: "a create at boot RAM from a template at boot RAM is no shrink", teamMax: 1024, build: growableBuild(4096, 1024), requested: new(int32(1024)), create: true, wantMB: 1024},
		{name: "a create below a filesystem-only snapshot above the team limit boots at the size it names", teamMax: 2048, build: filesystemOnly(growableBuild(4096, 3072)), requested: new(int32(2048)), create: true, wantMB: 2048},
		{name: "a create from that snapshot naming a size above the team limit is refused", teamMax: 2048, build: filesystemOnly(growableBuild(4096, 3072)), requested: new(int32(2176)), create: true, wantCode: errCodeSandboxMemoryTeamLimit},
		{name: "a create from that snapshot naming no size is refused", teamMax: 2048, build: filesystemOnly(growableBuild(4096, 3072)), create: true, wantCode: errCodeSandboxMemoryTeamLimit},
		{name: "a create below a filesystem-only snapshot with an old envd still needs it to grow", teamMax: 8192, build: withEnvd(filesystemOnly(growableBuild(4096, 3072)), "0.10.2"), requested: new(int32(2048)), create: true, wantCode: errCodeSandboxMemoryEnvdOutdated},
		{name: "a create at boot RAM from a filesystem-only snapshot with an old envd boots", teamMax: 1024, build: withEnvd(filesystemOnly(growableBuild(4096, 3072)), "0.10.2"), requested: new(int32(1024)), create: true, wantMB: 1024},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			team := memoryTeam()
			team.Limits.MaxRamMb = tt.teamMax
			got, known, apiErr := pickSandboxMemory(t.Context(), shrinkFlags(t, true), team, tt.build, tt.requested, tt.create)
			if tt.wantCode != "" {
				require.NotNil(t, apiErr)
				assert.Equal(t, tt.wantCode, apiErr.ErrorCode)

				return
			}
			require.Nil(t, apiErr)
			assert.True(t, known)
			assert.Equal(t, tt.wantMB, got)
		})
	}
}

func filesystemOnly(build queries.EnvBuild) queries.EnvBuild {
	build.FilesystemOnly = true

	return build
}

// A new sandbox from a filesystem-only build boots at the size it names: the start carries that
// size alone, with no shrink beside it, and is placed and recorded at it, whatever the node's
// shrinking does. A resume of a filesystem-only pause keeps the shrink protocol.
func TestCreateSandbox_ColdBootCreateSendsTheNamedSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		shrink     bool
		create     bool
		wantCode   string
		wantSent   int64
		wantShrink *int64
		wantRecord int64
	}{
		{name: "a create sends the smaller size alone", shrink: true, create: true, wantSent: 2048, wantRecord: 2048},
		{name: "off, the create is refused before the node", create: true, wantCode: errCodeSandboxMemoryShrinkUnsupported},
		{name: "a resume still sends the recorded size and the shrink", shrink: true, wantSent: 3072, wantShrink: new(int64(2048)), wantRecord: 3072},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// The node answers no kept size, as one whose shrinking is off does.
			node := &shrinkingSandboxClient{}
			o := newCreateSandboxTestOrchestrator(t,
				nodemanager.WithOrchestratorVersion(clusters.SandboxMemoryResizeMinVersion.String()),
				func(n *nodemanager.TestNode) { n.SetSandboxClient(node) },
			)
			o.featureFlagsClient = shrinkFlags(t, tt.shrink)
			build := filesystemOnly(growableBuild(4096, 3072))
			fetcher := func(_ context.Context) (SandboxMetadata, *api.APIError) {
				return SandboxMetadata{TemplateID: "tpl", BaseTemplateID: "base-tpl", Build: build}, nil
			}

			now := time.Now()
			team := memoryTeam()
			sbx, apiErr := o.CreateSandbox(t.Context(), "sbx-cold-"+uuid.New().String()[:8], uuid.New().String(), team,
				fetcher, now, now.Add(time.Hour), time.Hour, !tt.create, false, sandbox.CreationMetadata{}, WithMemoryMB(new(int32(2048))))
			if tt.wantCode != "" {
				require.NotNil(t, apiErr)
				assert.Equal(t, tt.wantCode, apiErr.ErrorCode)
				assert.Nil(t, node.request.Load(), "the node is not asked")

				return
			}
			require.Nil(t, apiErr)
			req := node.request.Load()
			require.NotNil(t, req)
			assert.Equal(t, tt.wantSent, req.GetSandbox().GetMemoryMb())
			assert.Equal(t, tt.wantShrink, req.GetSandbox().MemoryShrinkToMb)
			assert.Equal(t, tt.wantRecord, sbx.MemoryMB)
			stored, err := o.GetSandbox(t.Context(), team.ID, sbx.SandboxID)
			require.NoError(t, err)
			assert.Equal(t, tt.wantRecord, nodeSandboxResources(stored.ToNodeSandbox()).MiBMemory)
		})
	}
}

// The API approved the smaller size of a new sandbox it expects to boot from disk, so a node that
// refuses it as a shrink holds a memory snapshot the build's record says it does not: the start
// fails as a record mismatch, reported, and the caller is not told its size was wrong.
func TestCreateSandbox_ColdBootCreateRefusalIsARecordMismatch(t *testing.T) {
	t.Parallel()

	client := &shrinkRefusingSandboxClient{err: createRefusedStatusWith(t, codes.InvalidArgument,
		"memory hotplug refused (shrink): the requested memory does not fit the sandbox: a memory resume cannot shrink the sandbox", http.StatusBadRequest)}
	o := newCreateSandboxTestOrchestrator(t,
		nodemanager.WithOrchestratorVersion(clusters.SandboxMemoryResizeMinVersion.String()),
		func(node *nodemanager.TestNode) { node.SetSandboxClient(client) },
	)
	o.featureFlagsClient = shrinkFlags(t, true)

	now := time.Now()
	_, apiErr := o.CreateSandbox(t.Context(), "sbx-cold-refused-"+uuid.New().String()[:8], uuid.New().String(), memoryTeam(),
		func(_ context.Context) (SandboxMetadata, *api.APIError) {
			return SandboxMetadata{TemplateID: "tpl", BaseTemplateID: "base-tpl", Build: filesystemOnly(growableBuild(4096, 3072))}, nil
		},
		now, now.Add(time.Hour), time.Hour, false, false, sandbox.CreationMetadata{}, WithMemoryMB(new(int32(2048))))
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
	assert.Equal(t, errCodeSandboxMemoryRecordMismatch, apiErr.ErrorCode)
}

// A create below a memory snapshot above the team limit is refused before any node is asked.
func TestCreateSandbox_ShrinkOnCreateAboveTheTeamLimitNeverReachesANode(t *testing.T) {
	t.Parallel()

	node := &shrinkingSandboxClient{}
	o := newCreateSandboxTestOrchestrator(t,
		nodemanager.WithOrchestratorVersion(clusters.SandboxMemoryResizeMinVersion.String()),
		func(n *nodemanager.TestNode) { n.SetSandboxClient(node) },
	)
	o.featureFlagsClient = shrinkFlags(t, true)
	team := memoryTeam()
	team.Limits.MaxRamMb = 2048

	now := time.Now()
	_, apiErr := o.CreateSandbox(t.Context(), "sbx-over-limit-"+uuid.New().String()[:8], uuid.New().String(), team,
		func(_ context.Context) (SandboxMetadata, *api.APIError) {
			return SandboxMetadata{TemplateID: "tpl", BaseTemplateID: "base-tpl", Build: growableBuild(4096, 3072)}, nil
		},
		now, now.Add(time.Hour), time.Hour, false, false, sandbox.CreationMetadata{}, WithMemoryMB(new(int32(1024))))
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusBadRequest, apiErr.Code)
	assert.Equal(t, errCodeSandboxMemoryTeamLimit, apiErr.ErrorCode)
	assert.Nil(t, node.request.Load(), "the node is not asked")
}

func TestPlacementMemoryMiBColdBootCreateChargesTheNamedSize(t *testing.T) {
	t.Parallel()

	var o *Orchestrator
	build := filesystemOnly(growableBuild(4096, 3072))
	memoryMB, shrinkToMB, known, apiErr := o.resolveSandboxMemory(t.Context(), shrinkFlags(t, true), memoryTeam(), "sbx", "tpl", build, new(int32(2048)), true)
	require.Nil(t, apiErr)
	assert.Zero(t, shrinkToMB)
	assert.Equal(t, int64(2048), placementMemoryMiB(build, memoryMB, known), "a cold boot never holds the recorded size")
}

func TestSplitShrink(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		startMB    int64
		memoryMB   int64
		wantStart  int64
		wantShrink int64
	}{
		{name: "the start goes out at the size it paused with", startMB: 3072, memoryMB: 2048, wantStart: 3072, wantShrink: 2048},
		{name: "growth is not a shrink", startMB: 3072, memoryMB: 4096, wantStart: 4096},
		{name: "a build that records no size starts at boot RAM, the least it accepts", memoryMB: 1024, wantStart: 1024},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			start, shrink := splitShrink(growableBuild(4096, tt.startMB), tt.memoryMB)
			assert.Equal(t, tt.wantStart, start)
			assert.Equal(t, tt.wantShrink, shrink)
		})
	}
}

// shrinkingSandboxClient records the start and answers as a node would: with keptMB when set, or
// without a kept size, as a node that predates the shrink or has it off does.
type shrinkingSandboxClient struct {
	orchestrator.SandboxServiceClient

	keptMB  *int64
	request atomic.Pointer[orchestrator.SandboxCreateRequest]
}

func (c *shrinkingSandboxClient) Create(_ context.Context, req *orchestrator.SandboxCreateRequest, _ ...grpc.CallOption) (*orchestrator.SandboxCreateResponse, error) {
	c.request.Store(proto.Clone(req).(*orchestrator.SandboxCreateRequest))

	return &orchestrator.SandboxCreateResponse{MemoryMb: c.keptMB}, nil
}

// A resume asking for less than its paused size, or a create asking for less than its snapshot
// template's, goes out at that size with the smaller one
// beside it, and is recorded at what the node answered: the kept size from a node that honoured it,
// the paused size from one that did not. Every combination of API, node and flag ends with the size
// the guest holds on record.
func TestCreateSandbox_MemoryShrink(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		shrink     bool
		startMB    int64
		requested  int32
		keptMB     *int64
		wantCode   string
		wantSent   int64
		wantShrink *int64
		wantRecord int64
		create     bool
	}{
		{
			name: "the node shrank all the way", shrink: true, startMB: 3072, requested: 1024, keptMB: new(int64(1024)),
			wantSent: 3072, wantShrink: new(int64(1024)), wantRecord: 1024,
		},
		{
			name: "the node kept more than asked", shrink: true, startMB: 3072, requested: 1024, keptMB: new(int64(2048)),
			wantSent: 3072, wantShrink: new(int64(1024)), wantRecord: 2048,
		},
		{
			name: "a node that ignores the shrink keeps the paused size", shrink: true, startMB: 3072, requested: 1024,
			wantSent: 3072, wantShrink: new(int64(1024)), wantRecord: 3072,
		},
		{
			name: "a node that took part but did not shrink answers the paused size", shrink: true, startMB: 3072, requested: 1024,
			keptMB: new(int64(3072)), wantSent: 3072, wantShrink: new(int64(1024)), wantRecord: 3072,
		},
		{
			name: "growth sends no shrink", shrink: true, startMB: 2048, requested: 4096, keptMB: new(int64(1024)),
			wantSent: 4096, wantRecord: 4096,
		},
		{
			name: "growth on a build without a recorded size sends no shrink", shrink: true, startMB: 0, requested: 2048, keptMB: new(int64(1024)),
			wantSent: 2048, wantRecord: 2048,
		},
		{name: "off, the API refuses before the node", startMB: 3072, requested: 1024, wantCode: errCodeSandboxMemoryShrinkUnsupported},
		{
			name: "a create from a snapshot template shrinks as a resume does", shrink: true, create: true, startMB: 3072, requested: 1024,
			keptMB: new(int64(2048)), wantSent: 3072, wantShrink: new(int64(1024)), wantRecord: 2048,
		},
		{
			name: "a create on a node that ignores the shrink runs at the snapshot's size", shrink: true, create: true, startMB: 3072, requested: 1024,
			wantSent: 3072, wantShrink: new(int64(1024)), wantRecord: 3072,
		},
		{
			name: "off, a create from a snapshot template is refused before the node", create: true, startMB: 3072, requested: 1024,
			wantCode: errCodeSandboxMemoryShrinkUnsupported,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			node := &shrinkingSandboxClient{keptMB: tt.keptMB}
			o := newCreateSandboxTestOrchestrator(t,
				nodemanager.WithOrchestratorVersion(clusters.SandboxMemoryResizeMinVersion.String()),
				func(n *nodemanager.TestNode) { n.SetSandboxClient(node) },
			)
			o.featureFlagsClient = shrinkFlags(t, tt.shrink)
			build := growableBuild(4096, tt.startMB)
			fetcher := func(_ context.Context) (SandboxMetadata, *api.APIError) {
				return SandboxMetadata{TemplateID: "tpl", BaseTemplateID: "base-tpl", Build: build}, nil
			}

			now := time.Now()
			team := memoryTeam()
			sbx, apiErr := o.CreateSandbox(t.Context(), "sbx-shrink-"+uuid.New().String()[:8], uuid.New().String(), team,
				fetcher, now, now.Add(time.Hour), time.Hour, !tt.create, false, sandbox.CreationMetadata{}, WithMemoryMB(new(tt.requested)))
			if tt.wantCode != "" {
				require.NotNil(t, apiErr)
				assert.Equal(t, tt.wantCode, apiErr.ErrorCode)
				assert.Nil(t, node.request.Load(), "the node is not asked")

				return
			}
			require.Nil(t, apiErr)
			req := node.request.Load()
			require.NotNil(t, req)
			assert.Equal(t, tt.wantSent, req.GetSandbox().GetMemoryMb())
			assert.Equal(t, tt.wantShrink, req.GetSandbox().MemoryShrinkToMb)
			assert.Equal(t, tt.wantRecord, sbx.MemoryMB)
			stored, err := o.GetSandbox(t.Context(), team.ID, sbx.SandboxID)
			require.NoError(t, err)
			assert.Equal(t, tt.wantRecord, stored.TotalMemoryMB(), "billing and the next pause read the recorded size")
			assert.Equal(t, tt.wantRecord, nodeSandboxResources(stored.ToNodeSandbox()).MiBMemory,
				"a kill releases the size the node counts, not the paused size placement charged")
		})
	}
}

func TestPlacementMemoryMiBShrinkChargesThePausedSize(t *testing.T) {
	t.Parallel()
	start, _ := splitShrink(growableBuild(4096, 3072), 2048)
	assert.Equal(t, int64(3072), placementMemoryMiB(growableBuild(4096, 3072), start, true), "a shrink starts at the size it paused with")
	assert.Equal(t, int64(4096), placementMemoryMiB(growableBuild(4096, 0), 1024, false), "an unknown size charges the maximum")
}

// A shrink goes out at the size the API records, so a node that refuses it disagrees with the
// record: the start fails as a mismatch, reported, not as the caller's size.
func TestCreateSandbox_ShrinkRefusalIsARecordMismatch(t *testing.T) {
	t.Parallel()

	client := &shrinkRefusingSandboxClient{err: createRefusedStatusWith(t, codes.InvalidArgument,
		"memory hotplug refused (shrink): the requested memory does not fit the sandbox: a memory resume cannot shrink the sandbox", http.StatusBadRequest)}
	o := newCreateSandboxTestOrchestrator(t,
		nodemanager.WithOrchestratorVersion(clusters.SandboxMemoryResizeMinVersion.String()),
		func(node *nodemanager.TestNode) { node.SetSandboxClient(client) },
	)
	o.featureFlagsClient = shrinkFlags(t, true)

	now := time.Now()
	_, apiErr := o.CreateSandbox(t.Context(), "sbx-shrink-refused-"+uuid.New().String()[:8], uuid.New().String(), memoryTeam(),
		func(_ context.Context) (SandboxMetadata, *api.APIError) {
			return SandboxMetadata{TemplateID: "tpl", BaseTemplateID: "base-tpl", Build: growableBuild(4096, 3072)}, nil
		},
		now, now.Add(time.Hour), time.Hour, true, false, sandbox.CreationMetadata{IsResume: true}, WithMemoryMB(new(int32(1024))))
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
	assert.Equal(t, errCodeSandboxMemoryRecordMismatch, apiErr.ErrorCode)
	assert.False(t, isMemoryRefusal(apiErr.ErrorCode), "joiners do not start the sandbox again")
}
