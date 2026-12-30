package placement

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator/orchestratortest"
)

// countingCreate is a node that refuses every create with err and counts
// how often it was asked.
func countingCreate(t *testing.T, id string, err error) (*nodemanager.Node, *atomic.Int32) {
	t.Helper()

	var calls atomic.Int32
	node := nodemanager.NewTestNode(id, api.NodeStatusReady, 0, 4)
	node.SetSandboxClient(&nodemanager.MockSandboxClientCustom{CreateFunc: func() error {
		calls.Add(1)

		return err
	}})

	return node, &calls
}

func refusedForGood(t *testing.T, message string) error {
	t.Helper()

	st, err := status.New(codes.InvalidArgument, message).WithDetails(&orchestrator.UserError{Code: orchestrator.UserErrorCode_SANDBOX_CREATE_REFUSED, Message: message})
	require.NoError(t, err)

	return st.Err()
}

// A create the node refused with the typed detail ends placement there: the
// answer is the same on every node, so no other node is asked, and it says
// nothing about the node, so it is skipped rather than counted as failing.
// A refusal without the detail (a node that predates it) still walks the
// nodes and counts.
func TestPlaceSandbox_StopsOnACreateRefusedForGood(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		firstErr     error
		wantAttempts int
		wantOthers   int32
	}{
		"typed detail":      {firstErr: refusedForGood(t, "vcpu 0 must be at least 1"), wantAttempts: 1, wantOthers: 1},
		"message only":      {firstErr: status.Error(codes.InvalidArgument, "vcpu 0 must be at least 1"), wantAttempts: 3, wantOthers: 1},
		"transient refusal": {firstErr: status.Error(codes.FailedPrecondition, "node is draining"), wantAttempts: 3, wantOthers: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			first, firstCalls := countingCreate(t, "node1", tt.firstErr)
			second, secondCalls := countingCreate(t, "node2", status.Error(codes.Internal, "create failed on second node"))
			third, thirdCalls := countingCreate(t, "node3", status.Error(codes.Internal, "create failed on third node"))
			nodes := []*nodemanager.Node{first, second, third}
			algorithm := stubAlgorithm{choose: func(excluded map[string]struct{}) (*nodemanager.Node, error) {
				for _, n := range nodes {
					if _, ok := excluded[n.ID]; !ok {
						return n, nil
					}
				}

				return nil, assert.AnError
			}}

			_, err := PlaceSandbox(t.Context(), algorithm, nodes, nil, testSbxRequest("test-sandbox"), Requirements{}, false, nil)

			var createErr SandboxCreateError
			require.ErrorAs(t, err, &createErr)
			assert.Equal(t, tt.wantAttempts, createErr.Attempts)
			assert.EqualValues(t, 1, firstCalls.Load())
			assert.Zero(t, first.PlacementMetrics.InProgressCount(), "the refused sandbox is still counted as placing")
			if tt.wantAttempts == 1 {
				require.ErrorIs(t, createErr.LastErr, tt.firstErr)
				assert.Zero(t, secondCalls.Load(), "a node was asked after a refusal for good")
				assert.Zero(t, thirdCalls.Load(), "a node was asked after a refusal for good")
				assert.Zero(t, first.PlacementMetrics.FailsCount(), "a refusal for good counted against the node")
			} else {
				assert.Equal(t, tt.wantOthers, secondCalls.Load())
				assert.Equal(t, tt.wantOthers, thirdCalls.Load())
				assert.EqualValues(t, 1, first.PlacementMetrics.FailsCount())
			}
		})
	}
}

// A refusal for good that lands as the request context ends is still the
// refusal, not a timeout: the result names no warmed node and no timeout,
// so a resume's origin is not remapped to the node that just refused it
// for good.
func TestPlaceSandbox_RefusedForGoodAfterTheContextEndedIsNoTimeout(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())

	refused := refusedForGood(t, "vcpu 0 must be at least 1")
	node := nodemanager.NewTestNode("node-refusing", api.NodeStatusReady, 0, 8)
	node.SetSandboxClient(erroringClient(cancel, refused))

	result, err := PlaceSandbox(ctx, failIfCalled(t), []*nodemanager.Node{node}, node, testSbxRequest("sbx-refused"), Requirements{}, false, nil)

	var createErr SandboxCreateError
	require.ErrorAs(t, err, &createErr)
	require.ErrorIs(t, createErr.LastErr, refused)
	assert.False(t, result.TimedOut, "a refusal for good reported as a timeout")
	assert.Nil(t, result.WarmedNode, "a refusal for good surfaced the refusing node as warmed")
}

var poolRefusals = map[string]string{
	"admission": "this node cannot allocate 512 MiB of guest memory in hugepages",
	"mapping":   "this node cannot map 512 MiB of guest memory: its memory pool is too small or in use by running sandboxes",
}

// Only a refusal before the start is free: a mapping refusal cost the node a
// start, so those stay capped at maxRetries.
func TestPlaceSandbox_FullPoolBeforeTheStartSpendsNoAttempt(t *testing.T) {
	t.Parallel()
	for name, message := range poolRefusals {
		for _, roomLeft := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/room_left=%t", name, roomLeft), func(t *testing.T) {
				t.Parallel()
				refusal := status.Error(codes.FailedPrecondition, message)
				var nodes []*nodemanager.Node
				for i := range maxRetries + 1 {
					node, _ := countingCreate(t, fmt.Sprintf("full-%d", i), refusal)
					nodes = append(nodes, node)
				}
				if roomLeft {
					nodes = append(nodes, nodemanager.NewTestNode("room", api.NodeStatusReady, 0, 4))
				}

				var picks []string
				result, err := placeSandbox(t.Context(), firstNotExcluded(nodes, &picks), nodes, nil, testSbxRequest("burst"),
					Requirements{}, false, nil, refusalBackoff{}, time.Time{})

				switch {
				case name == "mapping":
					var createErr SandboxCreateError
					require.ErrorAs(t, err, &createErr)
					assert.Equal(t, maxRetries, createErr.Attempts)
					assert.Len(t, picks, maxRetries)
				case roomLeft:
					require.NoError(t, err)
					assert.Equal(t, "room", result.Node.ID)
					assert.Len(t, picks, len(nodes))
				default:
					require.ErrorAs(t, err, &NoNodesAvailableError{})
					assert.Len(t, picks, len(nodes))
				}
			})
		}
	}
}

func TestPlaceSandbox_RemembersRemotePoolRefusalUntilFreshSample(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ scope, refusal string }{
		{"remote", "admission"},
		{"remote", "mapping"},
		{"local", "mapping"},
	} {
		t.Run(tc.scope+"/"+tc.refusal, func(t *testing.T) {
			t.Parallel()
			scope := tc.scope
			refusal := status.Error(codes.FailedPrecondition, poolRefusals[tc.refusal])
			first, calls := countingCreate(t, "first", refusal)
			if scope == "local" {
				first.ClusterID = consts.LocalClusterID
			}
			other := nodemanager.NewTestNode("other", api.NodeStatusReady, 12, 4)
			nodes := []*nodemanager.Node{first, other}
			algorithm := NewBestOfK(DefaultBestOfKConfig())
			place := func(id string) *nodemanager.Node {
				t.Helper()
				result, err := PlaceSandbox(t.Context(), algorithm, nodes, nil, testSbxRequest(id), Requirements{}, false, nil)
				require.NoError(t, err)

				return result.Node
			}
			before := time.Now()
			require.Same(t, other, place("refused"))
			require.EqualValues(t, 1, calls.Load())
			first.SetSandboxClient(&nodemanager.MockSandboxClientCustom{CreateFunc: func() error { return nil }})
			sample := &orchestratorinfo.ServiceInfoResponse{MetricCpuCount: 4}
			first.UpdateMetricsFromSync(sample, before)
			if scope == "remote" {
				require.Same(t, other, place("penalized"))
				other.RecordHugePageRefusal()
				require.Same(t, first, place("both-penalized"))
				other.UpdateMetricsFromSync(&orchestratorinfo.ServiceInfoResponse{MetricCpuCount: 4, MetricCpuAllocated: 12}, time.Now())
			} else {
				require.Same(t, first, place("local"))
			}
			first.UpdateMetricsFromSync(sample, time.Now())
			require.Same(t, first, place("refreshed"))
		})
	}
}

func TestPlaceSandbox_PrivateProxyOnMixedFleet(t *testing.T) {
	t.Parallel()
	legacy, legacyCalls := countingCreate(t, "legacy", nil)
	upgraded := nodemanager.NewTestNode("upgraded", api.NodeStatusReady, 0, 4,
		nodemanager.WithCapabilities("egress-proxy-endpoint-admission"))
	nodes := []*nodemanager.Node{legacy, upgraded}
	req := testSbxRequest("private-proxy")
	req.Sandbox.Network = &orchestrator.SandboxNetworkConfig{Egress: &orchestrator.SandboxNetworkEgressConfig{EgressProxyAddress: "10.20.0.5:1080"}}
	algorithm := stubAlgorithm{choose: func(excluded map[string]struct{}) (*nodemanager.Node, error) {
		require.Contains(t, excluded, legacy.ID)

		return upgraded, nil
	}}
	result, err := placeSandbox(t.Context(), algorithm, nodes, legacy, req, Requirements{}, false, nil, defaultRefusalBackoff, time.Time{})
	require.NoError(t, err)
	require.Same(t, upgraded, result.Node)
	require.Zero(t, legacyCalls.Load())

	req.Sandbox.Snapshot = true
	result, err = placeSandbox(t.Context(), failIfCalled(t), nodes, legacy, req, Requirements{}, false, nil, defaultRefusalBackoff, time.Time{})
	require.NoError(t, err)
	require.Same(t, legacy, result.Node)
}

// startGrowRefusal is a node's answer to a start whose disk it cannot grow. The
// node's own tests hold them to what it answers.
func startGrowRefusal(t *testing.T, name string) error {
	t.Helper()

	recorded, err := orchestratortest.StartGrowRefusals()
	require.NoError(t, err)
	require.Contains(t, recorded, name)

	return status.ErrorProto(recorded[name])
}

// A node without room, tools or a turn, or with the growth switched off, says
// nothing about the others, so placement goes on. It spends an attempt on every
// such node, and counts the refusal as the node's failure.
func TestPlaceSandbox_StartWithALargerDiskANodeCannotGrow(t *testing.T) {
	t.Parallel()

	const full, noTurn, noTools, switchedOff = "no space", "no turn", "no tools", "switched off"
	for name, tt := range map[string]struct {
		refusals []string
		withRoom bool
		attempts int
	}{
		"the second node has room":                      {refusals: []string{full}, withRoom: true},
		"the only node is full":                         {refusals: []string{full}, attempts: 1},
		"three full nodes, and the fourth is not asked": {refusals: []string{full, full, full}, withRoom: true, attempts: maxRetries},
		"the second node has a turn":                    {refusals: []string{noTurn}, withRoom: true},
		"the second node has the tools":                 {refusals: []string{noTools}, withRoom: true},
		"growth is switched on for the second node":     {refusals: []string{switchedOff}, withRoom: true},
		"no node has the tools":                         {refusals: []string{noTools, noTools}, attempts: 2},
		"one without tools, one full, and one that can": {refusals: []string{noTools, full}, withRoom: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var nodes []*nodemanager.Node
			var calls []*atomic.Int32
			var last error
			for i, refusal := range tt.refusals {
				last = startGrowRefusal(t, refusal)
				node, asked := countingCreate(t, fmt.Sprintf("refuses-%d", i), last)
				nodes, calls = append(nodes, node), append(calls, asked)
			}
			room, roomAsked := countingCreate(t, "room", nil)
			if tt.withRoom {
				nodes = append(nodes, room)
			}
			var picks []string
			req := testSbxRequest("larger-disk")
			req.GrowDiskToMb = new(int64(8192))
			result, err := placeSandbox(t.Context(), firstNotExcluded(nodes, &picks), nodes, nil, req,
				Requirements{}, false, nil, refusalBackoff{}, time.Time{})

			for i, asked := range calls {
				assert.EqualValues(t, 1, asked.Load(), "a node that refused is not asked again")
				assert.EqualValues(t, 1, nodes[i].PlacementMetrics.FailsCount())
				assert.Zero(t, nodes[i].PlacementMetrics.InProgressCount())
			}
			if tt.attempts == 0 {
				require.NoError(t, err)
				assert.Equal(t, "room", result.Node.ID)
				assert.EqualValues(t, 1, roomAsked.Load())

				return
			}
			var createErr SandboxCreateError
			require.ErrorAs(t, err, &createErr)
			assert.Equal(t, tt.attempts, createErr.Attempts)
			require.ErrorIs(t, createErr.LastErr, last)
			assert.Zero(t, roomAsked.Load())
		})
	}
}
