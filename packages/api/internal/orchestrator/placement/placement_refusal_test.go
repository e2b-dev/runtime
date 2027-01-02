package placement

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/nodemanager"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// refusingClient answers the first `times` creates with the refusal a node gives
// when its start slots are taken (negative: every create), counting them all.
func refusingClient(creates *atomic.Int64, times int64) *nodemanager.MockSandboxClientCustom {
	return &nodemanager.MockSandboxClientCustom{
		CreateFunc: func() error {
			if n := creates.Add(1); times < 0 || n <= times {
				return status.Error(codes.ResourceExhausted, "too many sandboxes starting on this node, please retry")
			}

			return nil
		},
	}
}

// statusRefusingClient answers the first `times` creates with the refusal of a
// node whose status admits nothing new (negative: every create), counting them
// all. The detail is what tells it from a capacity refusal.
func statusRefusingClient(creates *atomic.Int64, times int64) *nodemanager.MockSandboxClientCustom {
	return notAcceptingClient(creates, times, "node is not accepting new sandboxes (status Standby), please retry")
}

// limitRefusingClient answers the first `times` creates with the refusal a
// node gives at max-sandboxes-per-node (negative: every create), counting them
// all. It carries the same detail as a status refusal, with a different
// message, so placement must key off the detail rather than the text.
func limitRefusingClient(creates *atomic.Int64, times int64) *nodemanager.MockSandboxClientCustom {
	return notAcceptingClient(creates, times, "max number of running sandboxes on node reached (200), please retry")
}

func notAcceptingClient(creates *atomic.Int64, times int64, message string) *nodemanager.MockSandboxClientCustom {
	return &nodemanager.MockSandboxClientCustom{
		CreateFunc: func() error {
			if n := creates.Add(1); times < 0 || n <= times {
				st, err := status.New(codes.ResourceExhausted, message).
					WithDetails(&orchestrator.UserError{Code: orchestrator.UserErrorCode_NODE_NOT_ACCEPTING_SANDBOXES})
				if err != nil {
					return err
				}

				return st.Err()
			}

			return nil
		},
	}
}

// firstNotExcluded picks the first node, in order, the placement has not
// excluded, recording each pick.
func firstNotExcluded(nodes []*nodemanager.Node, picks *[]string) stubAlgorithm {
	return stubAlgorithm{choose: func(excluded map[string]struct{}) (*nodemanager.Node, error) {
		for _, n := range nodes {
			if _, ok := excluded[n.ID]; !ok {
				*picks = append(*picks, n.ID)

				return n, nil
			}
		}

		return nil, FailedToPlaceSandboxError{}
	}}
}

// A refusal is capacity that frees up, not a failure: the node stays eligible
// and a later retry can land on it.
func TestPlaceSandbox_RefusedNodeIsRetried(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var creates atomic.Int64
	only := nodemanager.NewTestNode("only", api.NodeStatusReady, 0, 8)
	only.SetSandboxClient(refusingClient(&creates, 2))
	nodes := []*nodemanager.Node{only}

	var picks []string
	result, err := placeSandbox(ctx, firstNotExcluded(nodes, &picks), nodes, nil, testSbxRequest("sbx-retry"),
		Requirements{}, false, nil, refusalBackoff{}, time.Time{})

	require.NoError(t, err)
	assert.Equal(t, only.ID, result.Node.ID)
	assert.Equal(t, int64(3), creates.Load())
	assert.Equal(t, []string{only.ID, only.ID, only.ID}, picks)
}

// With every node refusing, the default backoff paces the retries: without it
// the loop re-sends a create as fast as the refusals return, thousands in the
// window below.
func TestPlaceSandbox_RefusalsArePaced(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	var creates atomic.Int64
	refuse := refusingClient(&creates, -1)
	var openWindow sync.Once
	// The window opens at the first create, so a slow start cannot spend it before any create.
	paced := &nodemanager.MockSandboxClientCustom{CreateFunc: func() error {
		openWindow.Do(func() { time.AfterFunc(300*time.Millisecond, cancel) })

		return refuse.CreateFunc()
	}}
	busyA := nodemanager.NewTestNode("busy-a", api.NodeStatusReady, 0, 8)
	busyA.SetSandboxClient(paced)
	busyB := nodemanager.NewTestNode("busy-b", api.NodeStatusReady, 0, 8)
	busyB.SetSandboxClient(paced)
	nodes := []*nodemanager.Node{busyA, busyB}

	var picks []string
	result, err := PlaceSandbox(ctx, firstNotExcluded(nodes, &picks), nodes, nil, testSbxRequest("sbx-paced"), Requirements{}, false, nil)

	var noNodesErr NoNodesAvailableError
	require.ErrorAs(t, err, &noNodesErr, "refusals until the caller leaves are still classified as capacity")
	assert.True(t, result.TimedOut)
	assert.Less(t, creates.Load(), int64(30))
}

// The deadline ends a backoff wait instead of the wait outliving the request.
// The clock is synctest's, so the deadline cannot pass before the first create.
func TestPlaceSandbox_DeadlineEndsRefusalBackoff(t *testing.T) {
	t.Parallel()

	// Built outside the bubble: the test node's gRPC connection runs goroutines of its own.
	busy := nodemanager.NewTestNode("busy", api.NodeStatusReady, 0, 8)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()

		var creates atomic.Int64
		busy.SetSandboxClient(refusingClient(&creates, -1))
		nodes := []*nodemanager.Node{busy}

		var picks []string
		start := time.Now()
		result, err := placeSandbox(ctx, firstNotExcluded(nodes, &picks), nodes, nil, testSbxRequest("sbx-deadline"),
			Requirements{}, false, nil, refusalBackoff{base: time.Hour, max: time.Hour}, time.Time{})

		assert.Equal(t, 50*time.Millisecond, time.Since(start), "the wait ends at the deadline")

		var noNodesErr NoNodesAvailableError
		require.ErrorAs(t, err, &noNodesErr)
		assert.True(t, result.TimedOut)
		assert.LessOrEqual(t, creates.Load(), int64(2), "an hour-wide backoff leaves no time for more creates")
	})
}

// A node whose status refused a create is left out of the next sample while
// another candidate exists, so the retry does not go straight back to the
// parked node. It is not excluded: the sample after that may pick it again.
func TestPlaceSandbox_StatusRefusedNodeIsSkippedNextSampleWhenOthersExist(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var busyCreates, otherCreates atomic.Int64
	busy := nodemanager.NewTestNode("busy", api.NodeStatusReady, 0, 8)
	busy.SetSandboxClient(statusRefusingClient(&busyCreates, 1))
	other := nodemanager.NewTestNode("other", api.NodeStatusReady, 0, 8)
	other.SetSandboxClient(refusingClient(&otherCreates, 0))
	nodes := []*nodemanager.Node{busy, other}

	var picks []string
	result, err := placeSandbox(ctx, firstNotExcluded(nodes, &picks), nodes, nil, testSbxRequest("sbx-skip"),
		Requirements{}, false, nil, refusalBackoff{}, time.Time{})

	require.NoError(t, err)
	assert.Equal(t, other.ID, result.Node.ID)
	assert.Equal(t, []string{busy.ID, other.ID}, picks)
	assert.Equal(t, int64(1), busyCreates.Load())
	assert.Equal(t, int64(1), otherCreates.Load())
	assert.Zero(t, busy.PlacementMetrics.FailsCount())
	assert.Zero(t, other.PlacementMetrics.FailsCount())
}

// A node at max-sandboxes-per-node refuses with the detail that tells it from
// a start-slot refusal, so placement skips it and the create reaches the node
// with room even when the full node still scores best.
func TestPlaceSandbox_SandboxLimitRefusedNodeIsSkippedForAnotherNode(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var fullCreates, roomCreates atomic.Int64
	full := nodemanager.NewTestNode("full", api.NodeStatusReady, 0, 8, emptyHugePool())
	full.SetSandboxClient(limitRefusingClient(&fullCreates, -1))
	room := nodemanager.NewTestNode("room", api.NodeStatusReady, 20, 8, emptyHugePool())
	room.SetSandboxClient(refusingClient(&roomCreates, 0))
	nodes := []*nodemanager.Node{full, room}

	result, err := placeSandbox(ctx, NewBestOfK(DefaultBestOfKConfig()), nodes, nil, testSbxRequest("sbx-limit"),
		Requirements{}, false, nil, refusalBackoff{}, time.Time{})

	require.NoError(t, err)
	assert.Equal(t, room.ID, result.Node.ID)
	assert.EqualValues(t, 1, fullCreates.Load())
	assert.EqualValues(t, 1, roomCreates.Load())
}

// A limit refusal keeps the node out for the rest of the placement, not just
// one sample: with two full nodes that alternate, the create used to keep
// going back and forth instead of reaching the node with room.
func TestPlaceSandbox_LimitRefusedNodesDoNotAlternate(t *testing.T) {
	t.Parallel()

	var fullACreates, fullBCreates, roomCreates atomic.Int64
	fullA := nodemanager.NewTestNode("full-a", api.NodeStatusReady, 0, 8)
	fullA.SetSandboxClient(limitRefusingClient(&fullACreates, -1))
	fullB := nodemanager.NewTestNode("full-b", api.NodeStatusReady, 0, 8)
	fullB.SetSandboxClient(limitRefusingClient(&fullBCreates, -1))
	room := nodemanager.NewTestNode("room", api.NodeStatusReady, 0, 8)
	room.SetSandboxClient(refusingClient(&roomCreates, 0))
	nodes := []*nodemanager.Node{fullA, fullB, room}

	// Cap the picks so an alternating placement ends instead of waiting for a
	// response deadline and appending picks without bound.
	var picks []string
	capped := stubAlgorithm{choose: func(excluded map[string]struct{}) (*nodemanager.Node, error) {
		for _, n := range nodes {
			if _, ok := excluded[n.ID]; ok {
				continue
			}
			if len(picks) >= 4 {
				return nil, FailedToPlaceSandboxError{}
			}
			picks = append(picks, n.ID)

			return n, nil
		}

		return nil, FailedToPlaceSandboxError{}
	}}

	result, err := placeSandbox(t.Context(), capped, nodes, nil, testSbxRequest("sbx-no-alternate"),
		Requirements{}, false, nil, refusalBackoff{}, time.Time{})

	require.NoError(t, err)
	assert.Equal(t, room.ID, result.Node.ID)
	assert.Equal(t, []string{fullA.ID, fullB.ID, room.ID}, picks)
	assert.EqualValues(t, 1, fullACreates.Load())
	assert.EqualValues(t, 1, fullBCreates.Load())
	assert.EqualValues(t, 1, roomCreates.Load())
}

// A node at max-sandboxes stays out while a node out of start slots is still
// retried next sample; the two refusal causes do not alternate the create
// between them.
func TestPlaceSandbox_LimitRefusedNodeStaysSkippedWhileStartSlotNodeIsRetried(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var limitCreates, slotsCreates atomic.Int64
	limit := nodemanager.NewTestNode("limit", api.NodeStatusReady, 0, 8)
	limit.SetSandboxClient(limitRefusingClient(&limitCreates, -1))
	slots := nodemanager.NewTestNode("slots", api.NodeStatusReady, 0, 8)
	slots.SetSandboxClient(refusingClient(&slotsCreates, 1))
	nodes := []*nodemanager.Node{limit, slots}

	var picks []string
	result, err := placeSandbox(ctx, firstNotExcluded(nodes, &picks), nodes, nil, testSbxRequest("sbx-mixed"),
		Requirements{}, false, nil, refusalBackoff{}, time.Time{})

	require.NoError(t, err)
	assert.Equal(t, slots.ID, result.Node.ID)
	assert.Equal(t, []string{limit.ID, slots.ID, slots.ID}, picks)
	assert.EqualValues(t, 1, limitCreates.Load())
	assert.EqualValues(t, 2, slotsCreates.Load())
}

// A capacity refusal skips nothing: the node that refused stays the first
// candidate and the paced retry lands on it, as it did before the skip.
func TestPlaceSandbox_CapacityRefusedNodeIsRetriedNextSample(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var busyCreates, otherCreates atomic.Int64
	busy := nodemanager.NewTestNode("busy", api.NodeStatusReady, 0, 8)
	busy.SetSandboxClient(refusingClient(&busyCreates, 1))
	other := nodemanager.NewTestNode("other", api.NodeStatusReady, 0, 8)
	other.SetSandboxClient(refusingClient(&otherCreates, 0))
	nodes := []*nodemanager.Node{busy, other}

	var picks []string
	result, err := placeSandbox(ctx, firstNotExcluded(nodes, &picks), nodes, nil, testSbxRequest("sbx-capacity"),
		Requirements{}, false, nil, refusalBackoff{}, time.Time{})
	require.NoError(t, err)
	assert.Equal(t, busy.ID, result.Node.ID)
	assert.Equal(t, []string{busy.ID, busy.ID}, picks)
	assert.Equal(t, int64(2), busyCreates.Load())
	assert.Zero(t, otherCreates.Load())
}

// Each refusal is counted under what caused it. Not parallel: it swaps the
// package counter.
//
//nolint:paralleltest
func TestPlaceSandbox_CountsRefusalsByCause(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	counter, err := telemetry.GetCounter(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator/placement"), telemetry.ApiOrchestratorCreateRefusals)
	require.NoError(t, err)
	previous := createRefusals
	createRefusals = counter
	t.Cleanup(func() { createRefusals = previous })

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	// Two not-accepting refusals (a parked status and max-sandboxes) and one
	// start-slot capacity refusal: with equal counts, swapped labels would pass.
	var parkedCreates, limitedCreates, fullCreates atomic.Int64
	parked := nodemanager.NewTestNode("parked", api.NodeStatusReady, 0, 8)
	parked.SetSandboxClient(statusRefusingClient(&parkedCreates, 1))
	limited := nodemanager.NewTestNode("limited", api.NodeStatusReady, 0, 8)
	limited.SetSandboxClient(limitRefusingClient(&limitedCreates, 1))
	full := nodemanager.NewTestNode("full", api.NodeStatusReady, 0, 8)
	full.SetSandboxClient(refusingClient(&fullCreates, 1))
	nodes := []*nodemanager.Node{parked, limited, full}

	var picks []string
	_, err = placeSandbox(ctx, firstNotExcluded(nodes, &picks), nodes, nil, testSbxRequest("sbx-count"),
		Requirements{}, false, nil, refusalBackoff{}, time.Time{})
	require.NoError(t, err)

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	byCause := map[string]int64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, point := range sum.DataPoints {
				cause, _ := point.Attributes.Value("cause")
				byCause[cause.AsString()] = point.Value
			}
		}
	}
	assert.Equal(t, map[string]int64{"status": 2, "capacity": 1}, byCause)
}

// When no other candidate can take the sandbox, the skip is withdrawn and the
// refusing node is retried, as a single-node cluster is.
func TestPlaceSandbox_StatusRefusedNodeIsRetriedWhenOthersCannotTakeIt(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var creates atomic.Int64
	busy := nodemanager.NewTestNode("busy", api.NodeStatusReady, 0, 8)
	busy.SetSandboxClient(statusRefusingClient(&creates, 1))
	small := nodemanager.NewTestNode("small", api.NodeStatusReady, 0, 8)
	nodes := []*nodemanager.Node{busy, small}

	// The small node never fits the sandbox: a sample without the busy node finds nothing.
	var picks []string
	onlyBusyFits := stubAlgorithm{choose: func(excluded map[string]struct{}) (*nodemanager.Node, error) {
		if _, ok := excluded[busy.ID]; ok {
			return nil, FailedToPlaceSandboxError{}
		}
		picks = append(picks, busy.ID)

		return busy, nil
	}}

	result, err := placeSandbox(ctx, onlyBusyFits, nodes, nil, testSbxRequest("sbx-only-fit"),
		Requirements{}, false, nil, refusalBackoff{}, time.Time{})

	require.NoError(t, err)
	assert.Equal(t, busy.ID, result.Node.ID)
	assert.Equal(t, []string{busy.ID, busy.ID}, picks)
	assert.Equal(t, int64(2), creates.Load())
}

// A placement that ends without a node is counted under what left no room:
// the memory limits, whether they turn the nodes away in best-of-K's sample
// or when the placement is recorded, or a node's own full hugepage pool. Not
// parallel: it swaps the package counter.
//
//nolint:paralleltest
func TestPlaceSandbox_CountsFailuresByReason(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	counter, err := telemetry.GetCounter(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator/placement"), telemetry.ApiOrchestratorPlacementFailures)
	require.NoError(t, err)
	previous := placementFailures
	placementFailures = counter
	t.Cleanup(func() { placementFailures = previous })

	full := []*nodemanager.Node{hugepageNode("full-1", 1600, 1600, 300, 2000), hugepageNode("full-2", 1600, 1600, 300, 2000)}
	_, err = PlaceSandbox(t.Context(), NewBestOfK(DefaultBestOfKConfig()), full, nil, hugepageSbxRequest(), Requirements{Memory: limit95}, false, nil)
	require.ErrorAs(t, err, &NoNodesAvailableError{})

	var picks []string
	_, err = PlaceSandbox(t.Context(), firstNotExcluded(full, &picks), full, nil, hugepageSbxRequest(), Requirements{Memory: limit95}, false, nil)
	require.ErrorAs(t, err, &NoNodesAvailableError{})

	refusing, _ := countingCreate(t, "refusing", status.Error(codes.FailedPrecondition, poolRefusals["admission"]))
	_, err = PlaceSandbox(t.Context(), firstNotExcluded([]*nodemanager.Node{refusing}, &picks), []*nodemanager.Node{refusing}, nil, hugepageSbxRequest(), Requirements{}, false, nil)
	require.ErrorAs(t, err, &NoNodesAvailableError{})

	roomy := hugepageNode("roomy", 1600, 100, 0, 2000)
	_, err = PlaceSandbox(t.Context(), firstNotExcluded([]*nodemanager.Node{roomy}, &picks), []*nodemanager.Node{roomy}, nil, hugepageSbxRequest(), Requirements{Memory: limit95}, false, nil)
	require.NoError(t, err)

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	byReason := map[string]int64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, point := range sum.DataPoints {
				reason, _ := point.Attributes.Value("reason")
				byReason[reason.AsString()] = point.Value
			}
		}
	}
	assert.Equal(t, map[string]int64{failureMemoryLimit: 2, failureHugePages: 1}, byReason)
}

// Each placement error is counted under its own reason, wrapped or not.
func TestFailureReason(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		err  error
		want string
	}{
		{NoNodesAvailableError{Cause: failureHugePages}, failureHugePages},
		{NoNodesAvailableError{Cause: failureMemoryLimit}, failureMemoryLimit},
		{NoNodesAvailableError{}, failureCapacity},
		{PlacementTimeoutError{Attempts: 1}, failureTimeout},
		{FailedToPlaceSandboxError{}, failureNoCompatibleNode},
		{UnsupportedFeatureError{MinVersion: "1.0.0"}, failureFeatureUnsupported},
		{SandboxCreateError{Attempts: 3}, failureCreateFailed},
		{SandboxCreateError{Attempts: 3, LastErr: status.Error(codes.FailedPrecondition, poolRefusals["mapping"])}, failureHugePages},
		{SandboxCreateError{Attempts: 3, LastErr: status.Error(codes.FailedPrecondition, "node is draining")}, failureCreateFailed},
		{context.Canceled, failureOther},
	} {
		assert.Equal(t, tc.want, failureReason(tc.err), "%T", tc.err)
		assert.Equal(t, tc.want, failureReason(fmt.Errorf("placing: %w", tc.err)), "wrapped %T", tc.err)
	}
}

// A node whose pool stays full while a sandbox on it stops refuses with
// ResourceExhausted, which placement retries like any capacity refusal, but
// the placement it ends is a hugepage shortage. The clock is synctest's, so
// the deadline cannot pass before the first create.
func TestPlaceSandbox_RetryableHugePageRefusalEndsAsAHugePageShortage(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		message string
		want    string
	}{
		"admission":   {"not enough free hugepages for 512 MiB of guest memory while a sandbox is still stopping on this node, please retry", failureHugePages},
		"mapping":     {"not enough memory to map the guest memory while a sandbox is still stopping on this node, please retry", failureHugePages},
		"start slots": {"too many sandboxes starting on this node, please retry", failureCapacity},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// Built outside the bubble: the test node's gRPC connection runs goroutines of its own.
			stopping, _ := countingCreate(t, "stopping", status.Error(codes.ResourceExhausted, tc.message))
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
				defer cancel()

				nodes := []*nodemanager.Node{stopping}
				var picks []string
				_, err := placeSandbox(ctx, firstNotExcluded(nodes, &picks), nodes, nil, hugepageSbxRequest(),
					Requirements{}, false, nil, refusalBackoff{base: time.Hour, max: time.Hour}, time.Time{})

				var noNodes NoNodesAvailableError
				require.ErrorAs(t, err, &noNodes)
				assert.Equal(t, tc.want, noNodes.Cause)
			})
		})
	}
}
