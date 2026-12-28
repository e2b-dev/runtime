package orchestrator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator/evictor"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	sandboxredis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// nodeServer is a node reached over gRPC, so a refusal crosses the wire with
// its details as a node's does.
type nodeServer struct {
	orchestrator.UnimplementedSandboxServiceServer

	mu      sync.Mutex
	err     error
	onPause func()
	pauses  []*orchestrator.SandboxPauseRequest
	deletes int
	reason  string
	lost    bool

	checkpoint    *orchestrator.SandboxCheckpointResponse
	checkpointErr error
}

func (n *nodeServer) Pause(_ context.Context, req *orchestrator.SandboxPauseRequest) (*orchestrator.SandboxPauseResponse, error) {
	n.mu.Lock()
	n.pauses = append(n.pauses, req)
	err, onPause := n.err, n.onPause
	n.mu.Unlock()
	if onPause != nil {
		onPause()
	}
	if err != nil {
		return nil, err
	}

	return &orchestrator.SandboxPauseResponse{}, nil
}

func (n *nodeServer) Delete(_ context.Context, req *orchestrator.SandboxDeleteRequest) (*emptypb.Empty, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.deletes++
	n.reason = req.GetKillReason()
	if n.lost {
		return nil, status.Error(codes.NotFound, "sandbox not found")
	}

	return &emptypb.Empty{}, nil
}

func (n *nodeServer) Checkpoint(context.Context, *orchestrator.SandboxCheckpointRequest) (*orchestrator.SandboxCheckpointResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.checkpointErr != nil {
		return nil, n.checkpointErr
	}
	if n.checkpoint != nil {
		return n.checkpoint, nil
	}

	return &orchestrator.SandboxCheckpointResponse{}, nil
}

func (n *nodeServer) answer(err error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.err = err
}

// lose makes the node answer as one that does not have the sandbox.
func (n *nodeServer) lose() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.lost = true
}

func (n *nodeServer) counts() (pauses, deletes int) {
	n.mu.Lock()
	defer n.mu.Unlock()

	return len(n.pauses), n.deletes
}

// newNodeFixture is newRefusalFixture with the fallback value of every flag
// and a node that refuses every pause for lost disk writes over gRPC.
func newNodeFixture(t *testing.T, hooks ...redis.Hook) (refusalFixture, *nodeServer) {
	t.Helper()

	f := newRefusalFixture(t, false, consts.LocalClusterID, nil, hooks...)
	defaults, err := featureflags.NewClientWithDatasource(ldtestdata.DataSource())
	require.NoError(t, err)
	t.Cleanup(func() { _ = defaults.Close(context.WithoutCancel(t.Context())) })
	f.o.featureFlagsClient = defaults

	server := &nodeServer{err: diskWritesLostPauseErr()}
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	orchestrator.RegisterSandboxServiceServer(grpcServer, server)
	go func() { assert.NoError(t, grpcServer.Serve(listener)) }()
	t.Cleanup(grpcServer.Stop)
	conn, err := grpc.NewClient("passthrough:///node",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })

	node, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
	require.True(t, ok)
	node.SetSandboxClient(orchestrator.NewSandboxServiceClient(conn))

	return f, server
}

func (f refusalFixture) update(t *testing.T, change func(*sandbox.Sandbox)) {
	t.Helper()

	_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
		change(&s)

		return s, nil
	})
	require.NoError(t, err)
}

func (f refusalFixture) stored(t *testing.T) sandbox.Sandbox {
	t.Helper()

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)

	return stored
}

// pass makes d of time pass for the record and the build rows by moving their
// timestamps into the past. It waits for a pause in flight: the restore after a
// refusal takes a record whose window moved meanwhile for a later one. The rows
// move under the record's lock, so no sweep inserts one between the two.
func (f refusalFixture) pass(t *testing.T, d time.Duration) {
	t.Helper()

	var running bool
	var err error
	require.Eventually(t, func() bool {
		_, err = f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
			running = s.State == sandbox.StateRunning
			if !running {
				return s, nil
			}
			s.EndTime = s.EndTime.Add(-d)
			for _, at := range []*time.Time{&s.RefusedSince, &s.RefusedUntil, &s.EnvdRefusedSince, &s.EnvdRefusedUntil, &s.DiskRefusedSince, &s.DiskRefusedUntil, &s.RanUntil} {
				if !at.IsZero() {
					*at = at.Add(-d)
				}
			}

			return s, f.o.sqlcDB.TestsRawSQL(t.Context(), `UPDATE public.env_builds SET created_at = created_at - make_interval(secs => $1)`, d.Seconds())
		})

		return err != nil || running
	}, 10*time.Second, 5*time.Millisecond, "the record must be running for time to pass")
	require.NoError(t, err)
}

// passUnderSweeps is pass while sweeps run. A sweep that read the record before
// the shift can index its old window after it, which hides a window that has now
// passed. The record is indexed again until a sweep has acted on it.
func (f refusalFixture) passUnderSweeps(t *testing.T, d time.Duration) {
	t.Helper()

	f.pass(t, d)
	require.Eventually(t, func() bool {
		stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
		if err != nil || stored.State != sandbox.StateRunning || stored.SweepHeldUntil().After(time.Now()) {
			return true
		}
		// The sweep may end the sandbox first.
		_, _ = f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
			s.EndTime = s.EndTime.Add(-time.Millisecond)

			return s, nil
		})

		return false
	}, 10*time.Second, 20*time.Millisecond, "a sweep must act on a record whose window has passed")
}

// builds returns when each build row of the sandbox's snapshot with the
// status was created, oldest first.
func (f refusalFixture) builds(t *testing.T, statusGroup types.BuildStatusGroup) []time.Time {
	t.Helper()

	var created []time.Time
	require.NoError(t, f.o.sqlcDB.TestsRawSQLQuery(t.Context(),
		`SELECT b.created_at FROM public.env_builds b JOIN public.snapshots s ON s.env_id = b.env_id
		 WHERE s.sandbox_id = $1 AND b.status_group = $2 ORDER BY b.created_at`,
		func(rows pgx.Rows) error {
			var err error
			created, err = pgx.CollectRows(rows, pgx.RowTo[time.Time])

			return err
		}, f.sbx.SandboxID, statusGroup))

	return created
}

// startSweeps runs the evictor of one more API replica until the test ends.
func (f refusalFixture) startSweeps(t *testing.T, meter metric.Meter) {
	t.Helper()

	replica, err := evictor.New(t.Context(), f.o.sandboxStore, f.o.RemoveSandbox, f.o.featureFlagsClient, meter)
	require.NoError(t, err)
	sweepCtx, stop := context.WithCancel(t.Context())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		replica.Start(sweepCtx)
	}()
	t.Cleanup(func() {
		stop()
		<-stopped
	})
}

func (f refusalFixture) awaitHeld(t *testing.T) {
	t.Helper()

	require.Eventually(t, func() bool {
		stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)

		return err == nil && stored.State == sandbox.StateRunning && stored.SweepHeldUntil().After(time.Now())
	}, 10*time.Second, 5*time.Millisecond, "the record must stay and be held after every refused sweep")
}

// The sweeps of two API replicas over a day against a disk that keeps refusing:
// the stored build rows, not the requests, are what must stay bounded.
func TestAutoPause_LostDiskWritesAreRetriedWithoutARowPerSweep(t *testing.T) {
	t.Parallel()

	f, node := newNodeFixture(t)
	f.update(t, func(s *sandbox.Sandbox) {
		s.AutoPause = true
		s.EndTime = time.Now().Add(-time.Minute)
	})

	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator")
	f.startSweeps(t, meter)
	f.startSweeps(t, meter)
	settle := func() {
		t.Helper()
		f.awaitHeld(t)
	}

	const step = 15 * time.Minute
	var elapsed time.Duration
	var attempts []time.Duration
	for ; elapsed <= 24*time.Hour; elapsed += step {
		settle()
		// Two polls of both replicas' sweeps.
		time.Sleep(120 * time.Millisecond)
		if pauses, _ := node.counts(); pauses > len(attempts) {
			require.Equal(t, len(attempts)+1, pauses, "one replica asks once per window")
			attempts = append(attempts, elapsed)
		}
		f.passUnderSweeps(t, step)
	}
	settle()

	failed := f.builds(t, types.BuildStatusGroupFailed)
	assert.Len(t, failed, len(attempts), "each attempt committed a build row and marked it failed")
	for i := 1; i < len(failed); i++ {
		assert.GreaterOrEqual(t, failed[i].Sub(failed[i-1]), time.Hour, "at most one failed row an hour")
	}
	var gaps []time.Duration
	for i := 1; i < len(attempts); i++ {
		gaps = append(gaps, attempts[i]-attempts[i-1])
	}
	require.GreaterOrEqual(t, len(gaps), 5)
	for i, want := range []time.Duration{time.Hour, 2 * time.Hour, 4 * time.Hour, 4 * time.Hour, 4 * time.Hour} {
		assert.InDelta(t, want, gaps[i], float64(step), "gap %d of %v", i, gaps)
	}
	assert.LessOrEqual(t, slices.Max(gaps), maxDiskRefusalRetry+step)

	stored := f.stored(t)
	assert.InDelta(t, 24*time.Hour, time.Since(stored.DiskRefusedSince), float64(time.Hour), "the episode's age is on the record")
	assert.True(t, stored.RefusedSince.IsZero(), "the busy-node budget is not charged")
	_, deletes := node.counts()
	assert.Zero(t, deletes, "nothing kills the sandbox")
	assert.Zero(t, f.recorder.stoppedCount())

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	withheld := map[string]int64{}
	for _, m := range rm.ScopeMetrics[0].Metrics {
		if m.Name != string(telemetry.ApiEvictorAutoPauseDegraded) {
			continue
		}
		sum, ok := m.Data.(metricdata.Sum[int64])
		require.True(t, ok)
		for _, dp := range sum.DataPoints {
			cause, _ := dp.Attributes.Value("cause")
			withheld[cause.Emit()] += dp.Value
		}
	}
	pauses, _ := node.counts()
	assert.Equal(t, map[string]int64{"disk_writes_lost": int64(pauses)}, withheld)

	node.answer(nil)
	f.passUnderSweeps(t, maxDiskRefusalRetry)
	require.Eventually(t, func() bool {
		_, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)

		return err != nil
	}, 10*time.Second, 10*time.Millisecond, "the sweep after the window pauses a disk that stores its writes again")
	assert.Len(t, f.builds(t, types.BuildStatusGroupReady), 1)
}

// The day after a disk lost writes, with every later pause answered by something
// that says nothing about the disk: past each limit that would kill or degrade
// another sandbox, this one keeps running and costs at most one build row an hour.
func TestAutoPause_LostDiskWritesOutlastOtherAnswers(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		answer         error
		filesystemOnly bool
		// allowsUnresponsive is a sweep that gives up on the guest agent, so a
		// hung guest whose disk recovered can still be paused.
		allowsUnresponsive bool
	}{
		"envd, filesystem-only":        {answer: envdUnresponsivePauseErr(t), filesystemOnly: true},
		"envd, memory":                 {answer: envdUnresponsivePauseErr(t), allowsUnresponsive: true},
		"unsupported, filesystem-only": {answer: unsupportedPauseErr(), filesystemOnly: true},
		"busy node":                    {answer: refusedPauseErr()},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f, node := newNodeFixture(t)
			td := ldtestdata.DataSource()
			// Every limit is spent at the first refusal.
			for _, limit := range []featureflags.IntFlag{featureflags.AutoPauseEnvdGraceMs, featureflags.AutoPauseFilesystemOnlyEnvdKillMs, featureflags.AutoPauseOverstayBudgetMs} {
				td.Update(td.Flag(limit.Key()).ValueForAll(ldvalue.Int(0)))
			}
			flags, err := featureflags.NewClientWithDatasource(td)
			require.NoError(t, err)
			t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })
			f.o.featureFlagsClient = flags
			f.update(t, func(s *sandbox.Sandbox) {
				s.AutoPause = true
				s.AutoPauseFilesystemOnly = tc.filesystemOnly
				s.EndTime = time.Now().Add(-time.Minute)
			})

			f.startSweeps(t, metricnoop.NewMeterProvider().Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator"))
			f.awaitHeld(t)
			node.answer(tc.answer)
			const step = 15 * time.Minute
			for elapsed := time.Duration(0); elapsed < 24*time.Hour; elapsed += step {
				f.awaitHeld(t)
				time.Sleep(60 * time.Millisecond)
				f.passUnderSweeps(t, step)
			}
			f.awaitHeld(t)

			pauses, deletes := node.counts()
			assert.Zero(t, deletes, "nothing kills the sandbox")
			assert.Zero(t, f.recorder.stoppedCount())
			assert.GreaterOrEqual(t, pauses, 6, "the sweeps keep asking")
			failed := f.builds(t, types.BuildStatusGroupFailed)
			assert.Len(t, failed, pauses)
			for i := 1; i < len(failed); i++ {
				assert.GreaterOrEqual(t, failed[i].Sub(failed[i-1]), time.Hour, "at most one failed row an hour")
			}
			assert.InDelta(t, 24*time.Hour, time.Since(f.stored(t).DiskRefusedSince), float64(time.Hour), "the loss is still on the record")
			allowed := slices.ContainsFunc(node.pauses, (*orchestrator.SandboxPauseRequest).GetAllowEnvdUnresponsive)
			assert.Equal(t, tc.allowsUnresponsive, allowed)

			node.answer(nil)
			f.passUnderSweeps(t, maxDiskRefusalRetry)
			require.Eventually(t, func() bool {
				_, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)

				return err != nil
			}, 10*time.Second, 10*time.Millisecond, "a capture that succeeds ends it")
			assert.Len(t, f.builds(t, types.BuildStatusGroupReady), 1)
		})
	}
}

// A sandbox that does not pause on timeout keeps its owner's choice: the sweep
// past its end time kills it, lost writes or not.
func TestAutoPause_LostDiskWritesWithoutAutoPauseIsKilledAtItsEnd(t *testing.T) {
	t.Parallel()

	f, node := newNodeFixture(t)
	require.ErrorIs(t, f.removePause(t), PauseRefusedDiskWritesLostError{})
	require.True(t, f.stored(t).DiskLossUnresolved())
	f.pass(t, 2*time.Hour)

	f.startSweeps(t, metricnoop.NewMeterProvider().Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator"))
	require.Eventually(t, func() bool {
		_, deletes := node.counts()

		return deletes == 1
	}, 10*time.Second, 10*time.Millisecond)
}

// A refusal for another reason says nothing about the disk: the loss stays on
// the record with its age, and so does the window that bounds the build rows.
func TestRestoreRefusedPause_LostDiskWritesOutlastOtherRefusals(t *testing.T) {
	t.Parallel()

	// With the fallback flags a busy node's refusal removes the sandbox.
	f, node := newNodeFixture(t)
	f.update(t, func(s *sandbox.Sandbox) { s.AutoPause = true })

	require.ErrorIs(t, f.removePause(t), PauseRefusedDiskWritesLostError{})
	first := f.stored(t)
	assert.WithinDuration(t, time.Now(), first.DiskRefusedSince, time.Second)
	assert.WithinDuration(t, time.Now().Add(minDiskRefusalRetry), first.DiskRefusedUntil, time.Second)
	assert.WithinDuration(t, first.DiskRefusedUntil, first.RefusedUntil, time.Second, "a replica that predates the stamps reads the window from refusedUntil")

	// A user retries at once: not throttled.
	f.pass(t, 30*time.Minute)
	require.ErrorIs(t, f.removePause(t), PauseRefusedDiskWritesLostError{})
	again := f.stored(t)
	assert.WithinDuration(t, time.Now().Add(-30*time.Minute), again.DiskRefusedSince, 5*time.Second)
	assert.WithinDuration(t, first.DiskRefusedUntil.Add(-30*time.Minute), again.DiskRefusedUntil, 5*time.Second, "nor does the retry move the sweep")

	node.answer(refusedPauseErr())
	require.ErrorIs(t, f.removePause(t), PauseQueueExhaustedError{})
	busy := f.stored(t)
	assert.Equal(t, sandbox.StateRunning, busy.State)
	assert.True(t, busy.DiskRefusedSince.Equal(again.DiskRefusedSince), "a busy node does not prove the disk")
	assert.WithinDuration(t, again.DiskRefusedUntil, busy.DiskRefusedUntil, 5*time.Second)

	f.pass(t, 24*time.Hour)
	node.answer(envdUnresponsivePauseErr(t))
	require.ErrorIs(t, f.removePause(t), PauseRefusedEnvdUnresponsiveError{})
	late := f.stored(t)
	assert.WithinDuration(t, time.Now().Add(-24*time.Hour-30*time.Minute), late.DiskRefusedSince, 5*time.Second, "nor does time")
	assert.False(t, late.SweepHeldUntil().After(time.Now().Add(keepsSweepRetryAfter)), "a request does not put off a sweep that is due")

	_, deletes := node.counts()
	assert.Zero(t, deletes)
}

// sweepPause asks for the pause a timeout sweep asks for.
func (f refusalFixture) sweepPause(t *testing.T) error {
	t.Helper()

	return f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause, Eviction: true, RequireEnvdHealthy: true})
}

func diskLossLimitFlag(t *testing.T, limitMs int) *featureflags.Client {
	t.Helper()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.AutoPauseDiskWritesLostKillMs.Key()).ValueForAll(ldvalue.Int(limitMs)))
	flags, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

	return flags
}

// A disk that never recovers holds its node for a limited time: a sweep refused
// past the limit ends the sandbox, unless the refusal says nothing about it.
func TestRemoveSandbox_LostDiskWritesEndAtTheLimit(t *testing.T) {
	t.Parallel()

	const kept = "restored/eviction"
	for name, tc := range map[string]struct {
		before error // the answer before the limit, by default the same
		answer error
		limit  *int
		killed bool
	}{
		"the guest agent misses one check":      {before: diskWritesLostPauseErr(), answer: envdUnresponsivePauseErr(t)},
		"the disk still lacks writes":           {answer: diskWritesLostPauseErr(), killed: true},
		"the guest agent never answers":         {answer: envdUnresponsivePauseErr(t), killed: true},
		"the guest cannot take the capture":     {answer: unsupportedPauseErr(), killed: true},
		"the node is busy":                      {answer: refusedPauseErr()},
		"the node is checkpointing the sandbox": {answer: checkpointInProgressPauseErr(t)},
		"no limit":                              {answer: diskWritesLostPauseErr(), limit: new(-1)},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f, node := newNodeFixture(t)
			if tc.limit != nil {
				f.o.featureFlagsClient = diskLossLimitFlag(t, *tc.limit)
			}
			f.update(t, func(s *sandbox.Sandbox) {
				s.AutoPause = true
				s.EndTime = time.Now()
			})
			require.ErrorIs(t, f.sweepPause(t), PauseRefusedDiskWritesLostError{})

			node.answer(cmp.Or(tc.before, tc.answer))
			f.pass(t, 71*time.Hour)
			require.Error(t, f.sweepPause(t))
			_, deletes := node.counts()
			require.Zero(t, deletes, "kept until the limit")

			node.answer(tc.answer)
			f.pass(t, maxDiskRefusalRetry)
			require.Error(t, f.sweepPause(t))
			_, deletes = node.counts()
			if !tc.killed {
				assert.Equal(t, map[string]int64{kept: 3}, f.restoreOutcomes(t))
				assert.Zero(t, deletes)
				assert.Equal(t, sandbox.StateRunning, f.stored(t).State)

				return
			}
			assert.Equal(t, map[string]int64{kept: 2, "limit_reached/eviction": 1}, f.restoreOutcomes(t))
			assert.Equal(t, 1, deletes)
			assert.Equal(t, sandbox.KillReasonTimeout.String(), node.reason)
			_, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
			require.ErrorIs(t, err, sandbox.ErrNotFound)
		})
	}
}

// A user who asks to save the sandbox never ends it by that, also past the limit,
// and cannot put off the sweep that does.
func TestRemoveSandbox_RequestedPausesLeaveTheLimitToTheSweep(t *testing.T) {
	t.Parallel()

	f, node := newNodeFixture(t)
	f.update(t, func(s *sandbox.Sandbox) {
		s.AutoPause = true
		s.EndTime = time.Now()
	})
	require.ErrorIs(t, f.sweepPause(t), PauseRefusedDiskWritesLostError{})
	f.pass(t, 71*time.Hour)
	require.ErrorIs(t, f.sweepPause(t), PauseRefusedDiskWritesLostError{})

	f.pass(t, 3*time.Hour)
	due := f.stored(t).SweepHeldUntil()
	require.WithinDuration(t, time.Now().Add(time.Hour), due, time.Minute)
	require.ErrorIs(t, f.removePause(t), PauseRefusedDiskWritesLostError{})
	assert.WithinDuration(t, due, f.stored(t).SweepHeldUntil(), time.Second)
	_, deletes := node.counts()
	require.Zero(t, deletes)

	f.pass(t, time.Hour+time.Minute)
	require.Error(t, f.sweepPause(t))
	_, deletes = node.counts()
	assert.Equal(t, 1, deletes)
}

// A requested pause of a kept sandbox leaves the sweep exactly where it is,
// whatever the node answers and also when the sweep came due in the meantime.
func TestRemoveSandbox_RequestedPauseNeverMovesTheSweep(t *testing.T) {
	t.Parallel()

	for name, answer := range map[string]error{
		"lost writes": diskWritesLostPauseErr(), "silent agent": envdUnresponsivePauseErr(t), "busy node": refusedPauseErr(), "checkpoint": checkpointInProgressPauseErr(t),
	} {
		for when, dueIn := range map[string]time.Duration{"before it is due": time.Hour, "due while the node is asked": 200 * time.Millisecond, "after it was due": -time.Minute} {
			t.Run(name+"/"+when, func(t *testing.T) {
				t.Parallel()

				f, node := newNodeFixture(t)
				node.answer(answer)
				node.onPause = func() { time.Sleep(400 * time.Millisecond) }
				due := time.Now().Add(dueIn).Round(0)
				silentSince := time.Now().Add(-4 * time.Hour).Round(0)
				f.update(t, func(s *sandbox.Sandbox) {
					s.AutoPause = true
					s.EndTime = time.Now().Add(-73 * time.Hour)
					s.DiskRefusedSince, s.DiskRefusedUntil, s.RefusedUntil = s.EndTime, due, due
					s.EnvdRefusedSince, s.EnvdRefusedUntil = silentSince, due
				})
				require.Error(t, f.removePause(t))

				stored := f.stored(t)
				assert.True(t, stored.DiskRefusedUntil.Equal(due), "%s, was due at %s", stored.DiskRefusedUntil, due)
				if dueIn > time.Second {
					assert.True(t, stored.SweepHeldUntil().Equal(due))
					assert.False(t, stored.EnvdRefusedUntil.Before(due), "the silent agent's episode lasts until that sweep")

					return
				}
				assert.False(t, stored.SweepHeldUntil().After(time.Now().Add(keepsSweepRetryAfter)))
				require.Eventually(t, func() bool {
					expired, err := f.o.sandboxStore.ExpiredItems(t.Context())

					return err == nil && len(expired) == 1
				}, time.Second, 5*time.Millisecond, "the sweep finds it at once")

				node.answer(diskWritesLostPauseErr())
				require.Error(t, f.sweepPause(t))
				_, deletes := node.counts()
				assert.Equal(t, 1, deletes)
			})
		}
	}
}

func guestPoweredOffPauseErr(t *testing.T) error {
	t.Helper()

	refusal, err := status.New(codes.ResourceExhausted, "sandbox 'x' guest agent is not responding, please retry").WithDetails(
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_ENVD_UNRESPONSIVE, HttpStatus: 503},
		&orchestrator.UserError{Code: orchestrator.UserErrorCode_GUEST_POWERED_OFF, HttpStatus: 503},
	)
	require.NoError(t, err)

	return refusal.Err()
}

// What one refused pause does to the sandbox, for every refusal. The rule: a
// kept sandbox, one whose disk lost writes, ends only by a timeout sweep past the
// limit, when the disk still lacks writes, the guest cannot take the capture, or
// its agent is silent again.
func TestRemoveSandbox_RefusedPauseKeepsOrKills(t *testing.T) {
	t.Parallel()

	const (
		kept  = ""
		limit = "timeout"
		// busy is a busy node's refusal without pause-refusal-restore, which
		// has nothing to do with the disk.
		busy = "orphaned"
	)
	type outcomes struct{ sweepBefore, sweepPast, requestBefore, requestPast string }
	always := func(outcome string) outcomes { return outcomes{outcome, outcome, outcome, outcome} }
	atLimit := outcomes{kept, limit, kept, kept}

	for name, tc := range map[string]struct {
		answer      error
		silentSince time.Duration // an earlier episode of the guest agent
		lostWrites  outcomes      // the disk is known to have lost writes
		others      outcomes      // it is not
	}{
		"the disk lacks writes":                       {diskWritesLostPauseErr(), 0, atLimit, always(kept)},
		"the guest cannot take the capture":           {unsupportedPauseErr(), 0, atLimit, always(kept)},
		"the agent is silent for the first time":      {envdUnresponsivePauseErr(t), 0, always(kept), always(kept)},
		"the agent is silent again":                   {envdUnresponsivePauseErr(t), 4 * time.Hour, atLimit, always(kept)},
		"the guest powered off":                       {guestPoweredOffPauseErr(t), 0, always(kept), always(kept)},
		"the guest powered off after a silent agent":  {guestPoweredOffPauseErr(t), 4 * time.Hour, always(kept), always(kept)},
		"the sandbox is being checkpointed":           {checkpointInProgressPauseErr(t), 0, always(kept), always(kept)},
		"the node is busy or short of disk":           {refusedPauseErr(), 0, always(kept), always(busy)},
		"the node is busy, the agent was silent once": {refusedPauseErr(), 4 * time.Hour, always(kept), always(busy)},
	} {
		for _, lost := range []bool{true, false} {
			want := tc.others
			if lost {
				want = tc.lostWrites
			}
			for _, cell := range []struct {
				name     string
				eviction bool
				past     time.Duration
				want     string
			}{
				{"sweep before the limit", true, 71 * time.Hour, want.sweepBefore},
				{"sweep past the limit", true, 73 * time.Hour, want.sweepPast},
				{"request before the limit", false, 71 * time.Hour, want.requestBefore},
				{"request past the limit", false, 73 * time.Hour, want.requestPast},
			} {
				t.Run(fmt.Sprintf("%s/lost writes %t/%s", name, lost, cell.name), func(t *testing.T) {
					t.Parallel()

					f, node := newNodeFixture(t)
					node.answer(tc.answer)
					f.update(t, func(s *sandbox.Sandbox) {
						s.AutoPause = true
						s.EndTime = time.Now().Add(-cell.past)
						passed := time.Now().Add(-time.Second)
						if lost {
							s.DiskRefusedSince, s.DiskRefusedUntil, s.RefusedUntil = s.EndTime, passed, passed
						}
						if tc.silentSince > 0 {
							s.EnvdRefusedSince, s.EnvdRefusedUntil = time.Now().Add(-tc.silentSince), passed
						}
					})
					require.Error(t, f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID,
						sandbox.RemoveOpts{Action: sandbox.StateActionPause, Eviction: cell.eviction}))

					_, deletes := node.counts()
					if cell.want != kept {
						assert.Equal(t, 1, deletes)
						assert.Equal(t, cell.want, node.reason)

						return
					}
					assert.Zero(t, deletes)
					stored := f.stored(t)
					assert.Equal(t, sandbox.StateRunning, stored.State)
					assert.Equal(t, lost || errors.Is(pauseRefusal(tc.answer), PauseRefusedDiskWritesLostError{}), stored.DiskLossUnresolved())
				})
			}
		}
	}
}

// Everything that moves the end of a kept sandbox's run, with the answer of its
// node that backs it. Nothing else does, and nothing moves it back.
func TestRanUntil_MovesOnlyWithAnAnswerForTheExecution(t *testing.T) {
	t.Parallel()

	pauseBy := func(eviction bool, answer error) func(*testing.T, refusalFixture, *nodeServer) {
		return func(t *testing.T, f refusalFixture, node *nodeServer) {
			t.Helper()
			node.answer(answer)
			_ = f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionPause, Eviction: eviction})
		}
	}
	killFor := func(reason sandbox.KillReason, gone bool) func(*testing.T, refusalFixture, *nodeServer) {
		return func(t *testing.T, f refusalFixture, node *nodeServer) {
			t.Helper()
			if gone {
				node.lose()
			}
			require.NoError(t, f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionKill, Reason: reason}))
		}
	}
	snapshot := func(reply func(f refusalFixture) *orchestrator.SandboxCheckpointResponse, answer error) func(*testing.T, refusalFixture, *nodeServer) {
		return func(t *testing.T, f refusalFixture, node *nodeServer) {
			t.Helper()
			node.checkpoint, node.checkpointErr = reply(f), answer
			_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
			require.Equal(t, answer == nil, err == nil, "%v", err)
		}
	}
	noReport := func(refusalFixture) *orchestrator.SandboxCheckpointResponse { return nil }
	for name, tc := range map[string]struct {
		event func(t *testing.T, f refusalFixture, node *nodeServer)
		moves bool
		// disk is whether the disk still lacks writes, for a record that stays.
		disk bool
	}{
		"a sweep's pause refused for lost writes": {pauseBy(true, diskWritesLostPauseErr()), true, true},
		"a requested pause refused":               {pauseBy(false, diskWritesLostPauseErr()), true, true},
		"a pause refused by a busy node":          {pauseBy(true, refusedPauseErr()), true, true},
		"a pause refused for a silent agent":      {pauseBy(true, envdUnresponsivePauseErr(t)), true, true},
		"a pause that saved it":                   {pauseBy(true, nil), true, false},
		"a pause that failed":                     {pauseBy(true, status.Error(codes.Internal, "failed")), false, false},
		"a pause that got no answer":              {pauseBy(true, status.Error(codes.Unavailable, "gone")), false, false},
		"a kill":                                  {killFor(sandbox.KillReasonRequest, false), true, false},
		"a kill the node knows nothing about":     {killFor(sandbox.KillReasonRequest, true), false, false},
		"the node reports that it ended":          {killFor(sandbox.KillReasonEndedOnNode, true), true, false},
		"a snapshot":                              {snapshot(noReport, nil), true, false},
		"a snapshot that names the execution": {snapshot(func(f refusalFixture) *orchestrator.SandboxCheckpointResponse {
			return reportedNetwork(routedPlacement(f.sbx.ExecutionID))
		}, nil), true, false},
		"a snapshot that names another execution": {snapshot(func(refusalFixture) *orchestrator.SandboxCheckpointResponse {
			return reportedNetwork(routedPlacement("another"))
		}, nil), false, true},
		"a refused snapshot": {snapshot(noReport, diskWritesLostPauseErr()), false, true},
	} {
		// The last answer came from a replica whose clock is ahead, or not.
		for clock, last := range map[string]time.Duration{"": -3 * time.Hour, ", after an answer in the future": time.Hour} {
			t.Run(name+clock, func(t *testing.T) {
				t.Parallel()

				f, node := newNodeFixture(t)
				ranUntil := time.Now().Add(last).Round(0)
				f.update(t, func(s *sandbox.Sandbox) {
					s.AutoPause = true
					s.StartTime = time.Now().Add(-11 * time.Hour)
					s.EndTime = time.Now().Add(-10 * time.Hour)
					s.DiskRefusedSince, s.DiskRefusedUntil, s.RefusedUntil = s.EndTime, time.Now().Add(-time.Second), time.Now().Add(-time.Second)
					s.RanUntil = ranUntil
				})
				tc.event(t, f, node)

				want := ranUntil
				if tc.moves && last < 0 {
					want = time.Now()
				}
				stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
				if err == nil {
					assert.WithinDuration(t, want, stored.RanUntil, time.Minute)
					assert.Equal(t, tc.disk, stored.DiskLossUnresolved())

					return
				}
				require.ErrorIs(t, err, sandbox.ErrNotFound)
				assert.False(t, tc.disk)
				if last > 0 {
					want = time.Now() // No run is billed past the moment it is reported.
				}
				require.Eventually(t, func() bool { return f.recorder.stoppedCount() == 1 }, 5*time.Second, 10*time.Millisecond)
				assert.WithinDuration(t, want, f.recorder.lastStopped().GetTimestamp().AsTime(), time.Minute)
			})
		}
	}
}

// A sweep decided to end a sandbox for its silent agent. Before it claims the
// kill, the disk is found to lack writes, and then a snapshot captures it.
func TestRemoveSandbox_SweepsKillNeedsTheRefusalItWasDecidedOn(t *testing.T) {
	t.Parallel()

	f, node := newNodeFixture(t)
	f.update(t, func(s *sandbox.Sandbox) {
		s.AutoPause, s.AutoPauseFilesystemOnly = true, true
		s.EndTime = time.Now().Add(-time.Hour)
	})
	node.answer(envdUnresponsivePauseErr(t))
	require.ErrorIs(t, f.removePause(t), PauseRefusedEnvdUnresponsiveError{})
	kill := sandbox.RemoveOpts{Action: sandbox.StateActionKill, Eviction: true, ExpectExecutionID: f.sbx.ExecutionID, Reason: sandbox.KillReasonTimeout}

	node.answer(diskWritesLostPauseErr())
	require.ErrorIs(t, f.removePause(t), PauseRefusedDiskWritesLostError{})
	f.update(t, func(s *sandbox.Sandbox) { s.DiskRefusedUntil = time.Now().Add(-time.Second) })
	require.Error(t, f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, kill))

	_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
	require.NoError(t, err)
	require.Error(t, f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, kill))
	_, deletes := node.counts()
	assert.Zero(t, deletes)
	assert.Equal(t, sandbox.StateRunning, f.stored(t).State)

	node.answer(envdUnresponsivePauseErr(t))
	require.ErrorIs(t, f.removePause(t), PauseRefusedEnvdUnresponsiveError{})
	require.NoError(t, f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, kill), "a new episode can end it again")
}

// A pause joins one that the node refuses at the given age of its transition. The
// store has the marker only until TransitionKeyTTL and answers a joined pause
// with a success after it, so the refusal has to be there before.
func TestRestoreRefusedPause_JoinedPauseGetsTheRefusal(t *testing.T) {
	t.Parallel()

	answers := func(redis.Cmder) bool { return false }
	restored := []restoreOutcome{restoreOutcomeRestored}
	// The release hangs until the time is over, so either can be seen first.
	either := []restoreOutcome{restoreOutcomeRestored, restoreOutcomeUnsettled}
	for name, tc := range map[string]struct {
		age    time.Duration
		stalls func(cmd redis.Cmder) bool
		want   []restoreOutcome
	}{
		"60 s":                           {60 * time.Second, answers, restored},
		"80 s":                           {80 * time.Second, answers, restored},
		"94 s":                           {94 * time.Second, answers, restored},
		"60 s, the lock release hangs":   {60 * time.Second, isLockRelease, restored},
		"80 s, the lock release hangs":   {80 * time.Second, isLockRelease, either},
		"80 s, every write-back hangs":   {80 * time.Second, isRestoreRunningScript, []restoreOutcome{restoreOutcomeUnsettled}},
		"89.5 s, the lock release hangs": {89500 * time.Millisecond, isLockRelease, either},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var refused atomic.Bool
			var marker string
			f, _ := newNodeFixture(t, &stalledStore{stalls: func(cmd redis.Cmder) bool {
				if refused.Load() {
					return tc.stalls(cmd)
				}
				if key, begins := beginsTransition(cmd); begins {
					marker = key
				}

				return false
			}})
			pause := sandbox.RemoveOpts{Action: sandbox.StateActionPause}
			transition, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, pause)
			require.NoError(t, err)
			transition.BegunAt = transition.BegunAt.Add(-tc.age)
			aged, err := f.client.PExpire(t.Context(), marker, sandboxredis.TransitionKeyTTL-tc.age).Result()
			require.NoError(t, err)
			require.True(t, aged)

			joined := make(chan error, 1)
			go func() { joined <- f.removePause(t) }()
			time.Sleep(200 * time.Millisecond)

			refused.Store(true)
			refusal := PauseRefusedDiskWritesLostError{}
			assert.Contains(t, tc.want, f.o.restoreRefusedPause(t.Context(), transition, refusal, pause))
			finishCtx, cancel := transitionContext(t.Context(), transition, sandboxredis.TransitionKeyTTL)
			defer cancel()
			finish(finishCtx, &sandbox.RestoredTransitionError{Refusal: refusal})
			require.ErrorIs(t, <-joined, PauseRefusedDiskWritesLostError{})
		})
	}
}

// hungSocket answers the commands it is set to late, as a connection that hangs
// for less than the client's read timeout, which is 5 s by default. The
// client does not end a command it has sent when the context ends, only refuses to
// send one after that.
type hungSocket struct {
	restoreScriptHook

	hangs  func(cmd redis.Cmder) bool
	late   time.Duration
	fails  bool // the write-back's reply is an error, and it did not land
	marker atomic.Value
	armed  atomic.Bool
}

const answersAfter = 2900 * time.Millisecond

func (h *hungSocket) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if key, begins := beginsTransition(cmd); begins {
			h.marker.Store(key)
		}
		if !h.armed.Load() || !h.hangs(cmd) {
			return next(ctx, cmd)
		}
		if err := ctx.Err(); err != nil {
			cmd.SetErr(err)

			return err
		}
		time.Sleep(h.late)
		if h.fails && isRestoreRunningScript(cmd) {
			err := errors.New("store unavailable")
			cmd.SetErr(err)

			return err
		}

		return next(context.WithoutCancel(ctx), cmd)
	}
}

func isTransitionEnd(cmd redis.Cmder) bool {
	args := cmd.Args()

	return (cmd.Name() == "evalsha" || cmd.Name() == "eval") && args[2] == 4 && isTransitionMarker(args[3].(string))
}

// Redis connections that hang must not make the write-back outlive the marker.
// Without it a refused pause made one attempt to restore the record and published
// its failure. A joined pause gets its answer from the write-back no later than
// from that, when the refusal comes late, and in any case before the marker is gone.
func TestRestoreRefusedPause_HungConnectionsDoNotDelayTheAnswer(t *testing.T) {
	t.Parallel()

	writes := func(cmd redis.Cmder) bool {
		return isRestoreRunningScript(cmd) || isLockRelease(cmd) || isTransitionEnd(cmd)
	}
	everything := func(cmd redis.Cmder) bool {
		return isTransitionEnd(cmd) || slices.ContainsFunc(cmd.Args(), func(arg any) bool {
			key, ok := arg.(string)

			return ok && isRecordKey(key)
		})
	}
	pause := sandbox.RemoveOpts{Action: sandbox.StateActionPause}
	refusal := PauseRefusedDiskWritesLostError{}

	// answer is what the joined pause gets, and the age of the transition then.
	answer := func(t *testing.T, age, late time.Duration, hangs func(redis.Cmder) bool, end func(f refusalFixture, transition sandbox.StateTransition, finish func(context.Context, error))) (time.Duration, error) {
		t.Helper()

		socket := &hungSocket{hangs: hangs, late: late, fails: true}
		f, _ := newNodeFixture(t, socket)
		transition, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, pause)
		require.NoError(t, err)
		transition.BegunAt = transition.BegunAt.Add(-age)
		aged, err := f.client.PExpire(t.Context(), socket.marker.Load().(string), sandboxredis.TransitionKeyTTL-age).Result()
		require.NoError(t, err)
		require.True(t, aged)

		type joinedAnswer struct {
			err error
			age time.Duration
		}
		joined := make(chan joinedAnswer, 1)
		go func() {
			err := f.removePause(t)
			joined <- joinedAnswer{err, time.Since(transition.BegunAt)}
		}()
		time.Sleep(200 * time.Millisecond)
		socket.armed.Store(true)
		end(f, transition, finish)
		got := <-joined

		return got.age, got.err
	}

	for name, tc := range map[string]struct {
		age   time.Duration
		late  time.Duration
		hangs func(redis.Cmder) bool
		early bool // there was time for more than one attempt
	}{
		"75 s, writes hang":                {75 * time.Second, answersAfter, writes, true},
		"79 s, writes hang":                {79 * time.Second, answersAfter, writes, false},
		"81 s, writes hang":                {81 * time.Second, answersAfter, writes, false},
		"90 s, writes hang":                {90 * time.Second, answersAfter, writes, false},
		"81 s, every command hangs":        {81 * time.Second, answersAfter, everything, false},
		"81 s, writes hang for almost 5 s": {81 * time.Second, 4900 * time.Millisecond, writes, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var single, retried error
			var singleAge, retriedAge time.Duration
			var wg sync.WaitGroup
			wg.Go(func() {
				singleAge, single = answer(t, tc.age, tc.late, tc.hangs, func(f refusalFixture, transition sandbox.StateTransition, finish func(context.Context, error)) {
					_, err := f.o.sandboxStore.RestoreRunning(t.Context(), transition, sandbox.RestoreOpts{RetryAfter: refusalRetryAfter})
					finish(t.Context(), fmt.Errorf("restore: %w", err))
				})
			})
			wg.Go(func() {
				retriedAge, retried = answer(t, tc.age, tc.late, tc.hangs, func(f refusalFixture, transition sandbox.StateTransition, finish func(context.Context, error)) {
					assert.Equal(t, restoreOutcomeUnsettled, f.o.restoreRefusedPause(t.Context(), transition, refusal, pause))
					finishCtx, cancel := transitionContext(t.Context(), transition, sandboxredis.TransitionKeyTTL)
					defer cancel()
					finish(finishCtx, &sandbox.RestoredTransitionError{Refusal: refusal})
				})
			})
			wg.Wait()
			t.Logf("one attempt: %v after %s; with retries: %v after %s", single, singleAge, retried, retriedAge)

			require.ErrorIs(t, retried, refusal)
			assert.Less(t, retriedAge, sandboxredis.TransitionKeyTTL)
			if !tc.early {
				assert.LessOrEqual(t, retriedAge, singleAge+200*time.Millisecond)
			}
		})
	}
}

// A write-back that gave up while its first command hung sends no write after it.
func TestRestoreRefusedPause_AbandonedAttemptWritesNothingMore(t *testing.T) {
	t.Parallel()

	var hung atomic.Bool
	socket := &hungSocket{late: answersAfter, hangs: func(cmd redis.Cmder) bool {
		return !isRestoreRunningScript(cmd) && hung.CompareAndSwap(false, true)
	}}
	f, _ := newNodeFixture(t, socket)
	pause := sandbox.RemoveOpts{Action: sandbox.StateActionPause}
	transition, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, pause)
	require.NoError(t, err)
	defer finish(t.Context(), nil)
	transition.BegunAt = time.Now().Add(-refusalWriteBound)
	socket.armed.Store(true)
	require.Equal(t, restoreOutcomeUnsettled, f.o.restoreRefusedPause(t.Context(), transition, PauseRefusedDiskWritesLostError{}, pause))
	require.True(t, hung.Load())
	time.Sleep(answersAfter)
	assert.Equal(t, sandbox.StatePausing, f.stored(t).State)
}

// The write-back gave up on a write that the store takes later. It lands only on the
// record its transition left, and then it is right: the sandbox runs.
func TestRestoreRefusedPause_AbandonedWriteLandsLate(t *testing.T) {
	t.Parallel()

	for name, change := range map[string]func(*sandbox.Sandbox){
		"nothing else happened": nil,
		"a kill took over":      func(s *sandbox.Sandbox) { s.State = sandbox.StateKilling },
		"a later pause": func(s *sandbox.Sandbox) {
			s.RefusedUntil = time.Now().Add(-time.Second)
		},
		"a newer execution": func(s *sandbox.Sandbox) { *s = successorOf(*s) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var recordKey atomic.Value
			socket := &hungSocket{late: answersAfter, hangs: func(cmd redis.Cmder) bool {
				if !isRestoreRunningScript(cmd) {
					return false
				}
				recordKey.Store(cmd.Args()[3].(string))

				return true
			}}
			f, node := newNodeFixture(t, socket)
			pause := sandbox.RemoveOpts{Action: sandbox.StateActionPause}
			transition, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, pause)
			require.NoError(t, err)
			transition.BegunAt = time.Now().Add(-refusalWriteBound)
			socket.armed.Store(true)
			started := time.Now()
			require.Equal(t, restoreOutcomeUnsettled, f.o.restoreRefusedPause(t.Context(), transition, PauseRefusedDiskWritesLostError{}, pause))
			require.Less(t, time.Since(started), answersAfter)
			finish(t.Context(), &sandbox.RestoredTransitionError{Refusal: PauseRefusedDiskWritesLostError{}})

			// Past the lock that the abandoned write holds, as once it expired.
			current := f.stored(t)
			require.Equal(t, sandbox.StatePausing, current.State)
			if change != nil {
				change(&current)
				require.NoError(t, f.writePastLock(t.Context(), recordKey.Load().(string), current))
				current = f.stored(t)
			}
			time.Sleep(answersAfter)

			after := f.stored(t)
			if change != nil {
				assert.Equal(t, current, after)

				return
			}
			assert.Equal(t, sandbox.StateRunning, after.State)
			assert.True(t, after.DiskLossUnresolved())
			_, deletes := node.counts()
			assert.Zero(t, deletes)
			require.ErrorIs(t, f.removePause(t), PauseRefusedDiskWritesLostError{}, "its lock is released")
		})
	}
}

// The limit ends the only copy of a disk, so a value nobody can have meant does not.
func TestDiskLossLimitReached_RefusesUnusableValues(t *testing.T) {
	t.Parallel()

	const overflowsNanoseconds = 10_000_000_000_000
	for name, tc := range map[string]struct {
		endTime time.Time
		limitMs int
		want    bool
	}{
		"at the end time without any time past it":  {endTime: time.Now().Add(-time.Second), want: true},
		"before the end time":                       {endTime: time.Now().Add(time.Hour)},
		"no end time on the record":                 {},
		"a limit too long for a duration":           {endTime: time.Now().Add(-100 * time.Hour), limitMs: overflowsNanoseconds},
		"the same limit, before the end time":       {endTime: time.Now().Add(time.Hour), limitMs: overflowsNanoseconds},
		"a limit too long, no end time on a record": {limitMs: overflowsNanoseconds},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			o := &Orchestrator{featureFlagsClient: diskLossLimitFlag(t, tc.limitMs)}
			transition := sandbox.StateTransition{Sandbox: sandbox.Sandbox{DiskRefusedSince: time.Now()}, OriginalEndTime: &tc.endTime}
			sweep := sandbox.RemoveOpts{Action: sandbox.StateActionPause, Eviction: true}
			assert.Equal(t, tc.want, o.diskLossLimitReached(t.Context(), transition, PauseRefusedDiskWritesLostError{}, sweep))
		})
	}
}

// A sandbox kept past its end time is billed for as long as its node answered for
// it: also once its disk is captured, and no longer when the node lost it.
func TestRemoveSandbox_KeptSandboxIsBilledForItsRun(t *testing.T) {
	t.Parallel()

	kill := sandbox.RemoveOpts{Action: sandbox.StateActionKill, Reason: sandbox.KillReasonRequest}
	snapshot := func(t *testing.T, f refusalFixture) {
		t.Helper()
		_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
		require.NoError(t, err)
	}
	for name, tc := range map[string]struct {
		neverLost bool
		// atFour runs 4 hours past the end time and takes late, atTen runs 10
		// hours past it.
		late   time.Duration
		atFour func(t *testing.T, f refusalFixture, node *nodeServer)
		atTen  func(t *testing.T, f refusalFixture, node *nodeServer)
		remove sandbox.RemoveOpts
		gone   bool
		hours  int
	}{
		"killed": {remove: kill, hours: 11},
		"captured, then killed": {atTen: func(t *testing.T, f refusalFixture, _ *nodeServer) {
			t.Helper()
			snapshot(t, f)
			require.False(t, f.stored(t).DiskLossUnresolved())
		}, remove: kill, hours: 11},
		"captured, then paused by the sweep": {atTen: func(t *testing.T, f refusalFixture, node *nodeServer) {
			t.Helper()
			snapshot(t, f)
			node.answer(nil)
		}, remove: sandbox.RemoveOpts{Action: sandbox.StateActionPause, Eviction: true}, hours: 11},
		"captured, refused again, then lost by its node": {atFour: func(t *testing.T, f refusalFixture, node *nodeServer) {
			t.Helper()
			snapshot(t, f)
			f.pass(t, 2*time.Hour)
			node.answer(envdUnresponsivePauseErr(t))
			require.ErrorIs(t, f.removePause(t), PauseRefusedEnvdUnresponsiveError{})
		}, late: 2 * time.Hour, remove: kill, gone: true, hours: 7},
		"captured, then lost by its node": {atFour: func(t *testing.T, f refusalFixture, _ *nodeServer) {
			t.Helper()
			snapshot(t, f)
		}, remove: kill, gone: true, hours: 5},
		"lost by its node":              {remove: kill, gone: true, hours: 1},
		"ended by itself":               {remove: sandbox.RemoveOpts{Action: sandbox.StateActionKill, Reason: sandbox.KillReasonEndedOnNode}, gone: true, hours: 11},
		"never refused for lost writes": {neverLost: true, remove: kill, hours: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f, node := newNodeFixture(t)
			f.update(t, func(s *sandbox.Sandbox) {
				s.AutoPause = true
				s.StartTime = time.Now().Add(-11 * time.Hour)
				s.EndTime = time.Now()
			})
			if !tc.neverLost {
				require.ErrorIs(t, f.sweepPause(t), PauseRefusedDiskWritesLostError{})
			}
			f.pass(t, 4*time.Hour)
			if tc.atFour != nil {
				tc.atFour(t, f, node)
			}
			f.pass(t, 6*time.Hour-tc.late)
			if tc.atTen != nil {
				tc.atTen(t, f, node)
			}
			if tc.gone {
				node.lose()
			}
			require.NoError(t, f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, tc.remove))

			require.Eventually(t, func() bool { return f.recorder.stoppedCount() == 1 }, 5*time.Second, 10*time.Millisecond)
			stopped := f.recorder.lastStopped()
			assert.InDelta(t, (time.Duration(tc.hours) * time.Hour).Seconds(), stopped.GetDuration(), 60)
			assert.WithinDuration(t, time.Now().Add(time.Duration(tc.hours-11)*time.Hour), stopped.GetTimestamp().AsTime(), time.Minute)
		})
	}
}

// The retries end with the time of their transition, whatever number of them is left.
func TestRestoreRefusedPause_RetriesEndWithTheTransition(t *testing.T) {
	t.Parallel()

	outage := &storeOutage{}
	outage.failures.Store(-1)
	f, _ := newNodeFixture(t, outage)
	pause := sandbox.RemoveOpts{Action: sandbox.StateActionPause}
	transition, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, pause)
	require.NoError(t, err)
	defer finish(t.Context(), nil)

	until := time.Now().Add(2 * time.Second)
	transition.BegunAt = until.Add(-refusalWriteBound)
	assert.Equal(t, restoreOutcomeUnsettled, f.o.restoreRefusedPause(t.Context(), transition, PauseRefusedDiskWritesLostError{}, pause))
	assert.Less(t, outage.attempts.Load(), int64(restoreAttempts))
	assert.WithinDuration(t, until, time.Now(), 1500*time.Millisecond)
}

// stalledStore answers no command of the kind it is set to until the command's
// context ends, and none for longer than stallLimit.
type stalledStore struct {
	restoreScriptHook

	stalls func(cmd redis.Cmder) bool
	// sent stalls as a connection does that has sent the command: for
	// answersAfter, whatever the context says.
	sent bool
}

const stallLimit = 20 * time.Second

func (h *stalledStore) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !h.stalls(cmd) {
			return next(ctx, cmd)
		}
		done, limit := ctx.Done(), stallLimit
		if h.sent {
			done, limit = nil, answersAfter
		}
		select {
		case <-done:
		case <-time.After(limit):
		}
		err := errors.New("store stalled")
		cmd.SetErr(err)

		return err
	}
}

// A pause whose refusal arrives late, against a store that has stopped answering.
// Neither the first attempt nor the read of the owner takes the time an earlier
// one would, and a store that answers still gets the record back.
func TestRestoreRefusedPause_LateStart(t *testing.T) {
	t.Parallel()

	ownerRead := func() func(redis.Cmder) bool {
		var restored atomic.Bool

		return func(cmd redis.Cmder) bool {
			if isRestoreRunningScript(cmd) {
				restored.Store(true)

				return false
			}

			return restored.Load() && cmd.Name() == "get" && isRecordKey(cmd.Args()[1].(string))
		}
	}
	for name, tc := range map[string]struct {
		stalls func(cmd redis.Cmder) bool
		sent   bool
		want   restoreOutcome
	}{
		"the store answers":                            {stalls: func(redis.Cmder) bool { return false }, want: restoreOutcomeRestored},
		"the first attempt hangs":                      {stalls: isRestoreRunningScript, want: restoreOutcomeUnsettled},
		"the read of the owner hangs":                  {stalls: ownerRead(), want: restoreOutcomeRestored},
		"the first attempt hangs after it is sent":     {stalls: isRestoreRunningScript, sent: true, want: restoreOutcomeUnsettled},
		"the read of the owner hangs after it is sent": {stalls: ownerRead(), sent: true, want: restoreOutcomeRestored},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f, _ := newNodeFixture(t, &stalledStore{stalls: tc.stalls, sent: tc.sent})
			pause := sandbox.RemoveOpts{Action: sandbox.StateActionPause}
			transition, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, pause)
			require.NoError(t, err)
			defer finish(t.Context(), nil)

			started := time.Now()
			transition.BegunAt = started.Add(-refusalWriteBound - time.Second)
			assert.Equal(t, tc.want, f.o.restoreRefusedPause(t.Context(), transition, PauseRefusedDiskWritesLostError{}, pause))
			assert.Less(t, time.Since(started), restoreAttemptTimeout/2)
		})
	}
}

// The marker of a transition starts to run out when the store writes it, not when
// the caller hears of it. What follows a late reply, up to the answer for the
// pauses that joined, is bound by the marker.
func TestRemoveSandbox_LateTransitionReplyShortensTheRest(t *testing.T) {
	t.Parallel()

	reply := &lateBeginReply{delay: 2 * time.Second, deadlines: map[string]time.Time{}}
	f, _ := newNodeFixture(t, reply)
	require.ErrorIs(t, f.removePause(t), PauseRefusedDiskWritesLostError{})

	reply.mu.Lock()
	defer reply.mu.Unlock()
	require.False(t, reply.written.IsZero())
	assert.WithinRange(t, reply.deadlines["owner read"], reply.written, reply.written.Add(refusalWriteBound))
	assert.WithinRange(t, reply.deadlines["result"], reply.written, reply.written.Add(sandboxredis.TransitionKeyTTL))
}

// beginsTransition returns the marker's key for the script that begins a transition.
func beginsTransition(cmd redis.Cmder) (string, bool) {
	args := cmd.Args()
	if (cmd.Name() != "evalsha" && cmd.Name() != "eval") || args[2] != 4 || !isTransitionMarker(args[4].(string)) {
		return "", false
	}

	return args[4].(string), true
}

func isLockRelease(cmd redis.Cmder) bool {
	args := cmd.Args()

	return (cmd.Name() == "evalsha" || cmd.Name() == "eval") && len(args) == 6 && args[2] == 2 && strings.Contains(args[3].(string), "lock:sandbox:")
}

// lateBeginReply delays the reply to the script that begins a transition, and
// keeps the deadlines of the commands that follow the restore.
type lateBeginReply struct {
	restoreScriptHook

	delay time.Duration

	mu        sync.Mutex
	written   time.Time
	restored  bool
	deadlines map[string]time.Time
}

func (h *lateBeginReply) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		deadline, _ := ctx.Deadline()
		args := cmd.Args()
		script := cmd.Name() == "evalsha" || cmd.Name() == "eval"
		h.mu.Lock()
		switch {
		case isRestoreRunningScript(cmd):
			h.restored = true
		case h.restored && cmd.Name() == "get" && isRecordKey(args[1].(string)):
			h.deadlines["owner read"] = deadline
		case h.restored && script && isTransitionMarker(args[3].(string)):
			h.deadlines["result"] = deadline
		}
		h.mu.Unlock()

		sent := time.Now()
		err := next(ctx, cmd)
		if _, begins := beginsTransition(cmd); begins && err == nil {
			h.mu.Lock()
			h.written = sent
			h.mu.Unlock()
			time.Sleep(h.delay)
		}

		return err
	}
}

// storeOutage fails the restores of a refused pause: the first failures of them,
// or every one while it is negative. With commit, the store applied the write
// and only its reply was lost.
type storeOutage struct {
	restoreScriptHook

	failures  atomic.Int64
	commit    bool
	attempts  atomic.Int64
	committed func(recordKey string)
}

func (h *storeOutage) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !isRestoreRunningScript(cmd) {
			return next(ctx, cmd)
		}
		h.attempts.Add(1)
		left := h.failures.Load()
		if left == 0 {
			return next(ctx, cmd)
		}
		if left > 0 {
			h.failures.Add(-1)
		}
		if h.commit {
			if err := next(ctx, cmd); err != nil {
				return err
			}
			if h.committed != nil {
				h.committed(cmd.Args()[3].(string))
			}
		}
		err := errors.New("store unavailable")
		cmd.SetErr(err)

		return err
	}
}

// The store fails the write that puts a refused pause's record back, or applies
// it and loses the reply. The sandbox is the only copy of its disk, so neither
// may kill it or remove its record.
func TestRemoveSandbox_LostDiskWritesSurviveAFailedRestore(t *testing.T) {
	t.Parallel()

	requireKept := func(t *testing.T, f refusalFixture, node *nodeServer) sandbox.Sandbox {
		t.Helper()
		_, deletes := node.counts()
		assert.Zero(t, deletes, "the node is not asked to kill the sandbox")
		assert.Zero(t, f.recorder.stoppedCount())

		return f.stored(t)
	}

	for name, commit := range map[string]bool{"write failed": false, "reply lost": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			outage := &storeOutage{commit: commit}
			outage.failures.Store(2)
			if commit {
				outage.failures.Store(1)
			}
			f, node := newNodeFixture(t, outage)

			err := f.removePause(t)
			stored := requireKept(t, f, node)
			require.ErrorIs(t, err, PauseRefusedDiskWritesLostError{})
			assert.Equal(t, sandbox.StateRunning, stored.State)
			assert.WithinDuration(t, f.sbx.EndTime, stored.EndTime, time.Second)
			assert.True(t, stored.DiskLossUnresolved())
			assert.Equal(t, map[string]int64{"restored/request": 1}, f.restoreOutcomes(t))
		})
	}

	t.Run("reply lost, a newer pause in flight", func(t *testing.T) {
		t.Parallel()

		var f refusalFixture
		newer := make(chan error, 1)
		outage := &storeOutage{commit: true, committed: func(key string) {
			// Written past the lock the restore holds.
			pausing := f.stored(t)
			pausing.State = sandbox.StatePausing
			newer <- f.writePastLock(t.Context(), key, pausing)
		}}
		outage.failures.Store(1)
		f, node := newNodeFixture(t, outage)

		err := f.removePause(t)
		require.NoError(t, <-newer)
		stored := requireKept(t, f, node)
		require.ErrorIs(t, err, PauseRefusedDiskWritesLostError{})
		assert.Equal(t, sandbox.StatePausing, stored.State, "the newer pause keeps its transition")
	})

	t.Run("reply lost, a newer execution", func(t *testing.T) {
		t.Parallel()

		var f refusalFixture
		var resumed sandbox.Sandbox
		outage := &storeOutage{commit: true, committed: func(key string) {
			resumed = successorOf(f.sbx)
			assert.NoError(t, f.writePastLock(t.Context(), key, resumed))
		}}
		outage.failures.Store(1)
		f, node := newNodeFixture(t, outage)

		err := f.removePause(t)
		stored := requireKept(t, f, node)
		require.ErrorIs(t, err, sandbox.ErrExecutionMismatch)
		assert.Equal(t, resumed.ExecutionID, stored.ExecutionID)
		assert.Equal(t, sandbox.StateRunning, stored.State)
		assert.False(t, stored.DiskLossUnresolved())
		assert.Equal(t, map[string]int64{"superseded/request": 1}, f.restoreOutcomes(t))
	})
}

// The store stays down for the whole of the bounded retry. Neither the VM nor
// the record goes with the refusal; the sweep ends the record once it is stale,
// as it does any record left pausing.
func TestRemoveSandbox_LostDiskWritesWithTheStoreDown(t *testing.T) {
	t.Parallel()

	outage := &storeOutage{}
	outage.failures.Store(-1)
	f, node := newNodeFixture(t, outage)
	f.update(t, func(s *sandbox.Sandbox) { s.AutoPause = true })

	require.ErrorIs(t, f.removePause(t), PauseRefusedDiskWritesLostError{})
	assert.Equal(t, int64(restoreAttempts), outage.attempts.Load())
	assert.Equal(t, map[string]int64{"unsettled/request": 1}, f.restoreOutcomes(t))
	assert.Equal(t, sandbox.StatePausing, f.stored(t).State)
	_, deletes := node.counts()
	assert.Zero(t, deletes)
	assert.Zero(t, f.recorder.stoppedCount())

	outage.failures.Store(0)
	require.ErrorIs(t, f.removePause(t), ErrSandboxOperationFailed, "a later pause reports no snapshot that nobody took")
	assert.Equal(t, sandbox.StatePausing, f.stored(t).State)

	f.update(t, func(s *sandbox.Sandbox) { s.EndTime = s.EndTime.Add(-sandbox.StaleCutoff) })
	f.startSweeps(t, metricnoop.NewMeterProvider().Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator"))
	require.Eventually(t, func() bool {
		_, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)

		return errors.Is(err, sandbox.ErrNotFound)
	}, 10*time.Second, 10*time.Millisecond)
	pauses, _ := node.counts()
	assert.Equal(t, 1, pauses)
}

// removalOutage fails the removals of a sandbox's record while it is set.
type removalOutage struct {
	restoreScriptHook

	down     atomic.Bool
	attempts atomic.Int64
}

func (h *removalOutage) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !h.down.Load() || !isRemoveSandboxScript(cmd) {
			return next(ctx, cmd)
		}
		h.attempts.Add(1)
		err := errors.New("store unavailable")
		cmd.SetErr(err)

		return err
	}
}

// isRemoveSandboxScript reports the only script whose second key is the gone
// set of a record.
func isRemoveSandboxScript(cmd redis.Cmder) bool {
	if cmd.Name() != "evalsha" && cmd.Name() != "eval" {
		return false
	}
	args := cmd.Args()
	if len(args) < 6 {
		return false
	}
	record, _ := args[3].(string)
	second, _ := args[4].(string)

	return isRecordKey(record) && strings.Contains(second, "gone")
}

// A pause took its snapshot and only the removal of its record failed. Every
// later pause finds the sandbox paused, and the first that can removes the record.
func TestRemoveSandbox_CompletedPauseWhoseRecordStayed(t *testing.T) {
	t.Parallel()

	outage := &removalOutage{}
	f, node := newNodeFixture(t, outage)
	node.answer(nil)

	outage.down.Store(true)
	require.NoError(t, f.removePause(t))
	require.Equal(t, sandbox.StatePausing, f.stored(t).State)
	require.ErrorIs(t, f.removePause(t), ErrSandboxNotFound, "the answer of a paused sandbox")
	assert.GreaterOrEqual(t, outage.attempts.Load(), int64(2), "each pause tries the removal")
	assert.Equal(t, sandbox.StatePausing, f.stored(t).State)

	outage.down.Store(false)
	require.ErrorIs(t, f.removePause(t), ErrSandboxNotFound)
	_, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound)
	require.ErrorIs(t, f.removePause(t), ErrSandboxNotFound)

	pauses, deletes := node.counts()
	assert.Equal(t, 1, pauses)
	assert.Zero(t, deletes)
	assert.Len(t, f.builds(t, types.BuildStatusGroupReady), 1)
}

// A ready snapshot of the sandbox does not prove that its last pause completed.
func TestRemoveSandbox_OlderSnapshotIsNoCompletedPause(t *testing.T) {
	t.Parallel()

	for name, capture := range map[string]func(t *testing.T, f refusalFixture, node *nodeServer){
		"a checkpoint of this execution": func(t *testing.T, f refusalFixture, _ *nodeServer) {
			t.Helper()
			target, ok := f.o.nodes.Get(f.o.scopedNodeID(consts.LocalClusterID, "node-1"))
			require.True(t, ok)
			build, err := f.o.beginSnapshotBuild(t.Context(), f.sbx, target, false)
			require.NoError(t, err)
			require.NoError(t, f.o.finishSnapshotBuild(t.Context(), build, false, false))
		},
		"a pause of an earlier execution": func(t *testing.T, f refusalFixture, node *nodeServer) {
			t.Helper()
			node.answer(nil)
			require.NoError(t, f.removePause(t))
			node.answer(diskWritesLostPauseErr())
			resumed := successorOf(f.sbx)
			resumed.NodeID = f.sbx.NodeID
			require.NoError(t, f.o.sandboxStore.Add(t.Context(), resumed, nil))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			outage := &storeOutage{}
			f, node := newNodeFixture(t, outage)
			capture(t, f, node)
			require.Len(t, f.builds(t, types.BuildStatusGroupReady), 1)

			outage.failures.Store(-1)
			require.ErrorIs(t, f.removePause(t), PauseRefusedDiskWritesLostError{})
			outage.failures.Store(0)
			require.ErrorIs(t, f.removePause(t), ErrSandboxOperationFailed)
			assert.Equal(t, sandbox.StatePausing, f.stored(t).State, "the record of the only copy stays")
			_, deletes := node.counts()
			assert.Zero(t, deletes)
		})
	}
}

// A checkpoint the node completed proves the disk, so it ends the episode and
// the window that kept the sweep away.
func TestCreateSnapshotTemplate_EndsTheLostDiskWritesEpisode(t *testing.T) {
	t.Parallel()

	f := newKindFixture(t, nil)
	until := time.Now().Add(time.Hour)
	_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
		s.DiskRefusedSince = time.Now().Add(-time.Hour)
		s.DiskRefusedUntil, s.RefusedUntil = until, until

		return s, nil
	})
	require.NoError(t, err)

	_, err = f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
	require.NoError(t, err)

	stored, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, sandbox.StateRunning, stored.State)
	assert.True(t, stored.DiskRefusedSince.IsZero())
	assert.True(t, stored.SweepHeldUntil().IsZero())
}

// The guest agent misses a check while the disk's writes are lost, then the disk
// is captured. A later miss opens an episode of its own, with the whole time a
// guest agent gets to recover.
func TestAutoPause_GuestAgentEpisodeEndsWithTheLostDiskWrites(t *testing.T) {
	t.Parallel()

	f, node := newNodeFixture(t)
	f.update(t, func(s *sandbox.Sandbox) {
		s.AutoPause, s.AutoPauseFilesystemOnly = true, true
		s.EndTime = time.Now().Add(-time.Minute)
	})
	f.startSweeps(t, metricnoop.NewMeterProvider().Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator"))
	f.awaitHeld(t)
	node.answer(envdUnresponsivePauseErr(t))
	f.passUnderSweeps(t, time.Hour)
	f.awaitHeld(t)
	require.False(t, f.stored(t).EnvdRefusedSince.IsZero())
	f.pass(t, time.Hour)

	_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		pauses, deletes := node.counts()

		return pauses > 2 || deletes > 0
	}, 10*time.Second, 5*time.Millisecond, "the sandbox is past its end time, so a sweep asks at once")
	f.awaitHeld(t)
	_, deletes := node.counts()
	assert.Zero(t, deletes)
	assert.WithinDuration(t, time.Now(), f.stored(t).EnvdRefusedSince, 10*time.Second)
}

type joinedContextKey struct{}

// joinHook closes the channel a command's context carries once that command
// has read a transition marker that exists: its caller is then a waiter.
type joinHook struct{}

func (joinHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (joinHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func (joinHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		err := next(ctx, cmd)
		if joined, ok := ctx.Value(joinedContextKey{}).(func()); ok && err == nil && cmd.Name() == "get" && isTransitionMarker(cmd.Args()[1].(string)) {
			joined()
		}

		return err
	}
}

// joinPause starts a pause, holds it on the node until one more removal per
// action waits for it, and returns the answers, the pause's own first.
func (f refusalFixture) joinPause(t *testing.T, node *nodeServer, actions ...sandbox.StateAction) []error {
	t.Helper()

	pausing, release := make(chan struct{}), make(chan struct{})
	node.onPause = func() {
		close(pausing)
		<-release
	}
	await := func(ch <-chan struct{}, what string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			require.Fail(t, what)
		}
	}

	var answers []chan error
	remove := func(action sandbox.StateAction) (joined <-chan struct{}) {
		done, waiting := make(chan error, 1), make(chan struct{})
		answers = append(answers, done)
		ctx := context.WithValue(t.Context(), joinedContextKey{}, sync.OnceFunc(func() { close(waiting) }))
		go func() {
			done <- f.o.RemoveSandbox(ctx, f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: action, Reason: sandbox.KillReasonRequest})
		}()

		return waiting
	}
	remove(sandbox.StateActionPause)
	await(pausing, "the node never got the pause")
	for _, action := range actions {
		await(remove(action), "the "+action.Name+" never joined")
	}
	_, deletes := node.counts()
	assert.Zero(t, deletes, "a kill waits for the pause")
	close(release)

	errs := make([]error, len(answers))
	for i, answer := range answers {
		select {
		case errs[i] = <-answer:
		case <-time.After(10 * time.Second):
			require.Fail(t, "a removal never returned")
		}
	}

	return errs
}

// A second pause and a kill join the pause the node refuses for lost disk
// writes: the pause gets that refusal, and the kill ends the restored sandbox
// once, as the only thing that does.
func TestRemoveSandbox_PauseAndKillJoinALostDiskWritesRefusal(t *testing.T) {
	t.Parallel()

	f, node := newNodeFixture(t, joinHook{})
	errs := f.joinPause(t, node, sandbox.StateActionPause, sandbox.StateActionKill)
	for _, err := range errs[:2] {
		require.ErrorIs(t, err, PauseRefusedDiskWritesLostError{})
		require.NotErrorIs(t, err, PauseQueueExhaustedError{})
	}
	require.NoError(t, errs[2])

	pauses, deletes := node.counts()
	assert.Equal(t, 1, pauses, "the second pause did not ask the node again")
	assert.Equal(t, 1, deletes, "the requested kill, and no other")
	_, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound)
	require.Eventually(t, func() bool { return f.recorder.stoppedCount() == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, map[string]int64{"restored/request": 1}, f.restoreOutcomes(t))
}

// A second pause joins one that succeeds: both succeed on the one capture.
func TestRemoveSandbox_PauseJoinsASuccessfulPause(t *testing.T) {
	t.Parallel()

	f, node := newNodeFixture(t, joinHook{})
	node.answer(nil)
	for _, err := range f.joinPause(t, node, sandbox.StateActionPause) {
		require.NoError(t, err)
	}

	pauses, deletes := node.counts()
	assert.Equal(t, 1, pauses)
	assert.Zero(t, deletes)
	assert.Len(t, f.builds(t, types.BuildStatusGroupReady), 1)
	assert.Empty(t, f.builds(t, types.BuildStatusGroupFailed))
	assert.Empty(t, f.restoreOutcomes(t))
	_, err := f.o.sandboxStore.Get(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
	require.ErrorIs(t, err, sandbox.ErrNotFound)
}
