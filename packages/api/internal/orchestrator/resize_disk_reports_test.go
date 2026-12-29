package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	orchestratorgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func userError(t *testing.T, code codes.Code, detail orchestratorgrpc.UserErrorCode) error {
	t.Helper()

	st, err := status.New(code, "refused").WithDetails(&orchestratorgrpc.UserError{Code: detail})
	require.NoError(t, err)

	return st.Err()
}

func (f diskRunFixture) change(t *testing.T, change func(*sandbox.Sandbox)) {
	t.Helper()

	_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, func(sbx sandbox.Sandbox) (sandbox.Sandbox, error) {
		change(&sbx)

		return sbx, nil
	})
	require.NoError(t, err)
}

// loseAnswer has the node grow the disk to resizeNewMB without anyone learning
// of it.
func (f diskRunFixture) loseAnswer(t *testing.T) {
	t.Helper()

	f.client.set(func(n *growingNode) { n.answer, n.silent = status.Error(codes.Unavailable, "connection reset"), true })
	require.NotNil(t, f.resize(t.Context(), resizeNewMB))
	f.client.set(func(n *growingNode) { n.answer = nil })
	require.True(t, f.record(t).DiskSizeInDoubt())
}

func (f diskRunFixture) requireStopped(t *testing.T, sizeMB int64, confirmed bool) {
	t.Helper()

	select {
	case event := <-f.stopped:
		assert.Equal(t, sizeMB, event.GetDiskSizeMb())
		require.NotNil(t, event.DiskSizeConfirmed)
		assert.Equal(t, confirmed, event.GetDiskSizeConfirmed())
	case <-time.After(5 * time.Second):
		require.Fail(t, "no stopped event")
	}
}

func (f diskRunFixture) kill(t *testing.T) error {
	t.Helper()

	return f.o.RemoveSandbox(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: sandbox.StateActionKill})
}

// A migration keeps the execution, so a report's node has to be checked too.
func TestRepairDiskSize_BelievesOnlyTheNodeOnRecord(t *testing.T) {
	t.Parallel()

	const confirmedMB, openMB = int64(4096), int64(8192)
	for _, tt := range []struct {
		name       string
		moved      func(*sandbox.Sandbox)
		reportedMB int64
		believed   bool
	}{
		{name: "the current node", reportedMB: openMB, believed: true},
		{name: "a former node", moved: func(sbx *sandbox.Sandbox) { sbx.NodeID = "node-2" }, reportedMB: resizeOldMB},
		{name: "a former node with a larger size", moved: func(sbx *sandbox.Sandbox) { sbx.NodeID = "node-2" }, reportedMB: openMB},
		{name: "a node of that name in another cluster", moved: func(sbx *sandbox.Sandbox) { sbx.ClusterID = uuid.New() }, reportedMB: openMB},
		{name: "the current node below a confirmed size", reportedMB: resizeOldMB},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			open := []sandbox.DiskResize{{SizeMB: openMB}}
			f.change(t, func(sbx *sandbox.Sandbox) {
				sbx.TotalDiskSizeMB, sbx.DiskResizes = confirmedMB, open
				if tt.moved != nil {
					tt.moved(sbx)
				}
			})
			f.client.diskMB = tt.reportedMB

			err := f.node.RepairDiskSize(t.Context(), f.o.sandboxStore, f.sbx.TeamID, f.sbx.SandboxID, f.sbx.ExecutionID)
			syncErr := f.node.Sync(t.Context(), f.o.sandboxStore)
			require.NoError(t, syncErr)
			record := f.record(t)
			if tt.believed {
				require.NoError(t, err)
				assert.Equal(t, openMB, record.TotalDiskSizeMB)

				return
			}
			require.Error(t, err)
			assert.Equal(t, confirmedMB, record.TotalDiskSizeMB)
			assert.Equal(t, open, record.DiskResizes)
		})
	}
}

// The first grow reached the host's disk but not the guest's filesystem. What
// becomes of a later, larger one says nothing about that.
func TestResizeSandboxDisk_LargerResizeKeepsAnUnfinishedOne(t *testing.T) {
	t.Parallel()

	for name, answer := range map[string]error{
		"refused for space":               status.Error(codes.ResourceExhausted, "full"),
		"refused while running":           userError(t, codes.FailedPrecondition, orchestratorgrpc.UserErrorCode_DISK_RESIZE_RESTART_REQUIRED),
		"refused during a snapshot":       userError(t, codes.ResourceExhausted, orchestratorgrpc.UserErrorCode_CHECKPOINT_IN_PROGRESS),
		"refused by a downgraded node":    status.Error(codes.Unimplemented, "unknown method"),
		"lost before it reached the node": status.Error(codes.Unavailable, "connection refused"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			f.client.answer = status.Error(codes.Internal, "the guest's filesystem did not grow")
			require.NotNil(t, f.resize(t.Context(), resizeNewMB))
			require.Equal(t, resizeNewMB, f.record(t).TotalDiskSizeMB)

			f.client.set(func(n *growingNode) { n.answer, n.refusal = nil, answer })
			require.NotNil(t, f.resize(t.Context(), resizeNewMB+1))
			assert.Equal(t, []sandbox.DiskResize{{SizeMB: resizeNewMB}}, f.record(t).DiskResizes)

			f.client.set(func(n *growingNode) { n.refusal = nil })
			sent := len(f.client.callsMade())
			require.Nil(t, f.resize(t.Context(), resizeNewMB))
			assert.Equal(t, []string{"resize"}, f.client.callsMade()[sent:], "the repeat reaches the node")
			assert.Empty(t, f.record(t).DiskResizes)
		})
	}
}

// The node calls a disk that is already larger a success. Only its guest's part
// of the smaller size is finished then.
func TestResizeSandboxDisk_SmallerResizeKeepsAnUnfinishedLargerOne(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.loseAnswer(t)
	f.client.set(func(n *growingNode) { n.silent, n.claimMB = false, new(resizeNewMB) })
	sizeMB, apiErr := f.o.ResizeSandboxDisk(t.Context(), f.sbx.TeamID, f.limits, f.sbx.SandboxID, resizeNewMB-1)
	require.Nil(t, apiErr)
	assert.Equal(t, resizeNewMB, sizeMB, "the answer has the disk's size, not the one asked for")
	record := f.record(t)
	assert.Equal(t, resizeNewMB, record.TotalDiskSizeMB)
	assert.Equal(t, []sandbox.DiskResize{{SizeMB: resizeNewMB}}, record.DiskResizes)
}

func TestPause_SnapshotKeepsAnUnfinishedResize(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.client.answer = status.Error(codes.Internal, "the guest's filesystem did not grow")
	require.NotNil(t, f.resize(t.Context(), resizeNewMB))
	require.NoError(t, f.removePause(t))

	snapshot, err := f.o.sqlcDB.GetLastSnapshot(t.Context(), f.sbx.SandboxID)
	require.NoError(t, err)
	assert.Equal(t, []int64{resizeNewMB}, snapshot.EnvBuild.DiskResizesMb)
}

func TestResizeSandboxDisk_LostOutcomesDoNotPileUp(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.client.answer, f.client.silent = status.Error(codes.Unavailable, "connection reset"), true
	for range maxUnsettledDiskResizes + 2 {
		apiErr := f.resize(t.Context(), resizeNewMB)
		require.NotNil(t, apiErr)
		assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
	}
	assert.Equal(t, []sandbox.DiskResize{{SizeMB: resizeNewMB}}, f.record(t).DiskResizes)

	f.change(t, func(sbx *sandbox.Sandbox) {
		for i := range int64(maxUnsettledDiskResizes) {
			sbx.DiskResizes = append(sbx.DiskResizes, sandbox.DiskResize{SizeMB: resizeNewMB + i + 1})
		}
	})
	apiErr := f.resize(t.Context(), resizeNewMB)
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusServiceUnavailable, apiErr.Code)
}

// Retries of a resize that end before the node is asked each leave an entry. With the
// size already on record nothing is in doubt, so no sync asks the node either.
func TestResizeSandboxDisk_FullRecordIsSettledByTheNode(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.client.set(func(n *growingNode) { n.diskMB = resizeNewMB })
	f.change(t, func(sbx *sandbox.Sandbox) {
		sbx.TotalDiskSizeMB = resizeNewMB
		for range maxUnsettledDiskResizes {
			sbx.DiskResizes = append(sbx.DiskResizes, sandbox.DiskResize{ID: uuid.NewString(), SizeMB: resizeNewMB})
		}
	})
	require.False(t, f.record(t).DiskSizeInDoubt())
	require.Nil(t, f.resize(t.Context(), resizeNewMB))
	after := f.record(t)
	assert.Empty(t, after.DiskResizes)
	assert.Equal(t, resizeNewMB, after.TotalDiskSizeMB)
}

// A fork's children start from its checkpoint's build, so that build says how
// large the captured disk is and what is still open on it.
func TestCheckpoint_ForkBuildHasTheCapturedDisk(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		silent  bool
		claimMB *int64
		sizeMB  int64
	}{
		"from the size asked for before it": {sizeMB: resizeNewMB},
		"from its reply":                    {silent: true, sizeMB: resizeNewMB},
		"no size that can be true":          {claimMB: new(int64(0)), sizeMB: resizeOldMB},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			f.loseAnswer(t)
			f.client.set(func(n *growingNode) { n.silent, n.claimMB = tt.silent, tt.claimMB })

			fork, err := f.o.CreateForkCheckpoint(t.Context(), f.sbx.TeamID, f.sbx.SandboxID)
			require.NoError(t, err)
			assert.Equal(t, &tt.sizeMB, fork.Build.TotalDiskSizeMb)
			assert.Equal(t, tt.sizeMB-resizeOldMB, fork.Build.FreeDiskSizeMb)
			assert.Equal(t, []int64{resizeNewMB}, fork.Build.DiskResizesMb, "the guest may not have used the larger disk yet")
			assert.Equal(t, resizeOldMB, f.record(t).TotalDiskSizeMB, "the source's is left to the next sync")
		})
	}
}

// The size learned during a checkpoint goes to the snapshot's build. The record of the
// source gets it from the next sync of the node.
func TestCheckpoint_LeavesTheSourcesSizeToTheNextSync(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name         string
		silent       bool
		publishFails bool
	}{
		{name: "from the size asked for before it"},
		{name: "from its reply", silent: true},
		{name: "although the snapshot's build cannot be published", silent: true, publishFails: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			f.loseAnswer(t)
			f.client.set(func(n *growingNode) { n.silent = tt.silent })
			if tt.publishFails {
				f.client.checkpointed = func() {
					assert.NoError(t, f.o.sqlcDB.TestsRawSQL(t.Context(), "ALTER TABLE public.snapshots RENAME TO snapshots_gone"))
				}
			}

			_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
			require.Equal(t, tt.publishFails, err != nil, "%v", err)

			source := f.record(t)
			assert.Equal(t, sandbox.StateRunning, source.State)
			assert.True(t, source.DiskSizeInDoubt())
			assert.Equal(t, resizeOldMB, source.TotalDiskSizeMB)

			f.client.set(func(n *growingNode) { n.silent = false })
			require.NoError(t, f.node.Sync(t.Context(), f.o.sandboxStore))
			source = f.record(t)
			assert.Equal(t, resizeNewMB, source.TotalDiskSizeMB)
			assert.Equal(t, []sandbox.DiskResize{{SizeMB: resizeNewMB}}, source.DiskResizes, "the guest may not have used the larger disk yet")

			f.client.set(func(n *growingNode) { n.silent = true })
			require.NoError(t, f.kill(t))
			f.requireStopped(t, resizeNewMB, true)
		})
	}
}

// A checkpoint that ends early gives back a running sandbox, or ends it. What the node
// said before that is not kept: the stop asks the node again, and without an answer it
// reports the size on record as unconfirmed.
func TestCheckpoint_SizeAfterItsFailure(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		fail  func(*testing.T, diskRunFixture)
		ended bool
	}{
		"the node refuses it": {fail: func(t *testing.T, f diskRunFixture) {
			t.Helper()

			f.client.set(func(n *growingNode) {
				n.refusal = userError(t, codes.FailedPrecondition, orchestratorgrpc.UserErrorCode_CHECKPOINT_IN_PROGRESS)
			})
		}},
		"its build cannot begin": {fail: func(t *testing.T, f diskRunFixture) {
			t.Helper()

			f.o.sqlcDB = unreachableDB(t)
		}},
		"it fails and ends the sandbox": {ended: true, fail: func(t *testing.T, f diskRunFixture) {
			t.Helper()

			f.client.set(func(n *growingNode) { n.refusal = status.Error(codes.Internal, "the VM is gone") })
		}},
	} {
		for answer, answers := range map[string]bool{"and the node still answers": true, "and the node no longer answers": false} {
			t.Run(name+" "+answer, func(t *testing.T) {
				t.Parallel()

				f := newDiskRunFixture(t)
				f.loseAnswer(t)
				tt.fail(t, f)
				f.client.set(func(n *growingNode) {
					n.silent = false
					n.sized = func() { n.silent = !answers }
				})

				_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
				require.Error(t, err)
				if !tt.ended {
					record := f.record(t)
					assert.Equal(t, sandbox.StateRunning, record.State)
					assert.True(t, record.DiskSizeInDoubt())
					require.NoError(t, f.kill(t))
				}
				if answers {
					f.requireStopped(t, resizeNewMB, true)
				} else {
					f.requireStopped(t, resizeOldMB, false)
				}
			})
		}
	}
}

// A checkpoint that learns a size ends as one that does not, whatever the store does.
func TestCheckpoint_LearnedSizeChangesNothing(t *testing.T) {
	t.Parallel()

	// The faults begin once the node told the size, or when it captures the disk.
	checkpoint := func(t *testing.T, fault storeFault, inDoubt, silent bool) time.Duration {
		t.Helper()

		f := newDiskRunFixture(t)
		hook, armed := fault()
		f.refusalFixture.client.AddHook(hook)
		if inDoubt {
			f.loseAnswer(t)
		}
		arm := sync.OnceFunc(func() { armed.Store(true) })
		f.client.set(func(n *growingNode) { n.silent, n.sized, n.checkpointed = silent, arm, arm })

		began := time.Now()
		_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
		took := time.Since(began)
		require.NoError(t, err)
		assert.Equal(t, sandbox.StateRunning, f.record(t).State)

		return took
	}
	for name, fault := range storeFaults() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var nothing, before, reply time.Duration
			var wg sync.WaitGroup
			wg.Go(func() { nothing = checkpoint(t, fault, false, false) })
			wg.Go(func() { before = checkpoint(t, fault, true, false) })
			wg.Go(func() { reply = checkpoint(t, fault, true, true) })
			wg.Wait()
			t.Logf("took %s without a learned size, %s with one from before it and %s with one from its reply", nothing, before, reply)
			assert.InDelta(t, nothing.Seconds(), before.Seconds(), 1)
			assert.InDelta(t, nothing.Seconds(), reply.Seconds(), 1)
		})
	}
}

// The size that a refused pause learned is left to the next sync of the node.
func TestRefusedPause_LeavesTheSizeToTheNextSync(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	f.loseAnswer(t)
	f.client.set(func(n *growingNode) {
		n.silent = false
		n.refusal = userError(t, codes.ResourceExhausted, orchestratorgrpc.UserErrorCode_CHECKPOINT_IN_PROGRESS)
	})

	require.Error(t, f.removePause(t))
	record := f.record(t)
	assert.Equal(t, sandbox.StateRunning, record.State)
	assert.True(t, record.DiskSizeInDoubt())

	require.NoError(t, f.node.Sync(t.Context(), f.o.sandboxStore))
	record = f.record(t)
	assert.False(t, record.DiskSizeInDoubt())
	assert.Equal(t, resizeNewMB, record.TotalDiskSizeMB)
}

// refusingNode refuses every pause for lost disk writes, and calls refusing before.
type refusingNode struct {
	*growingNode

	refusing func()
}

func (n refusingNode) Pause(context.Context, *orchestratorgrpc.SandboxPauseRequest, ...grpc.CallOption) (*orchestratorgrpc.SandboxPauseResponse, error) {
	n.refusing()

	return nil, diskWritesLostPauseErr()
}

// failedRelease fails the first release of a lock once it is armed. The lock stays.
type failedRelease struct {
	restoreScriptHook

	armed atomic.Bool
}

func (h *failedRelease) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !isLockRelease(cmd) || !h.armed.CompareAndSwap(true, false) {
			return next(ctx, cmd)
		}
		err := errors.New("store unavailable")
		cmd.SetErr(err)

		return err
	}
}

// refusedPause is what a pause that its node refused came to. The times count from the
// node's answer.
type refusedPause struct {
	err, joinedErr error
	joined         time.Duration
	ranUntil       time.Duration
	record         sandbox.Sandbox
}

// refusePause runs pause, with another one that joins it, on a disk whose size is in
// doubt. With learns the node tells the size before it refuses. arm is called when it
// refuses.
func (f diskRunFixture) refusePause(t *testing.T, learns bool, arm func(), pause func() error) refusedPause {
	t.Helper()

	f.loseAnswer(t)
	f.client.set(func(n *growingNode) { n.silent = !learns })
	type answer struct {
		err error
		at  time.Time
	}
	joined := make(chan answer, 1)
	var refused time.Time
	f.node.SetSandboxClient(refusingNode{growingNode: f.client, refusing: func() {
		go func() {
			err := f.removePause(t)
			joined <- answer{err, time.Now()}
		}()
		time.Sleep(200 * time.Millisecond)
		arm()
		refused = time.Now()
	}})

	err := pause()
	got := <-joined
	record := f.record(t)

	return refusedPause{err: err, joinedErr: got.err, joined: got.at.Sub(refused), ranUntil: record.RanUntil.Sub(refused), record: record}
}

// storeFault is a store that begins to fail once it is armed.
type storeFault func() (hook redis.Hook, armed *atomic.Bool)

func storeFaults() map[string]storeFault {
	return map[string]storeFault{
		"the store works": func() (redis.Hook, *atomic.Bool) {
			h := &hungSocket{hangs: func(redis.Cmder) bool { return false }}

			return h, &h.armed
		},
		"writes of the record and lock releases hang": func() (redis.Hook, *atomic.Bool) {
			h := &hungSocket{late: 1500 * time.Millisecond, hangs: func(cmd redis.Cmder) bool {
				return storesRecord(cmd) || isLockRelease(cmd)
			}}

			return h, &h.armed
		},
		"a lock release fails": func() (redis.Hook, *atomic.Bool) {
			h := &failedRelease{}

			return h, &h.armed
		},
	}
}

// requireLearnedSizeChangesNothing runs a refused pause with and without a learned size
// while the store fails in several ways: both have to come to the same.
func requireLearnedSizeChangesNothing(t *testing.T, pause func(*testing.T, diskRunFixture) error) {
	t.Helper()

	for name, fault := range storeFaults() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var with, without refusedPause
			run := func(learns bool) refusedPause {
				f := newDiskRunFixture(t)
				hook, armed := fault()
				f.refusalFixture.client.AddHook(hook)

				return f.refusePause(t, learns, func() { armed.Store(true) }, func() error { return pause(t, f) })
			}
			var wg sync.WaitGroup
			wg.Go(func() { without = run(false) })
			wg.Go(func() { with = run(true) })
			wg.Wait()
			t.Logf("joined pause answered after %s without a learned size and %s with one, run until %s and %s", without.joined, with.joined, without.ranUntil, with.ranUntil)

			for _, got := range []refusedPause{without, with} {
				require.ErrorIs(t, got.err, PauseRefusedDiskWritesLostError{})
				require.ErrorIs(t, got.joinedErr, PauseRefusedDiskWritesLostError{})
				assert.Equal(t, sandbox.StateRunning, got.record.State)
				assert.True(t, got.record.DiskSizeInDoubt())
				assert.InDelta(t, 0, got.ranUntil.Seconds(), 1)
			}
			assert.InDelta(t, without.joined.Seconds(), with.joined.Seconds(), 1)
		})
	}
}

func TestRefusedPause_LearnedSizeChangesNothing(t *testing.T) {
	t.Parallel()

	requireLearnedSizeChangesNothing(t, func(t *testing.T, f diskRunFixture) error {
		t.Helper()

		return f.removePause(t)
	})
}

// storesRecord reports whether cmd writes a record under its lock.
func storesRecord(cmd redis.Cmder) bool {
	args := cmd.Args()

	return (cmd.Name() == "eval" || cmd.Name() == "evalsha") && len(args) > 4 && args[2] == 2 && isRecordKey(fmt.Sprint(args[4]))
}

// A size no disk of the sandbox can have changes nothing and leaves the resize
// open, whichever answer carries it.
func TestDiskSizeReports_ImpossibleOnesAreRefused(t *testing.T) {
	t.Parallel()

	for name, claimMB := range map[string]int64{
		"negative":                -1,
		"zero":                    0,
		"above the largest":       math.MaxInt32 + 1,
		"below the one on record": resizeOldMB - 1,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			claiming := func(t *testing.T) diskRunFixture {
				t.Helper()

				f := newDiskRunFixture(t)
				f.client.claimMB = &claimMB

				return f
			}

			t.Run("resize reply, then the size asked for at the kill", func(t *testing.T) {
				t.Parallel()

				f := claiming(t)
				apiErr := f.resize(t.Context(), resizeNewMB)
				require.NotNil(t, apiErr)
				assert.Equal(t, http.StatusInternalServerError, apiErr.Code)
				record := f.record(t)
				assert.Equal(t, resizeOldMB, record.TotalDiskSizeMB)
				assert.Equal(t, []sandbox.DiskResize{{SizeMB: resizeNewMB}}, record.DiskResizes)

				require.NoError(t, f.node.Sync(t.Context(), f.o.sandboxStore))
				assert.Equal(t, record.DiskResizes, f.record(t).DiskResizes, "the list is no better")

				require.NoError(t, f.kill(t))
				f.requireStopped(t, resizeOldMB, false)
			})

			t.Run("list", func(t *testing.T) {
				t.Parallel()

				f := claiming(t)
				require.NoError(t, f.node.Sync(t.Context(), f.o.sandboxStore))
				assert.Equal(t, resizeOldMB, f.record(t).TotalDiskSizeMB)
			})

			t.Run("pause reply", func(t *testing.T) {
				t.Parallel()

				f := claiming(t)
				require.NoError(t, f.removePause(t))
				assert.Equal(t, resizeOldMB, *f.lastBuild(t).TotalDiskSizeMb)
				f.requireStopped(t, resizeOldMB, true)
			})

			t.Run("checkpoint reply", func(t *testing.T) {
				t.Parallel()

				f := claiming(t)
				_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
				require.NoError(t, err)
				assert.Equal(t, resizeOldMB, f.record(t).TotalDiskSizeMB)
			})
		})
	}

	t.Run("resize reply below the size asked for", func(t *testing.T) {
		t.Parallel()

		f := newResizeDiskFixture(&resizingClient{grownMB: new(resizeNewMB - 1)})
		require.NotNil(t, f.resize(t.Context(), resizeNewMB))
		assert.Equal(t, resizeOldMB, f.storage.sbx.TotalDiskSizeMB)
		assert.Len(t, f.storage.sbx.DiskResizes, 1)
	})
}

// The API died between putting the resize on record and asking the node, so the
// node reports the size the record has.
func TestNodeSync_SettlesAResizeThatNeverReachedTheNode(t *testing.T) {
	t.Parallel()

	f := newDiskRunFixture(t)
	r := &diskResize{o: f.o, id: "dead-api", limits: f.limits, sizeMB: resizeNewMB}
	_, err := f.o.sandboxStore.Update(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, r.record)
	require.NoError(t, err)

	require.NoError(t, f.node.Sync(t.Context(), f.restartedAPI(t).sandboxStore))
	record := f.record(t)
	assert.Empty(t, record.DiskResizes)
	assert.Equal(t, resizeOldMB, record.TotalDiskSizeMB)
}

func TestStoppedEvent_SaysWhetherTheDiskSizeIsConfirmed(t *testing.T) {
	t.Parallel()

	t.Run("the node is gone after a lost answer", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.loseAnswer(t)
		f.o.nodeDiscovery = &fixedDiscovery{}
		f.change(t, func(sbx *sandbox.Sandbox) { sbx.NodeID = "gone" })
		require.Error(t, f.kill(t))
		f.requireStopped(t, resizeOldMB, false)
	})

	t.Run("the node cannot say", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.loseAnswer(t)
		require.NoError(t, f.kill(t))
		f.requireStopped(t, resizeOldMB, false)
	})

	t.Run("a failed checkpoint ended the sandbox", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.loseAnswer(t)
		f.client.set(func(n *growingNode) { n.refusal = status.Error(codes.Internal, "the VM is gone") })
		_, err := f.o.CreateSnapshotTemplate(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
		require.Error(t, err)
		f.requireStopped(t, resizeOldMB, false)
	})

	t.Run("the sandbox ended by itself and its node kept the size", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.loseAnswer(t)
		f.client.set(func(n *growingNode) { n.silent = false })
		f.o.endEndedSandbox(t.Context(), f.sbx.ToNodeSandbox())
		f.requireStopped(t, resizeNewMB, true)
	})

	t.Run("nothing was ever in doubt", func(t *testing.T) {
		t.Parallel()

		f := newDiskRunFixture(t)
		f.client.silent = true
		require.NoError(t, f.kill(t))
		f.requireStopped(t, resizeOldMB, true)
		assert.Equal(t, []string{"delete"}, f.client.callsMade(), "the node is not asked for nothing")
	})
}

func unreachableDB(t *testing.T) *sqlcdb.Client {
	t.Helper()

	db, err := sqlcdb.NewClient(t.Context(), "postgres://postgres@127.0.0.1:1/postgres?sslmode=disable&connect_timeout=1")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, db.Close()) })

	return db
}
