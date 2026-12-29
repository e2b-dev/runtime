//go:build linux

package server

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	templatemocks "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/mocks"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Every call that takes a snapshot counts the snapshot's write window from
// its receipt, also when a pause or a checkpoint first waits for a reboot.
// The deadline is read where the call folds a node-local parent, the first
// step of each that a test can watch. From its receipt the snapshot is also
// listed as one the process may still write, and its sandbox counted, until
// the refused call returns.
func TestSnapshotCallsCountTheWriteWindowFromTheirReceipt(t *testing.T) {
	t.Parallel()

	const (
		id      = "sbx-write-window"
		buildID = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	)
	pause := func(ctx context.Context, s *Server, _ *sandbox.Sandbox) error {
		_, err := s.Pause(ctx, &orchestrator.SandboxPauseRequest{SandboxId: id, BuildId: buildID})

		return err
	}
	checkpoint := func(ctx context.Context, s *Server, _ *sandbox.Sandbox) error {
		_, err := s.Checkpoint(ctx, &orchestrator.SandboxCheckpointRequest{SandboxId: id, BuildId: buildID})

		return err
	}
	for name, tc := range map[string]struct {
		slot int
		// reboot is how long the call waits for a reboot in place first; the
		// sandbox that reboots takes the slot after slot.
		reboot  time.Duration
		migrate bool
		call    func(context.Context, *Server, *sandbox.Sandbox) error
	}{
		"pause":                     {slot: 74, call: pause},
		"pause after a reboot":      {slot: 77, reboot: time.Minute, call: pause},
		"checkpoint":                {slot: 75, call: checkpoint},
		"checkpoint after a reboot": {slot: 79, reboot: time.Minute, call: checkpoint},
		"retained capture": {slot: 76, migrate: true, call: func(ctx context.Context, s *Server, sbx *sandbox.Sandbox) error {
			_, err := s.CaptureRetained(ctx, sbx, buildID)

			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				s := admissionTestServer(t, new(-1))
				sbx := admissionTestSandbox(t, id, tc.slot, utils.NewSetOnce[*header.Header]())
				// The fold reads the parent's template and fails there, so the
				// call is refused before it takes anything.
				var deadline time.Time
				var listedAtFold, listedWhileWaiting []string
				var countedAtFold, countedWhileWaiting bool
				parent := templatemocks.NewMockTemplate(t)
				parent.EXPECT().Rootfs(mock.Anything).
					Run(func(ctx context.Context) {
						deadline, _ = ctx.Value(snapshotDeadlineKey{}).(time.Time)
						listedAtFold = s.snapshotWrites.list()
						countedAtFold = s.snapshotWrites.countsSandbox(id)
					}).
					Return(nil, errors.New("read chunk: service unavailable"))
				sbx.Template = parent
				sbx.SetNodeLocalParent(uuid.New())()
				if tc.reboot > 0 {
					rebooting := admissionTestSandbox(t, id, tc.slot+1, utils.NewSetOnce[*header.Header]())
					require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), rebooting))
					sbx.LifecycleID = "lifecycle-2"
					end, err := s.sandboxFactory.Sandboxes.BeginBootForTest(t.Context(), rebooting)
					require.NoError(t, err)
					go func() {
						time.Sleep(tc.reboot)
						listedWhileWaiting = s.snapshotWrites.list()
						countedWhileWaiting = s.snapshotWrites.countsSandbox(id)
						_, _ = end(sbx)
					}()
				} else {
					require.NoError(t, s.sandboxFactory.Sandboxes.MarkRunning(t.Context(), sbx))
				}
				if tc.migrate {
					_, err := s.sandboxFactory.Sandboxes.BeginMigration(id, sbx.LifecycleID)
					require.NoError(t, err)
				}

				received := time.Now()
				require.Error(t, tc.call(t.Context(), s, sbx))
				require.Equal(t, snapshotWriteWindow, deadline.Sub(received), "the window is counted from the receipt of the call")
				if tc.reboot > 0 {
					require.Equal(t, []string{buildID}, listedWhileWaiting, "the snapshot is listed while its call waits for a reboot")
					assert.True(t, countedWhileWaiting, "its sandbox is counted while its call waits for a reboot")
				}
				require.Equal(t, []string{buildID}, listedAtFold, "the snapshot is listed before the call takes anything")
				assert.True(t, countedAtFold, "its sandbox is counted before the call takes anything")
				require.Empty(t, s.snapshotWrites.list(), "a call refused before any write leaves the list when it returns")
				assert.False(t, s.snapshotWrites.countsSandbox(id), "and its sandbox is counted no longer")
			})
		})
	}
}

// The harvest runs after its call returned, under a context that still
// carries the deadline its call set: the rewrite it ends with is bounded by it.
func TestHarvestKeepsTheSnapshotDeadline(t *testing.T) {
	t.Parallel()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.PauseResumePrefetchHarvestFlag.Key()).VariationForAll(true))
	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ff.Close(context.WithoutCancel(t.Context())) })

	synctest.Test(t, func(t *testing.T) {
		s := &Server{info: &service.ServiceInfo{}, featureFlags: ff}
		ctx := withSnapshotDeadline(t.Context())
		// A deadline set anew when the harvest begins would be this much later
		// than the call's.
		time.Sleep(time.Minute)

		var kept any
		// The seal wait is the harvest's first step, and it ends the harvest here.
		res := &snapshotResult{
			memoryExportDeferred: true,
			waitMemorySealed: func(ctx context.Context) error {
				kept = ctx.Value(snapshotDeadlineKey{})

				return errors.New("the seal failed")
			},
		}

		s.harvestResumePrefetchAsync(ctx, testHarvestSandbox(), res, "build-1", nil, harvestSourcePause)
		synctest.Wait()

		require.Equal(t, ctx.Value(snapshotDeadlineKey{}), kept, "the harvest keeps the deadline its call set, and sets none of its own")
	})
}

// A retry that wakes at the deadline can run before the context's timer has
// marked the context done, as after a stall. The attempt is refused all the
// same, by the deadline itself.
func TestRunUploadRefusesAnAttemptAtTheDeadlineBeforeItsContextEnds(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		var puts atomic.Int32
		res, f := checkpointUploadPut(t, func(context.Context) error {
			puts.Add(1)

			return nil
		})
		// The deadline is on this context as a value only, so nothing ends
		// the context when the deadline passes.
		ctx := withSnapshotDeadline(t.Context())
		time.Sleep(snapshotWriteWindow)
		require.NoError(t, ctx.Err())

		err := res.runUpload(ctx)
		require.ErrorIs(t, err, errSnapshotDeadline)
		require.Zero(t, puts.Load(), "no write is made at or after the deadline")
		res.abandonUpload(t.Context(), err)
		f.returned(t, template.UploadAbandoned)
	})
}
