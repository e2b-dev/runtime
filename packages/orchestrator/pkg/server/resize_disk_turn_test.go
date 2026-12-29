//go:build linux

package server

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
)

// overtakenGrower calls overtake once, after the first grow gave the update lock
// back and before it returns.
type overtakenGrower struct {
	fakeDiskGrower

	overtake func()
}

func (g *overtakenGrower) GrowLive(_ context.Context, sbx *sandbox.Sandbox, sizeBytes int64) error {
	var overtake func()
	err := sbx.RunUpdate(func() error {
		g.sizeMB = sizeBytes >> 20
		overtake, g.overtake = g.overtake, nil

		return nil
	})
	if overtake != nil {
		overtake()
	}

	return err
}

// The answer and the event of a resize have the size it left, and not that of
// the one after it.
func TestResizeDisk_AnswersBeforeTheNextOneStarts(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		grower := &overtakenGrower{}
		f := newResizeFixture(t, grower)
		next := make(chan *orchestrator.SandboxResizeDiskResponse, 1)
		grower.overtake = func() {
			go func() {
				resp, err := f.resize(t, 8192)
				assert.NoError(t, err)
				next <- resp
			}()
			synctest.Wait()

			ctx, cancel := context.WithCancel(t.Context())
			gaveUp := make(chan error, 1)
			go func() {
				_, err := f.s.ResizeDisk(ctx, &orchestrator.SandboxResizeDiskRequest{SandboxId: f.sbx.Runtime.SandboxID, ExecutionId: f.sbx.Runtime.ExecutionID, DiskSizeMb: 16384})
				gaveUp <- err
			}()
			synctest.Wait()
			cancel()
			assert.Equal(t, codes.Canceled, status.Code(<-gaveUp), "a caller waits no longer than it wants to")
		}

		resp, err := f.resize(t, 4096)
		require.NoError(t, err)
		assert.Equal(t, int64(4096), resp.GetDiskSizeMb())
		assert.Equal(t, int64(8192), (<-next).GetDiskSizeMb())
		recorded := []any{(<-f.events).EventData["disk_resize"], (<-f.events).EventData["disk_resize"]}
		assert.ElementsMatch(t, []any{
			map[string]any{"old_size_mb": int64(1024), "new_size_mb": int64(4096)},
			map[string]any{"old_size_mb": int64(1024), "new_size_mb": int64(8192)},
		}, recorded)
		synctest.Wait()
		assert.Empty(t, f.s.diskResizes.running)
	})
}
