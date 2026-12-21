//go:build linux

package nbd

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

type heldBackingCall struct {
	nopProv

	entered  chan struct{}
	release  chan struct{}
	returned chan struct{}
}

func (p *heldBackingCall) wait() {
	close(p.entered)
	<-p.release
}

func (p *heldBackingCall) ReadAt(_ context.Context, b []byte, _ int64) (int, error) {
	defer close(p.returned)
	p.wait()
	clear(b)

	return len(b), nil
}

func (p *heldBackingCall) WriteAt(b []byte, _ int64) (int, error) {
	defer close(p.returned)
	p.wait()

	return len(b), nil
}

func (p *heldBackingCall) WriteZeroesAt(_, length int64) (int, error) {
	defer close(p.returned)
	p.wait()

	return int(length), nil
}

func TestDispatch_DrainJoinsCancelledBackingCalls(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		op    string
		async bool
	}{
		{name: "read", op: opRead},
		{name: "write", op: opWrite},
		{name: "zero_inline", op: opWriteZeroes},
		{name: "zero_async", op: opWriteZeroes, async: true},
		{name: "trim_inline", op: opTrim},
		{name: "trim_async", op: opTrim, async: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				p := &heldBackingCall{
					entered: make(chan struct{}), release: make(chan struct{}), returned: make(chan struct{}),
				}
				release := sync.OnceFunc(func() { close(p.release) })
				defer release()
				conn := &countingConn{}
				d := NewDispatch(conn, p, tc.async, logger.L())
				submitted := make(chan error, 1)
				go func() {
					cmd := command{op: tc.op, handle: 1, length: 4096}
					switch tc.op {
					case opRead:
						submitted <- d.cmdRead(ctx, cmd)
					case opWrite:
						submitted <- d.cmdWrite(ctx, cmd, make([]byte, cmd.length))
					default:
						submitted <- d.cmdWriteZeroes(ctx, cmd)
					}
				}()
				<-p.entered
				cancel()
				synctest.Wait()
				require.NoError(t, <-submitted)
				require.Equal(t, int64(1), conn.writes.Load(), "cancellation must answer while the backing call is still held")

				drained := make(chan struct{})
				go func() {
					d.Drain()
					close(drained)
				}()
				synctest.Wait()
				select {
				case <-drained:
					assert.Fail(t, "retirement returned while the backing call could still use its device")
				default:
				}

				release()
				synctest.Wait()
				<-drained
				<-p.returned
			})
		})
	}
}
