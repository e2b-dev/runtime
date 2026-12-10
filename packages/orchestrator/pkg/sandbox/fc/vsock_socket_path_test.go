//go:build linux

package fc

import (
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Between the reap and Exit the metrics drain may run for seconds, while the
// PID can already belong to another process: the path is refused from the reap.
func TestVsockSocketPathRefusedOnceReaped(t *testing.T) {
	t.Parallel()

	p := &Process{cmd: &exec.Cmd{Process: &os.Process{Pid: os.Getpid()}}, Exit: utils.NewErrorOnce(), reaped: make(chan struct{})}
	_, err := p.VsockSocketPath()
	require.NoError(t, err)

	close(p.reaped)
	_, err = p.VsockSocketPath()
	require.Error(t, err)
}
