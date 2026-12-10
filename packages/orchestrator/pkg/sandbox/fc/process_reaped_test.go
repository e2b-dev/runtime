//go:build linux

package fc

import (
	"os/exec"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

// The kernel reaps inside cmd.Wait, before handleExit closes reaped, while
// cmd.Wait still drains the leader's output. Reaped must see the reap then.
func TestReapedSeesTheKernelReapBeforeReapedCloses(t *testing.T) {
	t.Parallel()

	pidfd := -1
	p := &Process{reaped: make(chan struct{}), pidfd: &pidfd}
	cmd := exec.CommandContext(t.Context(), "sleep", "30")
	cmd.SysProcAttr = &syscall.SysProcAttr{PidFD: p.pidfd}
	require.NoError(t, cmd.Start())
	if pidfd < 0 {
		t.Skip("no pidfd on this kernel")
	}
	t.Cleanup(func() { unix.Close(pidfd) })

	assert.False(t, p.Reaped(), "a running leader")

	require.NoError(t, cmd.Process.Kill())
	_, err := cmd.Process.Wait()
	require.NoError(t, err)
	assert.True(t, p.Reaped(), "the kernel reaped it; reaped is still open")
}

func TestReapedWithoutAPidfdFollowsReaped(t *testing.T) {
	t.Parallel()

	p := &Process{reaped: make(chan struct{})}
	assert.False(t, p.Reaped())
	close(p.reaped)
	assert.True(t, p.Reaped())
}
