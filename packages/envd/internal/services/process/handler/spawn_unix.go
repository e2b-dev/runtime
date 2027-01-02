//go:build unix

package handler

import (
	"context"
	"fmt"
	"os/exec"
	"os/user"
	"strconv"
	"syscall"

	"github.com/rs/zerolog"

	"github.com/e2b-dev/infra/packages/envd/internal/permissions"
	"github.com/e2b-dev/infra/packages/envd/internal/services/cgroups"
	rpc "github.com/e2b-dev/infra/packages/envd/internal/services/spec/process"
)

// newCommand builds the child for a start request: the user's command wrapped
// in a shell that resets oom_score_adj, ioprio (ionice best-effort/4) and
// nice, running with the user's credentials inside the request's cgroup. The
// oom_score_adj write is pure /proc and always applied; the priority helpers
// are used only where the image provides them.
func newCommand(ctx context.Context, user *user.User, req *rpc.StartRequest, logger *zerolog.Logger, cgroupManager cgroups.Manager) (*exec.Cmd, *sysState, error) {
	niceDelta := defaultNice - currentNice()
	oomWrapperScript := fmt.Sprintf(`echo %d > /proc/$$/oom_score_adj && exec %s"${@}"`, defaultOomScore, ioniceNicePrefix(defaultIoClass, defaultIoPrio, niceDelta, exec.LookPath))
	wrapperArgs := append([]string{"-c", oomWrapperScript, "--", req.GetProcess().GetCmd()}, req.GetProcess().GetArgs()...)
	cmd := exec.CommandContext(ctx, "/bin/sh", wrapperArgs...)

	uid, gid, err := permissions.GetUserIdUints(user)
	if err != nil {
		return nil, nil, err
	}

	groups := []uint32{gid}
	if gids, err := user.GroupIds(); err != nil {
		logger.Warn().Err(err).Str("user", user.Username).Msg("failed to get supplementary groups")
	} else {
		for _, g := range gids {
			if parsed, err := strconv.ParseUint(g, 10, 32); err == nil {
				groups = append(groups, uint32(parsed))
			}
		}
	}

	cgroupFD, ok := cgroupManager.GetFileDescriptor(getProcType(req))

	cmd.SysProcAttr = &syscall.SysProcAttr{
		Credential: &syscall.Credential{
			Uid:    uid,
			Gid:    gid,
			Groups: groups,
		},
	}
	configureProcessGroup(cmd.SysProcAttr, req.GetPty() != nil)
	applyCgroupFD(cmd.SysProcAttr, cgroupFD, ok)

	return cmd, &sysState{}, nil
}

// currentNice returns the nice value of the current process.
func currentNice() int {
	prio, err := syscall.Getpriority(syscall.PRIO_PROCESS, 0)
	if err != nil {
		return 0
	}

	// Getpriority returns 20 - nice on Linux.
	return 20 - prio
}

func configureProcessGroup(attr *syscall.SysProcAttr, hasPTY bool) {
	// PTY startup creates a new session (and therefore a new process group).
	// Non-PTY commands need an explicit process group so callers can opt into
	// signalling the command and its descendants without affecting envd.
	if !hasPTY {
		attr.Setpgid = true
	}
}

// signalPid delivers a signal to a process that is not this envd's child (a
// re-adopted one after a live upgrade).
func signalPid(pid int, signal syscall.Signal) error {
	return syscall.Kill(pid, signal)
}

// signalProcessGroup delivers a signal to the process group owned by pid.
func signalProcessGroup(pid int, signal syscall.Signal) error {
	pgid, err := syscall.Getpgid(pid)
	if err != nil {
		return fmt.Errorf("get process group for pid %d: %w", pid, err)
	}
	if pgid != pid {
		return fmt.Errorf("process %d does not own a process group", pid)
	}

	return syscall.Kill(-pgid, signal)
}
