//go:build linux

package sandbox

import (
	"context"
	"strconv"
	"time"

	"connectrpc.com/connect"

	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/envd/process"
)

// envdProcessSlack is how long past its timeout the host keeps a process
// stream open for envd to end the process and report it. After that the host
// cuts the stream itself, so a guest that ignores Connect-Timeout-Ms cannot
// hold it open.
const envdProcessSlack = time.Second

// StartEnvdShell opens a streaming Process.Start call against the sandbox's
// envd. timeout > 0 sets Connect-Timeout-Ms so envd kills the process at
// the deadline, and the host ends the stream envdProcessSlack later. Caller
// owns the returned stream.
func (s *Sandbox) StartEnvdShell(
	ctx context.Context,
	shell string,
	shellArgs []string,
	user string,
	timeout time.Duration,
) (*connect.ServerStreamForClient[process.StartResponse], error) {
	return s.startEnvdProcess(ctx, shell, shellArgs, user, timeout, nil)
}

// StartEnvdSystemShell runs the process in envd's root cgroup via the SystemTag.
func (s *Sandbox) StartEnvdSystemShell(
	ctx context.Context,
	shell string,
	shellArgs []string,
	user string,
	timeout time.Duration,
) (*connect.ServerStreamForClient[process.StartResponse], error) {
	tag := consts.SystemTag

	return s.startEnvdProcess(ctx, shell, shellArgs, user, timeout, &tag)
}

func (s *Sandbox) startEnvdProcess(
	ctx context.Context,
	shell string,
	shellArgs []string,
	user string,
	timeout time.Duration,
	tag *string,
) (*connect.ServerStreamForClient[process.StartResponse], error) {
	var hostTimeout time.Duration
	if timeout > 0 {
		hostTimeout = timeout + envdProcessSlack
	}
	pc := NewEnvdProcessClient(s.envdServerURL(), hostTimeout)

	req := connect.NewRequest(&process.StartRequest{
		Process: &process.ProcessConfig{Cmd: shell, Args: shellArgs},
		Tag:     tag,
	})
	if timeout > 0 {
		req.Header().Set("Connect-Timeout-Ms", strconv.FormatInt(timeout.Milliseconds(), 10))
	}
	if s.Config.Envd.AccessToken != nil {
		req.Header().Set("X-Access-Token", *s.Config.Envd.AccessToken)
	}
	grpc.SetUserHeader(req.Header(), user)

	return pc.Start(s.EnvdContext(ctx), req)
}
