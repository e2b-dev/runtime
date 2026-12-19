package sandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/fcversion"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// The orchestrator reaches envd over the VM's vsock device when the sandbox
// has one and envd-vsock-transport is on, so its calls do not depend on the
// sandbox network. Every call keeps its http://<slot ip>:49983 URL; only the
// dial changes, and a failed vsock dial falls back to that TCP address.

// envdVsockDialMax bounds a vsock dial: a local Unix connect plus one line from
// Firecracker, normally well under a millisecond.
const envdVsockDialMax = time.Second

// envdVsockReplyMax bounds Firecracker's "OK <host port>\n" reply to CONNECT.
const envdVsockReplyMax = 32

// errVsockRefused is a CONNECT that Firecracker closed or did not answer with
// OK: nothing in the guest listens on the port (an envd without vsock, or
// not started yet).
var errVsockRefused = errors.New("vsock connect refused")

var envdVsockFallbackCounter = utils.Must(telemetry.GetCounter(meter, telemetry.OrchestratorEnvdVsockFallbackCounterName))

// envdVsockDeviceFor is whether a cold boot of a template whose metadata
// templateMeta returns attaches the vsock device. A template still on the v1
// layout gets none: its snapshots resume with a start script that leaves
// SandboxDir on the host, where every such sandbox would share the socket. A
// build has no metadata yet and writes the current layout.
func envdVsockDeviceFor(ctx context.Context, ff *featureflags.Client, runtime sandboxtypes.RuntimeMetadata, config *Config, templateMeta func() (metadata.Template, error)) bool {
	if meta, err := templateMeta(); err == nil && meta.Version <= metadata.DeprecatedVersion {
		return false
	}
	info, err := fcversion.New(config.FirecrackerConfig.FirecrackerVersion)

	return err == nil && info.HasVsock() &&
		ff != nil && ff.BoolFlag(ctx, featureflags.EnvdVsockDeviceFlag, sandboxLDContext(runtime, config))
}

// envdVsockTxRateLimit is the limit on what the guest sends over the vsock
// device (EnvdVsockTxThrottleConfig), or nil for none.
func envdVsockTxRateLimit(ctx context.Context, ff *featureflags.Client, runtime sandboxtypes.RuntimeMetadata, config *Config) *fc.RateLimiterConfig {
	if ff == nil {
		return nil
	}
	v := featureflags.GetEnvdVsockTxThrottleConfig(ctx, ff, sandboxLDContext(runtime, config))
	if v.Ops.BucketSize < 0 && v.Bandwidth.BucketSize < 0 {
		return nil
	}

	return &fc.RateLimiterConfig{Ops: fc.TokenBucketConfig(v.Ops), Bandwidth: fc.TokenBucketConfig(v.Bandwidth)}
}

// envdDialKey holds the func(ctx) vsockTarget that names a request's vsock socket.
type envdDialKey struct{}

// vsockTarget is a vsock socket path and a check that its Firecracker was not
// reaped: the path goes through /proc/<pid>, and a reaped PID may be reused.
type vsockTarget struct {
	path       string
	reaped     func() bool
	onFallback func(ctx context.Context, reason string, err error)
}

// errVsockReaped: Firecracker was reaped by the end of the dial, so the
// connection may have reached whatever reused its PID.
var errVsockReaped = errors.New("firecracker reaped during the vsock dial")

// EnvdContext returns ctx for an envd request of s: named for logs
// (WithEnvdSandbox), and dialed by dialEnvd over s's vsock when it can. A
// request tagged with it may use any URL: over vsock it reaches s's envd
// directly, and a failed vsock dial goes to the URL over TCP as before.
func (s *Sandbox) EnvdContext(ctx context.Context) context.Context {
	return context.WithValue(WithEnvdSandbox(ctx, s), envdDialKey{}, s.envdVsockTarget)
}

type envdDeadlineKey struct{}

// envdDeadlineTransport hands each request's deadline to dialEnvd: net/http
// dials with the request's context values but not its deadline, and the vsock
// attempt must leave the TCP fallback time within it.
type envdDeadlineTransport struct{ next http.RoundTripper }

func (t envdDeadlineTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if deadline, ok := req.Context().Deadline(); ok {
		req = req.WithContext(context.WithValue(req.Context(), envdDeadlineKey{}, deadline))
	}

	return t.next.RoundTrip(req)
}

// envdVsockPath is the vsock socket the orchestrator dials envd through, or ""
// when envd-vsock-transport is off, the VM has no vsock device, or its envd has
// a version without vsock. The device can outlive the listener: a build boots a
// cached layer with the envd it was made with before replacing it, and a
// template may keep its own older envd.
func (s *Sandbox) envdVsockPath(ctx context.Context) string {
	if s.process == nil || s.featureFlags == nil ||
		!s.featureFlags.BoolFlag(ctx, featureflags.EnvdVsockTransportFlag, sandboxLDContext(s.Runtime, s.Config)) {
		return ""
	}
	if !s.envdMayServeVsock() {
		return ""
	}
	path, err := s.process.VsockSocketPath()
	if err != nil {
		return ""
	}
	if _, err := os.Stat(path); err != nil {
		return ""
	}

	return path
}

// envdMayServeVsock judges this life's envd by RunningEnvdVersion (its report, else the
// binary this orchestrator staged for the boot), else by the template's version.
func (s *Sandbox) envdMayServeVsock() bool {
	return envdServesVsock(s.RunningEnvdVersion(), s.Config.Envd.Version)
}

// envdServesVsock is false only for an envd version below both MinEnvdVersionForVsock
// and MinEnvdBuildForVsock: running, else the template's expected one. An envd that
// never reports, as some older ones do not, and that no upgrade replaced, is judged by
// the template. With neither version known, vsock is tried.
func envdServesVsock(running, expected string) bool {
	v, ok := admissibleEnvdVersion(running)
	if !ok {
		v, ok = admissibleEnvdVersion(expected)
	}
	if !ok {
		return true
	}
	for _, floor := range []string{utils.MinEnvdVersionForVsock, utils.MinEnvdBuildForVsock} {
		if hasVsock, err := utils.IsGTEVersionWithTimestamp(v, floor); err != nil || hasVsock {
			return true
		}
	}

	return false
}

func (s *Sandbox) envdVsockTarget(ctx context.Context) vsockTarget {
	path := s.envdVsockPath(ctx)
	if path == "" {
		return vsockTarget{}
	}

	return vsockTarget{path: path, reaped: s.process.Reaped, onFallback: s.logVsockFallback}
}

// logVsockFallback logs the first vsock dial of s that fell back to TCP, so a
// fallback count can be traced to its sandboxes without a line per call.
func (s *Sandbox) logVsockFallback(ctx context.Context, reason string, err error) {
	if !s.vsockFallbackLogged.CompareAndSwap(false, true) {
		return
	}
	reported, ok := admissibleEnvdVersion(s.LiveEnvdVersion())
	if !ok {
		reported = envdRunningVersionUnknown
	}
	s.log().Warn(ctx, "envd vsock dial failed, using TCP",
		zap.String("reason", reason),
		logger.WithEnvdVersion(s.Config.Envd.Version),
		zap.String("envd_running_version", reported),
		zap.Error(err),
	)
}

// envdTransport labels envd metrics with the transport s's calls try first.
func (s *Sandbox) envdTransport(ctx context.Context) string {
	if s.envdVsockPath(ctx) != "" {
		return "vsock"
	}

	return "tcp"
}

// EnvdTimeout is the timeout for an envd request that gives each transport it
// may dial perTransport. A vsock dial takes half the time left (vsockDialBudget),
// so a request that tries vsock first gets twice perTransport: a guest that is
// slow to answer vsock right after a restore keeps the whole perTransport for
// TCP, instead of both sharing it.
func (s *Sandbox) EnvdTimeout(ctx context.Context, perTransport time.Duration) time.Duration {
	return envdTimeout(s.envdVsockPath(ctx) != "", perTransport)
}

func envdTimeout(vsockFirst bool, perTransport time.Duration) time.Duration {
	if vsockFirst {
		return 2 * perTransport
	}

	return perTransport
}

var envdTCPDialer net.Dialer

// dialEnvd dials envd for one request. A request made with EnvdContext tries
// its sandbox's vsock first; any vsock error is counted and the dial goes on
// over TCP to addr. Every other request dials TCP, as before.
func dialEnvd(ctx context.Context, network, addr string) (net.Conn, error) {
	var target vsockTarget
	if targetOf, ok := ctx.Value(envdDialKey{}).(func(context.Context) vsockTarget); ok {
		target = targetOf(ctx)
	}

	return dialEnvdVia(ctx, target, network, addr)
}

// dialEnvdVia dials target's vsock path when it is set, and addr over TCP when
// it is not or the vsock dial fails.
func dialEnvdVia(ctx context.Context, target vsockTarget, network, addr string) (net.Conn, error) {
	return dialEnvdWith(ctx, target, func(ctx context.Context) (net.Conn, error) {
		return envdTCPDialer.DialContext(ctx, network, addr)
	})
}

// envdVsockRetryEvery is how often a dial whose vsock was refused tries vsock again
// while its TCP dial is still connecting. A refusal means the guest runs but envd does
// not listen on vsock yet, as on a cold boot. envd opens its vsock listener before its
// TCP one, so a later vsock try can connect while TCP still waits, for example for the
// guest to answer ARP. An envd without a vsock listener never answers there, and TCP
// connects as it would have alone.
const envdVsockRetryEvery = 5 * time.Millisecond

// envdVsockRetryMax bounds one vsock try during that wait. dialVsock takes half of it,
// so a held vsock connect delays a TCP connection that is already up by at most 25 ms.
const envdVsockRetryMax = 50 * time.Millisecond

// dialEnvdWith is dialEnvdVia with the TCP dial passed in. A refused vsock dial keeps
// trying vsock while dialTCP runs, and only a connection that ends up on TCP counts as a
// fallback.
func dialEnvdWith(ctx context.Context, target vsockTarget, dialTCP func(context.Context) (net.Conn, error)) (net.Conn, error) {
	if target.path == "" {
		return dialTCP(ctx)
	}

	conn, err := target.dial(ctx)
	if err == nil {
		return conn, nil
	}
	if !errors.Is(err, errVsockRefused) {
		conn, tcpErr := dialTCP(ctx)
		if tcpErr == nil {
			target.fellBack(ctx, err)
		}

		return conn, tcpErr
	}

	conn, vsockErr, tcpErr := dialTCPRetryingVsock(ctx, target, err, dialTCP)
	if vsockErr != nil && tcpErr == nil {
		target.fellBack(ctx, vsockErr)
	}

	return conn, tcpErr
}

// dialTCPRetryingVsock runs dialTCP and, while it connects, tries target's vsock every
// envdVsockRetryEvery, preferring vsock: a vsock connection made by the time TCP's result
// is read wins, and a TCP connection that loses is closed. It stops trying vsock at the
// request's deadline, since net/http does not cancel a dial when its request ends, and
// on a vsock error other than a refusal. vsockErr is the last vsock error when the
// connection, or the error, comes from TCP; it is nil when vsock won.
func dialTCPRetryingVsock(ctx context.Context, target vsockTarget, refused error, dialTCP func(context.Context) (net.Conn, error)) (conn net.Conn, vsockErr, err error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	type dialed struct {
		conn net.Conn
		err  error
	}
	tcp := make(chan dialed, 1)
	go func() {
		conn, err := dialTCP(ctx)
		tcp <- dialed{conn, err}
	}()

	retryUntil, bounded := ctx.Deadline()
	if !bounded {
		retryUntil, bounded = ctx.Value(envdDeadlineKey{}).(time.Time)
	}
	ticker := time.NewTicker(envdVsockRetryEvery)
	defer ticker.Stop()
	retry := ticker.C
	vsockErr = refused
	for {
		select {
		case r := <-tcp:
			return r.conn, vsockErr, r.err
		case <-retry:
			if bounded && !time.Now().Before(retryUntil) {
				retry = nil

				continue
			}
			tryCtx, tryCancel := context.WithDeadline(ctx, vsockRetryDeadline(time.Now(), retryUntil, bounded))
			conn, err := target.dial(tryCtx)
			tryCancel()
			if err != nil {
				vsockErr = err
				if !errors.Is(err, errVsockRefused) {
					retry = nil
				}

				continue
			}
			cancel()
			if r := <-tcp; r.conn != nil {
				r.conn.Close()
			}

			return conn, nil, nil
		}
	}
}

// vsockRetryDeadline ends one vsock retry by the request's deadline, if it has one.
// The retry's own deadline replaces the request's in vsockDialBudget, so a later one
// would let the retry run past the request while a connected TCP dial waits.
func vsockRetryDeadline(now, requestDeadline time.Time, bounded bool) time.Time {
	deadline := now.Add(envdVsockRetryMax)
	if bounded && requestDeadline.Before(deadline) {
		return requestDeadline
	}

	return deadline
}

// dial connects to the target's vsock path.
func (t vsockTarget) dial(ctx context.Context) (net.Conn, error) {
	conn, err := dialVsock(ctx, t.path)
	// Checked after the dial: not reaped by now means not reaped while
	// the path was resolved, so the PID was still this Firecracker's.
	if err == nil && t.reaped != nil && t.reaped() {
		conn.Close()

		return nil, errVsockReaped
	}

	return conn, err
}

// fellBack counts and reports a request that connected over TCP after its vsock dial
// failed with err. A dial that fails on both, as while a guest boots, is not a fallback.
func (t vsockTarget) fellBack(ctx context.Context, err error) {
	reason := vsockFallbackReason(err)
	envdVsockFallbackCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason)))
	if t.onFallback != nil {
		t.onFallback(ctx, reason, err)
	}
}

// dialVsock connects to envd's guest vsock port through Firecracker's Unix
// socket: it sends "CONNECT 49983\n" and reads "OK <host port>\n". It takes at most
// half of the time left to the request's (or ctx's) deadline and at most
// envdVsockDialMax. The reply is read a byte at a time so no byte of envd's
// response is consumed.
func dialVsock(ctx context.Context, path string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, vsockDialBudget(ctx, time.Now()))
	defer cancel()

	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", path)
	if err != nil {
		return nil, err
	}
	if err := handshakeVsock(ctx, conn); err != nil {
		conn.Close()

		return nil, err
	}

	return conn, nil
}

// vsockDialBudget is half the time left at now to the request's (or ctx's)
// deadline, and at most envdVsockDialMax.
func vsockDialBudget(ctx context.Context, now time.Time) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		deadline, ok = ctx.Value(envdDeadlineKey{}).(time.Time)
	}
	if !ok {
		return envdVsockDialMax
	}

	return min(envdVsockDialMax, deadline.Sub(now)/2)
}

func handshakeVsock(ctx context.Context, conn net.Conn) error {
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return err
	}
	if _, err := io.WriteString(conn, "CONNECT "+strconv.FormatInt(consts.DefaultEnvdServerPort, 10)+"\n"); err != nil {
		return err
	}

	reply := make([]byte, 0, envdVsockReplyMax)
	b := make([]byte, 1)
	for {
		if _, err := conn.Read(b); errors.Is(err, io.EOF) {
			return errVsockRefused
		} else if err != nil {
			return err
		}
		if b[0] == '\n' {
			break
		}
		if len(reply) == envdVsockReplyMax {
			return fmt.Errorf("%w: reply longer than %d bytes", errVsockRefused, envdVsockReplyMax)
		}
		reply = append(reply, b[0])
	}
	if !strings.HasPrefix(string(reply), "OK ") {
		return fmt.Errorf("%w: %q", errVsockRefused, reply)
	}

	return conn.SetDeadline(time.Time{})
}

func vsockFallbackReason(err error) string {
	switch {
	case errors.Is(err, errVsockRefused):
		return "refused"
	case errors.Is(err, errVsockReaped):
		return "exited"
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		return "timeout"
	default:
		return "error"
	}
}
