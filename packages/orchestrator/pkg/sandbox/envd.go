//go:build linux

package sandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/envd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	loopDelay = 5 * time.Millisecond

	// maxEnvdResultBodySize caps a JSON result the orchestrator decodes from envd. The
	// guest writes it; /metrics's is a few KB even with its 32 OOM kills.
	maxEnvdResultBodySize = 1 << 20

	// envdErrorBodyRunes is the length, in runes, an error or log line cuts a failed call's body to.
	envdErrorBodyRunes = 100
	// envdErrorBodyLimit is the most of a failed call's body worth reading. Any
	// envdErrorBodyRunes runes fit in that many times utf8.UTFMax bytes, and the
	// extra byte lets Truncate still tell that a longer body was cut.
	envdErrorBodyLimit = envdErrorBodyRunes*utf8.UTFMax + 1
)

// envdErrorBody reads the start of a failed envd response for an error or log
// line. The guest writes the body, so only enough of it to build the message is read.
func envdErrorBody(r io.Reader) string {
	body, _ := io.ReadAll(io.LimitReader(r, envdErrorBodyLimit))

	return utils.Truncate(string(body), envdErrorBodyRunes)
}

// decodeEnvdResult decodes a guest-supplied JSON result, reading at most maxEnvdResultBodySize.
func decodeEnvdResult(r io.Reader, v any) error {
	return json.NewDecoder(io.LimitReader(r, maxEnvdResultBodySize)).Decode(v)
}

// cancelOnClose ends a request's context when its body is closed, so the request's
// deadline stays in force while the caller reads the body.
type cancelOnClose struct {
	io.ReadCloser

	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()

	return err
}

// envdInitExitType classifies the outcome of an envd init call.
type envdInitExitType string

const (
	envdInitExitSuccess  envdInitExitType = "success"
	envdInitExitTimeout  envdInitExitType = "timeout"
	envdInitExitCanceled envdInitExitType = "canceled"
	envdInitExitOther    envdInitExitType = "other"
	// envdInitExitNetworkRefused is an envd that answered /init and that the sandbox's
	// network-assign hook refused (errEnvdRefusedByNetwork).
	envdInitExitNetworkRefused envdInitExitType = "network_refused"
	// envdInitExitTransient marks a retried attempt that failed but was not the
	// terminal outcome of the init episode.
	envdInitExitTransient envdInitExitType = "transient"
)

// classifyEnvdInitExit maps an init error to an exit_type.
func classifyEnvdInitExit(err error) envdInitExitType {
	switch {
	case err == nil:
		return envdInitExitSuccess
	case errors.Is(err, ErrWaitForEnvdTimeout), errors.Is(err, context.DeadlineExceeded):
		return envdInitExitTimeout
	case errors.Is(err, ErrFcProcessExited), errors.Is(err, ErrMemoryBackendExited):
		return envdInitExitOther
	case errors.Is(err, context.Canceled):
		return envdInitExitCanceled
	case errors.Is(err, errEnvdRefusedByNetwork):
		return envdInitExitNetworkRefused
	default:
		return envdInitExitOther
	}
}

// envdInitPhase is where a failed /init attempt died: before its connection was up, while
// its request was being written, or once the request had been written. Only a
// response-phase failure can leave envd serving a request the client has given up on.
type envdInitPhase string

const (
	envdInitPhaseConnect  envdInitPhase = "connect"
	envdInitPhaseWrite    envdInitPhase = "write"
	envdInitPhaseResponse envdInitPhase = "response"
)

// envdInitLoop names the readiness loop that served a start.
type envdInitLoop string

const (
	// envdInitLoopLegacy abandons each attempt at EnvdInitRequestTimeout and sends another.
	envdInitLoopLegacy envdInitLoop = "legacy"
	// envdInitLoopHeld holds one attempt for the whole budget and sends another only after
	// a transport failure.
	envdInitLoopHeld envdInitLoop = "held"
)

const (
	// envdUnobservedHeader carries envd's count of /init handlers that thawed the workload
	// inline and completed after their client had gone, since the last served /init that
	// carried it or the last freeze, whichever came later.
	envdUnobservedHeader = "X-Envd-Init-Unobserved"
	// envdClockCorrectionHeader carries, in whole milliseconds, the time envd added to the
	// /init timestamp before its clock rules: its own time from reading the request body
	// to those rules, sent whether or not they then stepped the clock.
	envdClockCorrectionHeader = "X-Envd-Init-Clock-Correction"

	// envdInitGuestCountMax bounds a guest-reported count of /init handlers. Every handler
	// is one request the orchestrator sent, and the legacy loop sends at most one per
	// loopDelay, about 12,000 in a 60 s budget; a larger value is no count of ours and is
	// not added.
	envdInitGuestCountMax = 1 << 16
)

// envdInitReport is what the served /init of a successful start reports about envd's own
// work, each nil when the response did not carry it or carried a value out of bounds.
type envdInitReport struct {
	unobserved      *int64
	clockCorrection *time.Duration
}

// readEnvdInitReport reads the unobserved-handler count and the clock correction off a
// served /init. Both are guest-supplied. The correction is envd's time from reading the
// body to the clock step, all of it after the timestamp was minted and before the
// response arrived, so a value longer than the served timestamp's age is not one envd
// measured and is dropped.
func readEnvdInitReport(header http.Header, servedAge time.Duration) envdInitReport {
	var r envdInitReport

	if v := header.Get(envdUnobservedHeader); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n >= 0 && n <= envdInitGuestCountMax {
			r.unobserved = &n
		}
	}

	if v := header.Get(envdClockCorrectionHeader); v != "" {
		if ms, err := strconv.ParseInt(v, 10, 64); err == nil && ms >= 0 && ms <= servedAge.Milliseconds() {
			d := time.Duration(ms) * time.Millisecond
			r.clockCorrection = &d
		}
	}

	return r
}

// envdInitAttempts tallies one start's /init attempts for the init call counter.
type envdInitAttempts struct {
	count int64
	// failed counts the attempts that failed, by the phase each died in.
	failed map[envdInitPhase]int64
	// last is the phase the most recent failed attempt died in.
	last envdInitPhase
	// servedAge is how old the served attempt's timestamp was when its response arrived.
	servedAge time.Duration
	// servedDial is how long the served attempt's TCP connect took; slowDials counts
	// the attempts, served or not, whose connect took over envdInitSlowDial.
	servedDial time.Duration
	slowDials  int64
	maxDial    time.Duration
}

// dialed notes one attempt's connect time.
func (a *envdInitAttempts) dialed(d time.Duration) {
	a.maxDial = max(a.maxDial, d)
	if d > envdInitSlowDial {
		a.slowDials++
	}
}

// spanAttrs describes the start's attempts on its envd-init span: how many were
// sent, how many died in each phase, and what the served one cost to connect.
func (a *envdInitAttempts) spanAttrs() []attribute.KeyValue {
	var failed int64
	for _, n := range a.failed {
		failed += n
	}
	attrs := []attribute.KeyValue{
		attribute.Int64("envd.init.attempts", a.count),
		attribute.Int64("envd.init.failed", failed),
		attribute.Int64("envd.init.slow_dials", a.slowDials),
	}
	if a.maxDial > 0 {
		attrs = append(attrs, attribute.Float64("envd.init.max_dial_ms", float64(a.maxDial)/float64(time.Millisecond)))
	}
	if a.servedDial > 0 {
		attrs = append(attrs, attribute.Float64("envd.init.dial_ms", float64(a.servedDial)/float64(time.Millisecond)))
	}
	if a.servedAge > 0 {
		attrs = append(attrs, attribute.Float64("envd.init.served_age_ms", float64(a.servedAge)/float64(time.Millisecond)))
	}
	for _, phase := range []envdInitPhase{envdInitPhaseConnect, envdInitPhaseWrite, envdInitPhaseResponse} {
		if n := a.failed[phase]; n > 0 {
			attrs = append(attrs, attribute.Int64("envd.init.failed."+string(phase), n))
		}
	}

	return attrs
}

// spanAttrs describes what the served /init reported, for the envd-init span.
func (r envdInitReport) spanAttrs() []attribute.KeyValue {
	var attrs []attribute.KeyValue
	if r.clockCorrection != nil {
		attrs = append(attrs, attribute.Float64("envd.init.clock_correction_ms", float64(*r.clockCorrection)/float64(time.Millisecond)))
	}
	if r.unobserved != nil {
		attrs = append(attrs, attribute.Int64("envd.init.unobserved_handlers", *r.unobserved))
	}

	return attrs
}

func (a *envdInitAttempts) fail(phase envdInitPhase) {
	if a.failed == nil {
		a.failed = make(map[envdInitPhase]int64)
	}
	a.failed[phase]++
	a.last = phase
}

// attemptPhase follows one /init attempt through its connection and its write.
type attemptPhase struct {
	connected atomic.Bool
	wrote     atomic.Bool
	got100    atomic.Bool
	// dialStart and dialNanos time the TCP connect, when the transport dialed one.
	dialStart atomic.Pointer[time.Time]
	dialNanos atomic.Int64
}

// dial is how long the attempt's TCP connect took, zero when none completed.
func (p *attemptPhase) dial() time.Duration {
	return time.Duration(p.dialNanos.Load())
}

func (p *attemptPhase) trace(ctx context.Context) context.Context {
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		ConnectStart: func(string, string) {
			start := time.Now()
			p.dialStart.Store(&start)
		},
		ConnectDone: func(_, _ string, _ error) {
			if start := p.dialStart.Load(); start != nil {
				p.dialNanos.Store(int64(time.Since(*start)))
			}
		},
		GotConn:        func(httptrace.GotConnInfo) { p.connected.Store(true) },
		Got100Continue: func() { p.got100.Store(true) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				p.wrote.Store(true)
			}
		},
	})
}

func (p *attemptPhase) phase() envdInitPhase {
	switch {
	case p.wrote.Load():
		return envdInitPhaseResponse
	case p.connected.Load():
		return envdInitPhaseWrite
	default:
		return envdInitPhaseConnect
	}
}

// heldPhase is phase for a held attempt, whose body goes out only after envd's 100
// Continue: net/http reports the request written when the connection ends during that
// wait, with the body unwritten, so an attempt that wrote but got no 100 died writing.
func (p *attemptPhase) heldPhase() envdInitPhase {
	if p.wrote.Load() && !p.got100.Load() {
		return envdInitPhaseWrite
	}

	return p.phase()
}

// envdOp is the path segment of a parameterless envd POST endpoint.
type envdOp string

const (
	envdOpFreeze   envdOp = "freeze"
	envdOpUnfreeze envdOp = "unfreeze"
	envdOpFsfreeze envdOp = "fsfreeze"
	envdOpFsthaw   envdOp = "fsthaw"
)

// envdInitRequest is the POST /init one start sends. Its body and headers are fixed for
// the start; each attempt stamps its own Timestamp when it marshals the body.
type envdInitRequest struct {
	address     string
	body        envd.PostInitJSONBody
	accessToken *string
	sandbox     sbxlogger.SandboxMetadata
}

// newEnvdInitRequest builds the /init request whose CA bundle is the one for envd at
// envdVersion.
func (s *Sandbox) newEnvdInitRequest(address, envdVersion string) *envdInitRequest {
	return &envdInitRequest{
		address: address,
		sandbox: s.LoggerMetadata(),
		body: envd.PostInitJSONBody{
			LifecycleID:    s.LifecycleID,
			EnvVars:        s.initEnvVars(),
			HyperloopIP:    s.config.NetworkConfig.OrchestratorInSandboxIPAddress,
			AccessToken:    utils.DerefOrDefault(s.Config.Envd.AccessToken, ""),
			DefaultUser:    utils.DerefOrDefault(s.Config.Envd.DefaultUser, ""),
			DefaultWorkdir: utils.DerefOrDefault(s.Config.Envd.DefaultWorkdir, ""),
			VolumeMounts:   s.convertMounts(s.Config.VolumeMounts),
			CaBundle:       envdCABundleFor(s.Config, s.egressProxy.CABundle(envdVersion)),
			// A snapshot may resume with a different number of guest CPUs online.
			CpuCount:             s.guestCpuCount(),
			ExposeLocalhostPorts: s.exposeLocalhostPorts(envdVersion),
		},
		accessToken: s.Config.Envd.AccessToken,
	}
}

// ExpectedEnvdVersion is the envd version the guest is expected to run, read for the CA
// bundle each /init sends and by the network-assign hook. The delivered mark never leads
// here, because a live upgrade only runs on an envd that has already answered /init.
func (s *Sandbox) ExpectedEnvdVersion() string {
	if v := s.RunningEnvdVersion(); v != "" {
		return v
	}
	if s.inheritedEnvdVersion != "" {
		return s.inheritedEnvdVersion
	}

	return s.Config.Envd.Version
}

// marshal encodes the body with ts as its timestamp.
func (r *envdInitRequest) marshal(ts time.Time) ([]byte, error) {
	r.body.Timestamp = ts

	return json.Marshal(r.body)
}

// newHTTPRequest builds the POST carrying body on ctx.
func (r *envdInitRequest) newHTTPRequest(ctx context.Context, body []byte) (*http.Request, error) {
	request, err := http.NewRequestWithContext(WithEnvdSandbox(ctx, r.sandbox), http.MethodPost, r.address, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}

	// make sure request to already authorized envd will not fail
	// this can happen in sandbox resume and in some edge cases when previous request was success, but we continued
	if r.accessToken != nil {
		request.Header.Set("X-Access-Token", *r.accessToken)
	}

	return request, nil
}

// doRequestWithInfiniteRetries does a request with infinite retries until the context is done.
// The parent context must be bounded — by a deadline/timeout, or by a cancel
// the caller races against sandbox liveness (WaitForEnvd, bestEffortEnvdReinit).
func (s *Sandbox) doRequestWithInfiniteRetries(
	ctx context.Context,
	initRequest *envdInitRequest,
) (*http.Response, envdInitAttempts, error) {
	var attempts envdInitAttempts

	for {
		timestamp := time.Now()
		body, err := initRequest.marshal(timestamp)
		if err != nil {
			return nil, attempts, err
		}

		attempts.count++
		var phase attemptPhase
		reqCtx, cancel := context.WithTimeout(phase.trace(s.EnvdContext(ctx)), s.internalConfig.EnvdInitRequestTimeout)
		request, err := initRequest.newHTTPRequest(reqCtx, body)
		if err != nil {
			cancel()

			return nil, attempts, err
		}

		response, err := sandboxHttpClient.Do(request)
		attempts.dialed(phase.dial())
		if err == nil {
			response.Body = &cancelOnClose{ReadCloser: response.Body, cancel: cancel}
			attempts.servedAge = time.Since(timestamp)
			attempts.servedDial = phase.dial()

			return response, attempts, nil
		}
		cancel()

		attempts.fail(phase.phase())

		select {
		case <-ctx.Done():
			return nil, attempts, fmt.Errorf("%w with cause: %w", ctx.Err(), context.Cause(ctx))
		case <-time.After(loopDelay):
		}
	}
}

// callEnvdFreeze issues the pre-pause freeze through envd's native POST /freeze --
// freezing the workload cgroups directly, with no Process.Start and no shell -- and
// returns what envd observed.
//
// We always send maxWaitMs, which is what asks for the structured result. An envd
// predating that parameter answers 204 instead; that is not an error, only an envd whose
// observed counts are unavailable, so the zero result comes back with ok=false.
func (s *Sandbox) callEnvdFreeze(ctx context.Context, timeout time.Duration, hierarchy bool, maxCgroups int) (result envd.FreezeResult, ok bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Tell envd how long to wait, derived from our own timeout minus a round-trip
	// margin, so one flag moves both halves and envd never waits past the point where
	// we would have given up on it.
	maxWaitMs := max((timeout - freezeRoundTripMargin).Milliseconds(), 1)

	query := fmt.Sprintf("maxWaitMs=%d", maxWaitMs)
	if hierarchy {
		// The flag lives here because envd has no LaunchDarkly, so the mode travels on
		// the request. FreezeResult echoes back what envd actually ran, which is what
		// makes an envd that ignores this parameter visible rather than assumed.
		query += fmt.Sprintf("&mode=%s&maxCgroups=%d", envd.PostFreezeParamsModeHierarchy, maxCgroups)
	}

	resp, err := s.doEnvdPost(ctx, string(envdOpFreeze), query)
	if err != nil {
		return envd.FreezeResult{}, false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNoContent {
		return envd.FreezeResult{}, false, nil
	}

	if resp.StatusCode != http.StatusOK {
		return envd.FreezeResult{}, false, fmt.Errorf("freeze returned %d: %s", resp.StatusCode, envdErrorBody(resp.Body))
	}

	if err := decodeEnvdResult(resp.Body, &result); err != nil {
		return envd.FreezeResult{}, false, fmt.Errorf("decode freeze result: %w", err)
	}

	return result, true, nil
}

// callEnvdUnfreeze calls envd's native POST /unfreeze endpoint. Used by the
// pause-failure rollback and after an in-place checkpoint; the resume thaw runs
// inside /init and does not use this.
func (s *Sandbox) callEnvdUnfreeze(ctx context.Context, timeout time.Duration) error {
	return s.callEnvdPostOp(ctx, timeout, envdOpUnfreeze)
}

// callEnvdFsfreeze calls envd's native POST /fsfreeze endpoint to freeze the
// guest rootfs before a filesystem-only pause, flushing it to a consistent
// on-disk state.
func (s *Sandbox) callEnvdFsfreeze(ctx context.Context, timeout time.Duration) error {
	return s.callEnvdPostOp(ctx, timeout, envdOpFsfreeze)
}

// callEnvdFsthaw calls envd's native POST /fsthaw endpoint. Reserved for the
// pause-failure rollback path so a frozen rootfs can't leave the live VM
// deadlocked.
func (s *Sandbox) callEnvdFsthaw(ctx context.Context, timeout time.Duration) error {
	return s.callEnvdPostOp(ctx, timeout, envdOpFsthaw)
}

func (s *Sandbox) callEnvdPostOp(ctx context.Context, timeout time.Duration, op envdOp) error {
	return s.postEnvd(ctx, timeout, string(op))
}

// callEnvdCollapse calls envd's native POST /collapse endpoint, which compacts
// envd's own anonymous heap into 2 MiB hugepages before pause so it faults
// fewer distinct frames on resume. Unlike freeze/unfreeze it returns a body:
// the per-call collapse stats, which the caller records as metrics and span
// attributes.
func (s *Sandbox) callEnvdCollapse(ctx context.Context, timeout time.Duration) (envd.CollapseResult, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resp, err := s.doEnvdPost(ctx, "collapse")
	if err != nil {
		return envd.CollapseResult{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return envd.CollapseResult{}, fmt.Errorf("collapse returned %d: %s", resp.StatusCode, envdErrorBody(resp.Body))
	}

	var result envd.CollapseResult
	if err := decodeEnvdResult(resp.Body, &result); err != nil {
		return envd.CollapseResult{}, fmt.Errorf("decode collapse result: %w", err)
	}

	return result, nil
}

// postEnvd issues an authenticated POST to envd's /<path> endpoint with a tight,
// dedicated deadline and expects 204 No Content.
func (s *Sandbox) postEnvd(ctx context.Context, timeout time.Duration, path string) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	resp, err := s.doEnvdPost(ctx, path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("%s returned %d: %s", path, resp.StatusCode, envdErrorBody(resp.Body))
	}

	return nil
}

// envdInternalEnvVars are the variables envd sets itself. GET /envs returns them beside the
// user's, and a replacement envd sets its own, so they are not sent back on /init.
var envdInternalEnvVars = [...]string{"E2B_SANDBOX", "E2B_SANDBOX_ID", "E2B_TEMPLATE_ID", "E2B_EVENTS_ADDRESS"}

// userEnvVars returns a copy of vars without the variables envd sets itself.
func userEnvVars(vars map[string]string) map[string]string {
	out := maps.Clone(vars)
	for _, key := range envdInternalEnvVars {
		delete(out, key)
	}

	return out
}

// ErrEnvdEnvVarsConflict means a start configured with environment variables found different
// ones in the running envd. Which set a live upgrade should keep is undecided, so it declines.
var ErrEnvdEnvVarsConflict = errors.New("configured env vars differ from the running envd's")

// initEnvVars is the environment an /init sends: the ones the start was configured with, or
// else the variables CaptureEnvdEnvVars read.
func (s *Sandbox) initEnvVars() map[string]string {
	if len(s.Config.Envd.Vars) > 0 {
		return s.Config.Envd.Vars
	}
	if captured := s.capturedEnvVars.Load(); captured != nil {
		return *captured
	}

	return nil
}

// CaptureEnvdEnvVars reads the running envd's default environment (GET /envs) and keeps its
// user variables for every later /init, returning how many /init will send.
//
// A memory resume's config carries no variables, because the guest holds them in memory. A
// live upgrade replaces envd with a process that starts without them, so the post-upgrade
// /init has to send them back. A start configured with variables sends its own, which must
// match the running envd's: if they differ it returns ErrEnvdEnvVarsConflict. On an error
// nothing is kept, and the caller must not upgrade.
func (s *Sandbox) CaptureEnvdEnvVars(ctx context.Context, timeout time.Duration) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(s.EnvdContext(ctx), http.MethodGet, s.envdServerURL()+"/envs", nil)
	if err != nil {
		return 0, fmt.Errorf("build env vars request: %w", err)
	}
	if s.Config.Envd.AccessToken != nil {
		req.Header.Set("X-Access-Token", *s.Config.Envd.AccessToken)
	}

	resp, err := sandboxHttpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("get env vars: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("get env vars returned %d: %s", resp.StatusCode, envdErrorBody(resp.Body))
	}

	var vars map[string]string
	if err := decodeEnvdResult(resp.Body, &vars); err != nil {
		return 0, fmt.Errorf("decode env vars: %w", err)
	}
	if vars == nil {
		return 0, errors.New("get env vars returned null")
	}
	vars = userEnvVars(vars)
	// envd keeps its own value for those names whatever /init sends, so a start configured
	// with one is no conflict.
	if configured := userEnvVars(s.Config.Envd.Vars); len(configured) > 0 && !maps.Equal(configured, vars) {
		return 0, ErrEnvdEnvVarsConflict
	}

	s.capturedEnvVars.Store(&vars)

	return len(vars), nil
}

// CallEnvdUpgrade triggers envd's POST /upgrade — the orchestrator-driven
// live-upgrade trigger. It streams the new envd binary
// from localSrcPath as the (authenticated) request body; envd writes it to
// guestBinPath inside the guest and then same-PID re-execs into it. Delivering
// over the token-authenticated /upgrade endpoint avoids the unauthenticated
// /files path that a runtime (post-/init) sandbox rejects.
//
// envd reads the whole body, then execs and never responds, so the connection
// drops without a reply: a transport error after the body was sent is the
// expected success path. The caller must follow with WaitForEnvd.
//
// execConfirmed reports whether the same-PID exec is CONFIRMED to have happened
// (a connection reset/EOF after the body was sent). A deadline OR a cancelled
// ctx returns (false, nil): ambiguous — envd may still be mid-handover on the
// old binary — so the caller must NOT treat a follow-up not-ready as an
// unrecoverable brick. The request is bounded by the timeout ctx deadline, not
// sandboxHttpClient's shorter client-level Timeout.
func (s *Sandbox) CallEnvdUpgrade(ctx context.Context, localSrcPath, guestBinPath string, timeout time.Duration) (execConfirmed bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	f, err := os.Open(localSrcPath)
	if err != nil {
		return false, fmt.Errorf("open envd source %s: %w", localSrcPath, err)
	}
	defer f.Close()

	req, err := http.NewRequestWithContext(s.EnvdContext(ctx), http.MethodPost, s.envdServerURL()+"/upgrade", f)
	if err != nil {
		return false, fmt.Errorf("build upgrade request: %w", err)
	}
	if fi, statErr := f.Stat(); statErr == nil {
		req.ContentLength = fi.Size()
	}
	if s.Config.Envd.AccessToken != nil {
		req.Header.Set("X-Access-Token", *s.Config.Envd.AccessToken)
	}
	req.Header.Set("X-Envd-Upgrade-Bin", guestBinPath)

	// Reuse the shared transport but drop sandboxHttpClient's short client-level
	// Timeout (10s) — it would preempt the deliverTimeout ctx above and cut the
	// upgrade off before envd finishes reading the body and exec'ing. The ctx
	// deadline is the sole delivery budget.
	resp, err := NewEnvdHTTPClient(0).Do(req)
	if err != nil {
		// envd reads the whole body, then execs without responding, so a
		// transport error AFTER the request reached it (connection reset/EOF) is
		// the expected success path. But a failure to even reach a running envd
		// (connection refused, or a dial-phase failure) means the upgrade was
		// never delivered — surface it so the caller doesn't record a false
		// success. A deadline is deliberately NOT treated as delivery failure
		// (ambiguous — see isUpgradeDeliveryFailure — left to version confirm).
		if isUpgradeDeliveryFailure(err) {
			return false, fmt.Errorf("deliver upgrade to envd: %w", err)
		}
		// A context error — the deliverTimeout deadline OR a cancelled parent ctx
		// (e.g. the resume budget ran out) — means we gave up before observing the
		// exec, so it is NOT confirmed: envd may still be mid-handover on the old
		// binary. Report success-but-unconfirmed so the caller keeps a follow-up
		// not-ready recoverable rather than a fatal brick.
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return false, nil
		}
		// Anything else here reached envd (it passed isUpgradeDeliveryFailure) and
		// isn't a context error, so it's the expected post-send connection
		// reset/EOF = the same-PID exec fired.
		return true, nil
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return false, fmt.Errorf("upgrade returned %d: %s", resp.StatusCode, envdErrorBody(resp.Body))
	}

	// envd answered instead of exec'ing — no swap happened, exec not confirmed.
	return false, nil
}

// isUpgradeDeliveryFailure reports whether an error from the /upgrade request
// means the binary never reached a running envd — a genuine failure — as opposed
// to the expected post-send connection drop when envd execs mid-response.
//
// A deadline is deliberately NOT treated as failure: it's ambiguous (envd may
// have exec'd and simply never answered), so it's left to the post-upgrade
// version confirmation to decide the true outcome.
func isUpgradeDeliveryFailure(err error) bool {
	// Covered (=> true, "the binary never reached a running envd, so no swap"):
	//   - syscall.ECONNREFUSED: nothing is listening on the envd port.
	//   - net.OpError with Op == "dial": the connection could not be established
	//     (DNS / dial-phase failure) before any byte was sent.
	// Deliberately NOT covered (=> false, i.e. treated as the expected
	// post-send drop): connection reset / EOF / unexpected EOF after the body
	// was sent (envd exec'd mid-response), and context deadline / timeout — the
	// latter is ambiguous (envd may have exec'd and simply never answered), so
	// it is left to the post-upgrade version confirmation to decide the outcome.
	if errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}

	return false
}

// setLiveEnvdVersion records the version the running envd last reported.
func (s *Sandbox) setLiveEnvdVersion(v string) {
	s.liveEnvdVersion.Store(&v)
}

// envdVersionMaxBytes bounds a guest-reported envd version admitted to an instrument
// label or the held-init gate. A release version is a dozen bytes. The bound limits one
// value's length, not how many values a guest can report; envdRunningVersionAttr keeps
// the label to versions the orchestrator holds.
const envdVersionMaxBytes = 64

// envdRunningVersionUnknown labels a start no admissible version report reached: nothing
// was served, or the served X-Envd-Version did not parse as semver within the byte bound.
const envdRunningVersionUnknown = "unknown"

// envdRunningVersionOther labels a start whose envd reported an admissible version this
// handle does not hold (holdsEnvdVersion). The guest picks that value, so it is not a
// label: each distinct one would be a new series on a metrics path every team shares.
const envdRunningVersionOther = "other"

// envdRunningVersionKey carries the running envd's version beside the template-baked
// envd.version, which never changes across a live upgrade.
const envdRunningVersionKey = attribute.Key("envd.running_version")

// admissibleEnvdVersion returns v when it is a semver version within envdVersionMaxBytes.
// X-Envd-Version is written by a guest the customer controls, so it is checked where it is
// read for a label or a decision; LiveEnvdVersion keeps the raw report for the upgrade
// trigger, which validates it itself.
func admissibleEnvdVersion(v string) (string, bool) {
	if v == "" || len(v) > envdVersionMaxBytes || !utils.IsValidVersion(v) {
		return "", false
	}

	return v, true
}

// envdRunningVersionAttr labels an init instrument with the version the running envd
// reported on this handle's last served /init when the orchestrator holds that version,
// other when it does not, or unknown.
func (s *Sandbox) envdRunningVersionAttr() attribute.KeyValue {
	v, ok := admissibleEnvdVersion(s.LiveEnvdVersion())
	switch {
	case !ok:
		v = envdRunningVersionUnknown
	case !s.holdsEnvdVersion(v):
		v = envdRunningVersionOther
	}

	return envdRunningVersionKey.String(v)
}

// holdsEnvdVersion reports whether v is an envd version the orchestrator holds for this
// sandbox: the template-baked one, the one an offline upgrade swapped in before this boot,
// the one a confirmed live upgrade delivered in this life, or one this node's upgrade
// targets resolved to. The version a resume inherits for the gate (resumeGateEnvdVersion)
// is not held: it may be what an earlier life's guest reported.
func (s *Sandbox) holdsEnvdVersion(v string) bool {
	if v == s.Config.Envd.Version {
		return true
	}
	if p := s.deliveredEnvdVersion.Load(); p != nil && v == *p {
		return true
	}
	if p := s.offlineEnvdVersion.Load(); p != nil && v == *p {
		return true
	}
	// A version this node's upgrade targets resolved to: an earlier life of this sandbox
	// may have been upgraded to it.
	if s.envdTargets.holds(v) {
		return true
	}

	return false
}

// envdTargetVersions are the envd versions this node's live and offline upgrade targets
// resolved to. They are read from the orchestrator's own binaries, so a guest cannot add
// one, and they hold only what a resolution on this node has read since it started.
type envdTargetVersions struct {
	m sync.Map
}

func (t *envdTargetVersions) holds(v string) bool {
	if t == nil {
		return false
	}
	_, ok := t.m.Load(v)

	return ok
}

// recording wraps an upgrade target's version probe so that every version it reads is held,
// whatever the resolution then decides: a sandbox already on the target is the case that
// needs it.
func (t *envdTargetVersions) recording(get func(context.Context, string) (string, error)) func(context.Context, string) (string, error) {
	if t == nil {
		return get
	}

	return func(ctx context.Context, path string) (string, error) {
		v, err := get(ctx, path)
		if a, ok := admissibleEnvdVersion(v); err == nil && ok {
			t.m.Store(a, struct{}{})
		}

		return v, err
	}
}

// LiveEnvdVersion returns the version the running envd last reported on /init,
// or "" if none has been captured yet.
func (s *Sandbox) LiveEnvdVersion() string {
	if p := s.liveEnvdVersion.Load(); p != nil {
		return *p
	}

	return ""
}

// EnvdHandoverResult is the live-upgrade handover outcome the running envd
// reported on /init (X-Envd-Handover). Its JSON tags match envd's
// api.handoverResult so the header unmarshals directly.
type EnvdHandoverResult struct {
	// Failed is true when the in-guest handover itself failed post-execve (the
	// workload was not re-adopted), so a version flip to the target is NOT a
	// healthy upgrade — the trigger fails the resume on it.
	Failed bool `json:"failed"`
	// Every item is total-carried + failed-subset (ok = total - failed).
	Procs          int `json:"procs"`
	ProcsFailed    int `json:"procs_failed"`
	Retained       int `json:"retained"`
	RetainedFailed int `json:"retained_failed"`
	Watchers       int `json:"watchers"`
	WatchersFailed int `json:"watchers_failed"`
	EnvVars        int `json:"env_vars"`
}

// setHandoverResult records the handover outcome the running envd last reported.
func (s *Sandbox) setHandoverResult(h *EnvdHandoverResult) {
	s.handoverResult.Store(h)
}

// HandoverResult returns the last handover outcome the running envd reported on
// /init, or nil if it never booted from a live-upgrade handover.
func (s *Sandbox) HandoverResult() *EnvdHandoverResult {
	return s.handoverResult.Load()
}

// EnvdReportedDefaults is what the running envd last said it is effectively serving with,
// or nil if it never reported any.
//
// Nil is a capability answer rather than an empty one, and callers rely on that: the header
// and the handover blob's defaults field ship in the same envd, so an envd that reports
// nothing here is also one whose blob cannot carry the exec context across a swap.
func (s *Sandbox) EnvdReportedDefaults() *EnvdEffectiveDefaults {
	return s.envdReportedDefaults.Load()
}

// EnvdWorkdirWithheld reports that a recorded default workdir was not re-sent at start, so
// it lives only in the running envd's memory. False on every path that sends one.
func (s *Sandbox) EnvdWorkdirWithheld() bool {
	return s.envdWorkdirWithheld
}

// envdWorkdirWithheld decides whether a recorded workdir is being left in the running
// process instead of re-sent. BOTH terms are required: a recorded value alone is not
// withheld if the start path is also sending it, which is exactly the filesystem-only cold
// boot — it reconstructs and sends the recorded workdir, and it reaches the same
// live-upgrade gate as a memory resume.
func envdWorkdirWithheld(meta metadata.Template, sentWorkdir *string) bool {
	return meta.Context.WorkDir != nil && sentWorkdir == nil
}

// envdServerURL returns the base URL (scheme://host:port) of the sandbox's envd
// HTTP server. A non-empty internalConfig.envdServerURLOverride redirects it
// (test-only; production always uses the slot IP and the default envd port).
func (s *Sandbox) envdServerURL() string {
	if s.internalConfig.envdServerURLOverride != "" {
		return s.internalConfig.envdServerURLOverride
	}

	return fmt.Sprintf("http://%s:%d", s.Slot.HostIPString(), consts.DefaultEnvdServerPort)
}

// doEnvdPost builds and sends an authenticated POST to envd's /<path> endpoint.
// The caller owns the returned response and must close its body. Status handling
// is left to the caller because the endpoints disagree on success: /collapse
// returns 200 with a body, while the cgroup ops return 204 No Content. The
// deadline must live on ctx (callers set it via context.WithTimeout) so it
// stays in force while the caller reads the body.
func (s *Sandbox) doEnvdPost(ctx context.Context, path string, query ...string) (*http.Response, error) {
	return s.doEnvdPostWith(ctx, &sandboxHttpClient, path, query...)
}

// doEnvdPostWith is doEnvdPost through client, for a call that may take longer
// than sandboxHttpClient's own Timeout.
func (s *Sandbox) doEnvdPostWith(ctx context.Context, client *http.Client, path string, query ...string) (*http.Response, error) {
	address := s.envdServerURL() + "/" + path
	if len(query) > 0 && query[0] != "" {
		address += "?" + query[0]
	}
	req, err := http.NewRequestWithContext(s.EnvdContext(ctx), http.MethodPost, address, nil)
	if err != nil {
		return nil, fmt.Errorf("build %s request: %w", path, err)
	}
	if s.Config.Envd.AccessToken != nil {
		req.Header.Set("X-Access-Token", *s.Config.Envd.AccessToken)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s request: %w", path, err)
	}

	return resp, nil
}

func (s *Sandbox) convertMounts(mounts []VolumeMountConfig) []envd.VolumeMount {
	results := make([]envd.VolumeMount, 0, len(mounts))

	for _, mount := range mounts {
		results = append(results, envd.VolumeMount{
			NfsTarget: fmt.Sprintf("%s:%s", s.config.NetworkConfig.OrchestratorInSandboxIPAddress, s.NFSMountPath(mount.Name)),
			Path:      mount.Path,
		})
	}

	return results
}

// envdInitOptions are the per-caller choices of one initEnvd.
type envdInitOptions struct {
	// budget is the caller's envd-wait budget, which ends the start through its context.
	// The held request waits up to it for envd to ask for the body.
	budget time.Duration
	// reinit is the post-checkpoint re-init's handle, through which a Pause stops it.
	reinit *envdReinit
	// onResponse lets WaitForEnvd capture faults before response processing and
	// the network-ready hook can add post-response work.
	onResponse func()
}

func (s *Sandbox) initEnvd(ctx context.Context, startType StartType, recordMetrics bool, opts envdInitOptions) (e error) {
	ctx, span := tracer.Start(ctx, "envd-init", trace.WithAttributes(telemetry.WithEnvdVersion(s.Config.Envd.Version)))
	defer func() {
		if e != nil {
			span.SetStatus(codes.Error, e.Error())
		}

		span.End()
	}()

	// The init instruments describe the first start of a handle that is a customer start.
	// A later /init on the same handle (the post-upgrade re-check, a template build's envd
	// swap, the post-checkpoint re-init) and a throwaway record nothing.
	countStart := recordMetrics && !s.skipStartupMetrics

	// The version the gate reads, taken before the served /init replaces the reported one.
	gateVersion := s.envdGateVersion()
	held := s.useHeldInit(ctx)
	if opts.reinit != nil && !opts.reinit.begin(held) {
		return fmt.Errorf("failed to init envd: %w", errEnvdReinitCut)
	}
	loop := envdInitLoopLegacy
	if held {
		loop = envdInitLoopHeld
	}
	s.lastEnvdInitLoop.Store(&loop)
	transport := s.envdTransport(ctx)
	span.SetAttributes(attribute.String("envd.init.loop", string(loop)), attribute.String("envd.transport", transport))

	attributes := []attribute.KeyValue{
		telemetry.WithEnvdVersion(s.Config.Envd.Version),
		attribute.Int64("timeout_ms", s.internalConfig.EnvdInitRequestTimeout.Milliseconds()),
		attribute.String("start_type", string(startType)),
		attribute.String("loop", string(loop)),
		attribute.String("transport", transport),
		s.teamAttr(),
	}

	var (
		attempts envdInitAttempts
		served   bool
		report   envdInitReport
	)
	defer func() {
		// The span carries what the counters cannot: this start's own attempts and
		// what its served /init reported, so a slow envd-init can be read on its trace.
		span.SetAttributes(attempts.spanAttrs()...)
		span.SetAttributes(attribute.Bool("envd.init.served", served))
		span.SetAttributes(report.spanAttrs()...)
		if countStart {
			s.recordEnvdInitStart(ctx, attributes, attempts, served, report, e)
		}
	}()

	baseURL := s.envdServerURL()
	bundleVersion := s.ExpectedEnvdVersion()
	initRequest := s.newEnvdInitRequest(baseURL+"/init", bundleVersion)

	var (
		response *http.Response
		err      error
	)
	if held {
		heldClient, clientErr := newHeldInitClient(baseURL, s.envdInitConnectTimeout(ctx), opts.budget)
		if clientErr != nil {
			return fmt.Errorf("failed to init envd: %w", clientErr)
		}
		defer heldClient.close()

		if s.skipThaw {
			initRequest.body.Thaw = envd.Skip
		}
		response, attempts, err = s.doHeldInit(ctx, heldClient, initRequest, countStart, opts.reinit)
	} else {
		response, attempts, err = s.doRequestWithInfiniteRetries(ctx, initRequest)
	}
	if err == nil && opts.onResponse != nil {
		opts.onResponse()
	}
	if err != nil && (errors.Is(err, errEnvdReinitCut) || errors.Is(context.Cause(ctx), errEnvdReinitCut)) {
		return fmt.Errorf("failed to init envd: %w", errEnvdReinitCut)
	}
	if err != nil {
		s.log().Error(ctx, "failed to init envd after retries",
			logger.WithEnvdVersion(s.Config.Envd.Version),
			zap.Int64("timeout_ms", s.internalConfig.EnvdInitRequestTimeout.Milliseconds()),
			zap.String("loop", string(loop)),
			zap.Int64("attempts", attempts.count),
			zap.Error(err),
		)

		return fmt.Errorf("failed to init envd: %w", err)
	}

	served = true
	span.SetAttributes(attribute.Int("envd.init.http_status", response.StatusCode))
	defer response.Body.Close()
	// The response headers are read before the init counters are recorded, so that
	// anything the guest reports on /init can label the counters for this start.
	reported, admissible := s.readEnvdInitHeaders(ctx, response.Header, startType, countStart)
	s.recordReportedEnvdVersion(ctx, span, startType, bundleVersion, reported, admissible)

	if response.StatusCode != http.StatusNoContent {
		body := envdErrorBody(response.Body)
		s.log().Error(ctx, "envd init request failed",
			logger.WithEnvdVersion(s.Config.Envd.Version),
			zap.Int("status_code", response.StatusCode),
			zap.String("response_body", body),
		)

		err := fmt.Errorf("unexpected status code: %d: %s", response.StatusCode, body)
		if path := response.Header.Get(envdFailedVolumeHeader); path != "" {
			return fmt.Errorf("%w: %w", VolumeMountError{Path: utils.Truncate(path, maxVolumePathBytes)}, err)
		}

		return err
	}

	// What envd did with cpuCount (X-Envd-Cpus). A failed /init cannot report whether
	// envd accepted the target. The guest report is diagnostic; the host cgroup remains
	// the CPU limit.
	guestTarget := s.guestCpuCount()
	cpuOutcome, cpuErr := verifyEnvdCpuCount(response.Header.Get("X-Envd-Cpus"), guestTarget, s.resolvedVmVcpus)
	if s.resolvedVmVcpus > int64(guestTarget) {
		initReason := envdInitRepeat
		switch {
		case opts.reinit != nil:
			initReason = opts.reinit.purpose.reason
		case recordMetrics:
			initReason = envdInitFirst
		}
		envdCpuReports.Add(ctx, 1, metric.WithAttributes(
			attribute.String("sandbox_type", s.Runtime.SandboxType.String()),
			attribute.String("start_type", string(startType)),
			attribute.String("outcome", string(cpuOutcome)),
			attribute.String("init", string(initReason)),
		))
	}
	if cpuErr != nil {
		telemetry.ReportError(ctx, "envd CPU report anomaly", cpuErr,
			telemetry.WithSandboxID(s.Runtime.SandboxID),
			telemetry.WithTeamID(s.Runtime.TeamID),
			telemetry.WithTemplateID(s.Runtime.TemplateID),
			telemetry.WithBuildID(s.Runtime.BuildID),
			telemetry.WithEnvdVersion(s.LiveEnvdVersion()),
			attribute.Int("cpu_target", guestTarget),
			attribute.Int64("vm_vcpus", s.resolvedVmVcpus))
	}

	report = readEnvdInitReport(response.Header, attempts.servedAge)
	if held && s.skipThaw {
		s.recordHarvestThaw(ctx, response.Header, gateVersion)
	}

	if err := s.networkHook.OnEnvdReady(ctx, s, reported); err != nil {
		return fmt.Errorf("%w: %w", errEnvdRefusedByNetwork, err)
	}

	s.log().Debug(ctx, "succeeded to init envd",
		logger.WithEnvdVersion(s.Config.Envd.Version),
		zap.Int64("timeout_ms", s.internalConfig.EnvdInitRequestTimeout.Milliseconds()),
		zap.String("loop", string(loop)),
		zap.Int64("attempts", attempts.count),
	)

	span.SetStatus(codes.Ok, fmt.Sprintf("envd init returned %d", response.StatusCode))

	return nil
}

// guestCpuCount is the CPU count sent on /init: vcpu, or the VM's size when a resume allowed a smaller VM.
func (s *Sandbox) guestCpuCount() int {
	if s.resolvedVmVcpus > 0 && s.resolvedVmVcpus < s.Config.Vcpu {
		return int(s.resolvedVmVcpus)
	}

	return int(s.Config.Vcpu)
}

// envdCpus is envd's X-Envd-Cpus report; its JSON tags match envd's cpuReport.
type envdCpus struct {
	Online   int    `json:"online"`
	Possible int    `json:"possible"`
	Target   int    `json:"target"`
	Rejected string `json:"rejected"`
}

// The header is guest input: capped on the way in and bounded on the way into a log line.
const (
	envdCpusHeaderMaxBytes = 512
	envdCpusRejectedMaxLen = 100
)

// errEnvdRefusedByNetwork fails a start whose network-assign hook refused the envd that
// answered /init.
var errEnvdRefusedByNetwork = errors.New("the sandbox's network refused the envd that answered /init")

// recordReportedEnvdVersion puts the expected and reported envd versions on span, and warns
// when an admissible report is older than the expected version.
func (s *Sandbox) recordReportedEnvdVersion(ctx context.Context, span trace.Span, startType StartType, expected, reported string, admissible bool) {
	reportedAttr := envdRunningVersionUnknown
	if admissible {
		reportedAttr = reported
	}
	span.SetAttributes(
		attribute.String("envd.expected_version", expected),
		attribute.String("envd.reported_version", reportedAttr),
	)
	if !admissible {
		return
	}
	if newer, err := utils.IsGTEVersionWithTimestamp(reported, expected); err != nil || newer {
		return
	}
	span.SetAttributes(attribute.Bool("envd.version_regressed", true))
	s.log().Warn(ctx, "envd reported an older version than expected",
		zap.String("expected", expected),
		zap.String("reported", reported),
		zap.String("start_type", string(startType)),
		zap.Bool("placed", s.NetworkPlacement != nil),
	)
}

// errEnvdCannotSetCpus is an envd without CPU hotplug in a VM with spare vCPUs.
var errEnvdCannotSetCpus = errors.New("envd sent no X-Envd-Cpus, so it cannot manage the spare vcpus")

// envdInitReason is why an /init was sent: the first start's, a post-checkpoint re-init's,
// or any later one on the same handle (the envd upgrade readiness re-check).
type envdInitReason string

const (
	envdInitFirst  envdInitReason = "first"
	envdInitReinit envdInitReason = "reinit"
	envdInitRepeat envdInitReason = "repeat"
	// envdInitMemoryConfirm is the /init a start that changed its plugged memory sends to read
	// envd's memory limit after the plug.
	envdInitMemoryConfirm envdInitReason = "memory_confirm"
)

type envdCpuReportOutcome string

const (
	envdCpuReportedOK      envdCpuReportOutcome = "reported_ok"
	envdCpuNoHeader        envdCpuReportOutcome = "no_header"
	envdCpuUnreadable      envdCpuReportOutcome = "unreadable"
	envdCpuRejected        envdCpuReportOutcome = "rejected"
	envdCpuTargetMismatch  envdCpuReportOutcome = "target_mismatch"
	envdCpuPossibleLow     envdCpuReportOutcome = "possible_too_low"
	envdCpuPossibleUnknown envdCpuReportOutcome = "possible_unknown"
)

// verifyEnvdCpuCount checks envd's X-Envd-Cpus answer to the cpuCount sent on /init. No header is an
// envd that predates CPU hotplug, which matters only when the VM has more vCPUs than the sandbox uses.
func verifyEnvdCpuCount(header string, want int, vmVcpus int64) (envdCpuReportOutcome, error) {
	if header == "" {
		if vmVcpus > int64(want) {
			return envdCpuNoHeader, errEnvdCannotSetCpus
		}

		return envdCpuNoHeader, nil
	}
	r, err := decodeEnvdHeader[envdCpus](header, envdCpusHeaderMaxBytes)
	if err != nil {
		return envdCpuUnreadable, fmt.Errorf("unreadable X-Envd-Cpus: %w", err)
	}
	if r.Rejected != "" {
		return envdCpuRejected, fmt.Errorf("cpu count %d rejected, guest keeps %d of %d: %s", want, r.Target, r.Possible, utils.Truncate(r.Rejected, envdCpusRejectedMaxLen))
	}
	if r.Target != want {
		return envdCpuTargetMismatch, fmt.Errorf("cpu count %d sent, guest targets %d of %d", want, r.Target, r.Possible)
	}
	if vmVcpus > int64(want) {
		if r.Possible <= 0 {
			return envdCpuPossibleUnknown, fmt.Errorf("guest reported %d possible CPUs for a %d-vCPU VM", r.Possible, vmVcpus)
		}
		if int64(r.Possible) < vmVcpus {
			return envdCpuPossibleLow, fmt.Errorf("guest reports %d possible CPUs for a %d-vCPU VM", r.Possible, vmVcpus)
		}
	}

	return envdCpuReportedOK, nil
}

// envdFailedVolumeHeader names the volume path a failed /init could not mount.
const envdFailedVolumeHeader = "X-Envd-Failed-Volume"

// maxVolumePathBytes bounds the guest-written volume path kept in an error.
const maxVolumePathBytes = 4096

// VolumeMountError reports a volume envd could not mount. Its message names only the
// path the caller asked for, so it is safe to return to the user.
type VolumeMountError struct {
	Path string
}

func (e VolumeMountError) Error() string {
	return fmt.Sprintf("failed to mount volume at %q", e.Path)
}

// recordEnvdInitStart records one counted start on the init instruments. base is the
// start's envd.version, timeout_ms, start_type and loop: every failed
// attempt that preceded the start's outcome as a transient exit labelled with the phase it
// died in, then exactly one terminal exit, so that the counter's non-transient exits count
// starts. A start that failed after a response arrived (a non-204)
// died in the response phase; one that never got a response ends on its last attempt, which
// is then the terminal exit rather than a transient one. On success it also records how old
// the served /init's timestamp was when its response arrived, and what that response
// reported: envd's clock correction and its unobserved-handler count.
func (s *Sandbox) recordEnvdInitStart(ctx context.Context, base []attribute.KeyValue, attempts envdInitAttempts, served bool, report envdInitReport, e error) {
	callAttributes := func(exit envdInitExitType, phase envdInitPhase) []attribute.KeyValue {
		attrs := append(slices.Clone(base),
			// success is kept for backward compatibility until consumers move to exit_type.
			attribute.Bool("success", exit == envdInitExitSuccess),
			attribute.String("exit_type", string(exit)),
			s.envdRunningVersionAttr(),
		)
		if exit != envdInitExitSuccess {
			attrs = append(attrs, attribute.String("phase", string(phase)))
		}

		// The cohort is read here rather than appended where the header decodes, so that
		// every exit of a start carries the same attribute set. A start that got no
		// response has no report to find.
		return append(attrs, s.envdProtectionAttrs()...)
	}

	terminal := envdInitPhaseResponse
	if !served {
		terminal = attempts.last
		if terminal == "" {
			terminal = envdInitPhaseConnect
		} else {
			attempts.failed[terminal]--
		}
	}

	for phase, n := range attempts.failed {
		if n > 0 {
			envdInitCalls.Add(ctx, n, metric.WithAttributes(callAttributes(envdInitExitTransient, phase)...))
		}
	}

	exit := classifyEnvdInitExit(e)
	envdInitCalls.Add(ctx, 1, metric.WithAttributes(callAttributes(exit, terminal)...))

	if e != nil {
		return
	}

	envdInitTimestampAge.Record(ctx, float64(attempts.servedAge)/float64(time.Millisecond), metric.WithAttributes(base...))

	// timeout_ms is the legacy loop's window: it shapes the timestamp's age, not envd's
	// own work, so the instruments read off envd's report leave it out.
	reportAttrs := slices.DeleteFunc(slices.Clone(base), func(kv attribute.KeyValue) bool { return kv.Key == "timeout_ms" })
	if report.clockCorrection != nil {
		envdInitClockCorrection.Record(ctx, float64(*report.clockCorrection)/float64(time.Millisecond), metric.WithAttributes(reportAttrs...))
	}
	if report.unobserved != nil {
		envdInitUnobservedHandlers.Add(ctx, *report.unobserved, metric.WithAttributes(reportAttrs...))
	}
}

// readEnvdInitHeaders records what the running envd reports on a served /init response,
// and returns the version it reported when that is admissible.
func (s *Sandbox) readEnvdInitHeaders(ctx context.Context, header http.Header, startType StartType, recordMetrics bool) (string, bool) {
	// Capture the version the running envd reports (X-Envd-Version). This rides
	// on the /init call the resume path already makes — before and after an
	// upgrade — so the upgrade trigger can decide/label/confirm against the live
	// version with no extra round-trip.
	if v := header.Get("X-Envd-Version"); v != "" {
		s.setLiveEnvdVersion(v)
	}
	// The resume-time audit of the frozen cgroup set (X-Envd-Freeze-Audit). envd exports
	// no metrics of its own, so this header is what turns the audit into a fleet-wide
	// number instead of a guest log line nothing joins against.
	if a := header.Get("X-Envd-Freeze-Audit"); a != "" {
		s.recordFreezeAudit(ctx, a)
	}
	// Alongside the version, capture the handover outcome the new envd advertises
	// after a live upgrade (X-Envd-Handover) so the trigger can record it.
	if h := header.Get("X-Envd-Handover"); h != "" {
		var hr EnvdHandoverResult
		if err := json.Unmarshal([]byte(h), &hr); err == nil {
			s.setHandoverResult(&hr)
		}
	}
	// What envd reports it is EFFECTIVELY serving with (X-Envd-Defaults), compared
	// against what we just sent. Absent on an envd that predates the header, in which
	// case there is nothing to compare and nothing is counted.
	if d := header.Get("X-Envd-Defaults"); d != "" {
		s.compareEnvdDefaults(ctx, d)
	}
	// The memory protection configured on envd's cgroup chain (X-Envd-Memory). Read
	// before the init counters so the cohort it derives labels them for this start.
	if m := header.Get(envdMemoryHeader); m != "" {
		s.recordEnvdMemoryProtection(ctx, m, startType, recordMetrics)
	}
	s.recordEnvdMemoryReport(header.Get(envdMemoryHeader))

	return admissibleEnvdVersion(header.Get("X-Envd-Version"))
}

// EnvdEffectiveDefaults is what the running envd reports it is ACTUALLY serving
// with, from the X-Envd-Defaults header on /init. Its JSON tags match envd's
// api.effectiveDefaults so the header unmarshals directly.
//
// Absent from an envd that predates the header, which is the common case during a
// rollout and is not an error. The caller skips the comparison on an empty header
// rather than decoding one, so this type never holds a "no report" state: a zero value
// reaching the comparison with a user sent would report a mismatch, and it must not be
// reachable that way. Counting "envd did not tell us" as "envd disagrees" would make
// the mismatch counter unusable exactly while it is most needed.
type EnvdEffectiveDefaults struct {
	User    string  `json:"user"`
	Workdir *string `json:"workdir,omitempty"`
	// Fallback is true when envd is still on its compiled-in default user, i.e.
	// nothing ever told it who to run as.
	Fallback bool `json:"fallback"`
}

// Bounds on the guest-written X-Envd-Defaults header. envd runs inside a guest the customer
// controls, so every byte here is untrusted input that reaches a retained struct, a span
// attribute and log lines on every /init.
//
// The numbers come from what the two fields can legitimately hold, not from the transport:
// a username (useradd's own limit is 32; glibc LOGIN_NAME_MAX, the loosest bound at which a
// name still resolves, is 256) and an absolute path (PATH_MAX, 4096). 256 + 4096 + ~40 bytes
// of JSON envelope rounds up to 8 KiB, which is also the conventional per-header limit. Go's
// transport default is 10 MiB and covers the whole header block, so it bounds neither.
const (
	// envdDefaultsHeaderMaxBytes is the admissible bound, in BYTES, refused before decoding.
	// This is the one that limits retention: nothing that decodes can exceed it.
	envdDefaultsHeaderMaxBytes = 8 << 10
	// envdDefaultsUserMaxLen and envdDefaultsWorkdirMaxLen are display bounds, in RUNES,
	// applied where a value escapes into a log line or a span attribute. They are not
	// applied before the comparison: shortening one side of an equality would report a
	// header that agreed as a mismatch. Multi-byte input can sit under these and still be
	// refused by the byte cap above, which is the safe direction.
	envdDefaultsUserMaxLen    = 256
	envdDefaultsWorkdirMaxLen = 4096
)

// The source values envdDefaultsApplied reports. Named so the emitted vocabulary is
// greppable from one place and a test can pin it: the metric's own description
// deliberately does not enumerate them, because a list in a description is a claim
// nothing checks.
const (
	// defaultsSourceMetadata: the metadata established what the build sent, and we sent it.
	defaultsSourceMetadata = "metadata"
	// defaultsSourceIndeterminate: the metadata could not establish it (see
	// metadata.Template.EnvdDefaultUser), so nothing was sent and the restored process
	// keeps serving what it holds. A population a rollout needs to size, not an error.
	defaultsSourceIndeterminate = "indeterminate"
	// defaultsSourceInherited: the config handed to this resume already carried a default
	// user, so the derivation did not run and the inherited value was sent. Reachable
	// because ResumeSandbox mutates the config it is given and the checkpoint path hands
	// the same one back for the sandbox's next life — so the value came from the metadata
	// originally, but not on this start. Counted, because the resume still sends a user
	// and the withheld term is still recorded for the live-upgrade gate; kept separate,
	// because it is not evidence that this start's derivation worked.
	defaultsSourceInherited = "inherited"
)

// resolveEnvdDefaultUser decides which default user a resume sends and, in the same
// return, the source it is counted under. One function for both, so what was sent and
// what was reported cannot disagree: two derivations of the same decision are how the
// counter came to describe a different population than the code took.
//
// A configured value wins without consulting the metadata. It is the metadata's own
// value one life earlier — this function's caller writes it back into the config, and
// the checkpoint path hands that config to the next resume — but this start did not
// derive it, so it is not evidence the derivation works.
func resolveEnvdDefaultUser(meta metadata.Template, configured *string) (*string, string) {
	if configured != nil {
		return configured, defaultsSourceInherited
	}

	if user, ok := meta.EnvdDefaultUser(); ok {
		return &user, defaultsSourceMetadata
	}

	return nil, defaultsSourceIndeterminate
}

// recordEnvdDefaults counts where the default user this resume sent came from, and whether a
// recorded workdir had to be withheld.
//
// Split by sandbox type because this path is not only customer starts: a template build
// resumes its own sandbox once per uncached layer and again for each prefetch iteration, and
// those never live-upgrade. Without the split the denominator answers no question.
//
// The withheld count sizes what this fix does NOT repair, as an UPPER BOUND rather than the
// population. Two things make it loose, and the second dominates: a workdir equal to the
// resolved user's home is withheld to no effect, and — for any build below
// templates.TemplateV2ReleaseVersion — finalize sent no workdir at all, so the recorded one
// was never in effect and withholding it loses nothing. Those are precisely the builds the
// metadata cannot identify, so the counter cannot separate them either.
//
// Both labels and the withheld term are passed in rather than derived here, and the metadata
// is deliberately NOT a parameter: the live-upgrade gate reads the same withheld term, and
// this counter is the denominator its decline is read against. Deriving it twice is how the
// two came to disagree — this counted a recorded workdir, the gate counted a recorded workdir
// that was also not re-sent. With no metadata in scope the divergence cannot come back.
func recordEnvdDefaults(ctx context.Context, source string, sbxType sandboxtypes.SandboxType, workdirWithheld bool) {
	attrs := metric.WithAttributes(
		attribute.String("source", source),
		attribute.String("sandbox_type", string(sbxType)),
	)
	envdDefaultsApplied.Add(ctx, 1, attrs)

	if workdirWithheld {
		envdDefaultsWorkdirWithheld.Add(ctx, 1, attrs)
	}
}

// envdDefaultsField names a field the comparison can disagree on. Values become the
// `field` label on envdDefaultsMismatch.
const (
	envdDefaultsFieldUser    = "user"
	envdDefaultsFieldWorkdir = "workdir"
)

// envdDefaultsMismatches reports which fields envd's EFFECTIVE defaults disagree with,
// given what the orchestrator sent. Pure, so the skip rules are testable without a
// metric reader — they are the subtle half:
//
//   - A value we never sent cannot be violated, so an empty `sent` is skipped rather
//     than counted. Otherwise every legacy start would report a mismatch against a
//     value nobody asked for.
//   - "unset" is normalised to empty on BOTH sides. envd omits the workdir when it
//     holds none and the orchestrator sends the empty string for the same state, so
//     comparing the representations rather than the states would fire on every
//     workdir-less template.
func envdDefaultsMismatches(eff EnvdEffectiveDefaults, sentUser, sentWorkdir string) []string {
	var fields []string
	if sentUser != "" && eff.User != sentUser {
		fields = append(fields, envdDefaultsFieldUser)
	}
	if sentWorkdir != "" && utils.DerefOrDefault(eff.Workdir, "") != sentWorkdir {
		fields = append(fields, envdDefaultsFieldWorkdir)
	}

	return fields
}

// decodeEnvdEffectiveDefaults parses the guest-written header and bounds it, so the size
// rules are exercised directly by a test rather than only through a sandbox.
//
// Over the byte cap is refused rather than parsed: a value that long is not a report we can
// trust, so it takes the same path as one that fails to decode. That single byte bound is what
// actually limits retention — everything the header can produce is under it.
//
// It deliberately does NOT shorten the values. compareEnvdDefaults tests them against what the
// host sent, and shortening one side of an equality turns a header that agreed into a reported
// mismatch. Display bounds belong at the points where a value escapes into a log line or a
// span, and that is where envdDefaultsField*MaxLen are applied.
func decodeEnvdEffectiveDefaults(header string) (EnvdEffectiveDefaults, error) {
	return decodeEnvdHeader[EnvdEffectiveDefaults](header, envdDefaultsHeaderMaxBytes)
}

// decodeEnvdHeader decodes one guest-written JSON header into T, refusing anything over
// maxBytes before parsing it. A header envd sets is input from a guest the customer
// controls, so the byte bound is what limits what one can push through the decoder, and
// the shape of T does the rest: a field the guest omits is its zero value, a field this
// orchestrator does not know is ignored. X-Envd-Defaults and X-Envd-Memory decode through
// it; the older headers keep their own paths.
func decodeEnvdHeader[T any](header string, maxBytes int) (T, error) {
	var zero T
	if len(header) > maxBytes {
		return zero, fmt.Errorf("header is %d bytes, over the %d-byte cap", len(header), maxBytes)
	}

	var v T
	if err := json.Unmarshal([]byte(header), &v); err != nil {
		return zero, err
	}

	return v, nil
}

// effectiveUserForDisplay and effectiveWorkdirForDisplay bound a guest-written value on its way
// into a log line or a span attribute. Separate from the decode cap because they serve a
// different purpose: the byte cap decides what is admissible, these decide what is printable.
func (eff EnvdEffectiveDefaults) effectiveUserForDisplay() string {
	return utils.Truncate(eff.User, envdDefaultsUserMaxLen)
}

func (eff EnvdEffectiveDefaults) effectiveWorkdirForDisplay() string {
	return utils.Truncate(utils.DerefOrDefault(eff.Workdir, ""), envdDefaultsWorkdirMaxLen)
}

// compareEnvdDefaults checks what envd reports as effective against what we sent, and
// counts any divergence per field.
//
// This is the signal whose absence made the identity loss invisible: the orchestrator
// could see what it SENT but never what the guest ended up with, and every RPC returned
// 200 either way. A non-zero count here means a sandbox is running requests as somebody
// other than its template's user.
//
// The header is written by envd, which runs inside a guest the customer controls, so it
// is untrusted input. It reaches log fields, a span attribute, the retained struct this
// function stores, and the `field` label — and `field` is ours, not the guest's, so a
// hostile value cannot inflate label cardinality. The two string fields are bounded in
// bytes before they decode and in runes wherever they escape (see the display helpers);
// the retained copy is deliberately whole, so the comparison reads what envd reported.
func (s *Sandbox) compareEnvdDefaults(ctx context.Context, header string) {
	eff, err := decodeEnvdEffectiveDefaults(header)
	if err != nil {
		s.log().Warn(ctx, "could not decode the envd effective-defaults header",
			zap.Error(err),
		)

		return
	}

	// Retain it before comparing: the live-upgrade gate reads this to tell an envd that
	// can carry the exec context itself from one that cannot.
	s.envdReportedDefaults.Store(&eff)

	sentUser := utils.DerefOrDefault(s.Config.Envd.DefaultUser, "")
	sentWorkdir := utils.DerefOrDefault(s.Config.Envd.DefaultWorkdir, "")

	for _, field := range envdDefaultsMismatches(eff, sentUser, sentWorkdir) {
		envdDefaultsMismatch.Add(ctx, 1, metric.WithAttributes(attribute.String("field", field)))
		s.log().Error(ctx, "envd is serving different defaults than the ones sent",
			logger.WithEnvdVersion(s.Config.Envd.Version),
			zap.String("field", field),
			zap.String("sent_user", sentUser),
			zap.String("effective_user", eff.effectiveUserForDisplay()),
			zap.String("sent_workdir", sentWorkdir),
			zap.String("effective_workdir", eff.effectiveWorkdirForDisplay()),
			zap.Bool("envd_on_builtin_fallback", eff.Fallback),
		)
	}

	// The realized loss, and the only signal that can see one. A mismatch on the user is
	// close to unfireable by construction: SetData stores exactly what /init carried and
	// reportEffectiveDefaults reads that same field back, so the two agree whenever
	// anything was sent. What a sandbox actually losing its identity looks like is envd
	// reporting it was never told at all.
	//
	// Labelled by whether we sent a user, because the two cases mean opposite things:
	// not sent is the indeterminate population realizing its loss, which is expected and
	// worth sizing; sent is a defect, since a delivered user must never read back as
	// never-told.
	//
	// Skipped for a resume whose start does not describe a customer start, the same rule
	// recordEnvdDefaults follows: this runs on every /init, and the prefetch harvest resumes
	// every memory pause, so counting throwaways here while applied excludes them would put
	// roughly twice the samples in this counter for one underlying population. The mismatch
	// loop above is deliberately NOT skipped — it reports a defect rather than sizing a
	// population, and a defect on a throwaway is still a defect.
	if eff.Fallback && !s.skipStartupMetrics {
		// Split by sandbox type for the same reason recordEnvdDefaults is, and more
		// strongly: this runs on every /init, creates included, and the build tree starts
		// sandboxes with no default user in their config at all — so without the split
		// sent="false" tracks build volume rather than the population at risk. Build
		// sandboxes also run the host envd, so they emit this header from the first day of
		// the rollout, before any customer template carries one.
		envdDefaultsBuiltinFallback.Add(ctx, 1, metric.WithAttributes(
			attribute.Bool("sent", sentUser != ""),
			attribute.String("sandbox_type", string(s.Runtime.SandboxType))))
		if sentUser != "" {
			s.log().Error(ctx, "envd reports it was never told a default user, but one was sent",
				logger.WithEnvdVersion(s.Config.Envd.Version),
				zap.String("sent", sentUser),
				zap.String("effective", eff.effectiveUserForDisplay()),
			)
		}
	}

	if span := trace.SpanFromContext(ctx); span.IsRecording() {
		span.SetAttributes(
			attribute.String("envd.defaults.effective_user", eff.effectiveUserForDisplay()),
			attribute.Bool("envd.defaults.builtin_fallback", eff.Fallback),
		)
	}
}
