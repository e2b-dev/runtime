package evictor

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldlog"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/e2b-dev/infra/packages/api/internal/pause"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func TestEvictSandbox_ReasonByAction(t *testing.T) {
	t.Parallel()

	// Filesystem-only cases carry an FC release that qualifies for the
	// feature (e2b >= 0.2.0); runOn overrides it to pin the degrade.
	// Offline flags client: resolution falls back to the built-in
	// FirecrackerVersionMap, so each declared version resolves within its
	// own line — exactly the degrade semantics under test.
	flags, err := featureflags.NewClientWithLogLevel("", "", "", ldlog.Error)
	require.NoError(t, err)

	counter, err := telemetry.GetCounter(noop.NewMeterProvider().Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator/evictor"), telemetry.ApiEvictorFsOnlyAutoPause)
	require.NoError(t, err)

	runOn := func(state sandbox.State, autoPause, autoPauseFilesystemOnly bool, fcVersion string) sandbox.RemoveOpts {
		var got sandbox.RemoveOpts
		called := false
		e := &Evictor{
			featureFlags:           flags,
			fsOnlyAutoPauseCounter: counter,
			degradedCounter:        counter,
			removeSandbox: func(
				_ context.Context,
				_ uuid.UUID,
				_ string,
				opts sandbox.RemoveOpts,
			) error {
				got = opts
				called = true

				return nil
			},
		}

		e.evictSandbox(t.Context(), sandbox.Sandbox{
			SandboxID:               "sbx",
			TeamID:                  uuid.New(),
			ExecutionID:             "exec-1",
			State:                   state,
			AutoPause:               autoPause,
			AutoPauseFilesystemOnly: autoPauseFilesystemOnly,
			FirecrackerVersion:      fcVersion,
			EndTime:                 time.Now(),
		}, causeTimeout)

		require.True(t, called)

		return got
	}
	run := func(autoPause, autoPauseFilesystemOnly bool) sandbox.RemoveOpts {
		return runOn(sandbox.StateRunning, autoPause, autoPauseFilesystemOnly, "v1.14-0.2.0")
	}

	t.Run("kill carries timeout reason", func(t *testing.T) {
		t.Parallel()

		got := run(false, false)

		assert.Equal(t, sandbox.StateActionKill, got.Action)
		assert.True(t, got.Eviction)
		assert.Equal(t, sandbox.KillReasonTimeout, got.Reason)
	})

	t.Run("removal is pinned to the scanned execution", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, "exec-1", run(false, false).ExpectExecutionID)
		assert.Equal(t, "exec-1", run(true, false).ExpectExecutionID)
	})

	t.Run("kill ignores the auto-pause snapshot kind", func(t *testing.T) {
		t.Parallel()

		// AutoPauseFilesystemOnly is meaningless without AutoPause; a kill must
		// never carry it.
		got := run(false, true)

		assert.Equal(t, sandbox.StateActionKill, got.Action)
		assert.False(t, got.FilesystemOnly)
	})

	t.Run("auto-pause carries no kill reason", func(t *testing.T) {
		t.Parallel()

		got := run(true, false)

		assert.Equal(t, sandbox.StateActionPause, got.Action)
		assert.Empty(t, got.Reason)
	})

	t.Run("memory auto-pause is not filesystem-only", func(t *testing.T) {
		t.Parallel()

		got := run(true, false)

		assert.Equal(t, sandbox.StateActionPause, got.Action)
		assert.False(t, got.FilesystemOnly)
	})

	t.Run("the sweep's pause requires a healthy guest, a kill does not", func(t *testing.T) {
		t.Parallel()

		assert.True(t, run(true, false).RequireEnvdHealthy, "a memory auto-pause is strict until the grace has run")
		assert.True(t, run(true, true).RequireEnvdHealthy)
		assert.False(t, run(false, false).RequireEnvdHealthy)
	})

	t.Run("filesystem-only auto-pause requests a filesystem-only snapshot", func(t *testing.T) {
		t.Parallel()

		got := run(true, true)

		assert.Equal(t, sandbox.StateActionPause, got.Action)
		assert.True(t, got.FilesystemOnly)
	})

	// No version gate: the fs-only policy is honored on every FC version,
	// legacy and unparsable included — producing a filesystem-only snapshot
	// needs no version-gated capability.
	t.Run("filesystem-only auto-pause is honored on a legacy release", func(t *testing.T) {
		t.Parallel()

		got := runOn(sandbox.StateRunning, true, true, "v1.14.1_431f1fc")

		assert.Equal(t, sandbox.StateActionPause, got.Action)
		assert.True(t, got.FilesystemOnly)
	})

	t.Run("filesystem-only auto-pause is honored on an unparsable version", func(t *testing.T) {
		t.Parallel()

		got := runOn(sandbox.StateRunning, true, true, "")

		assert.Equal(t, sandbox.StateActionPause, got.Action)
		assert.True(t, got.FilesystemOnly)
	})

	t.Run("auto-pause leftover in killing is killed not paused", func(t *testing.T) {
		t.Parallel()

		got := runOn(sandbox.StateKilling, true, true, "v1.14-0.2.0")

		assert.Equal(t, sandbox.StateActionKill, got.Action)
		assert.True(t, got.Eviction)
		assert.Equal(t, sandbox.KillReasonTimeout, got.Reason)
		assert.False(t, got.FilesystemOnly)
	})

	t.Run("auto-pause leftover that can still pause is paused", func(t *testing.T) {
		t.Parallel()

		for _, state := range []sandbox.State{sandbox.StatePausing, sandbox.StateSnapshotting} {
			t.Run(string(state), func(t *testing.T) {
				t.Parallel()

				got := runOn(state, true, true, "v1.14-0.2.0")

				assert.Equal(t, sandbox.StateActionPause, got.Action)
				assert.True(t, got.FilesystemOnly)
			})
		}
	})
}

func TestCanTake(t *testing.T) {
	t.Parallel()

	assert.True(t, canTake(sandbox.StateRunning, sandbox.StateActionPause))
	assert.True(t, canTake(sandbox.StatePausing, sandbox.StateActionPause))
	assert.True(t, canTake(sandbox.StateSnapshotting, sandbox.StateActionPause))
	assert.False(t, canTake(sandbox.StateKilling, sandbox.StateActionPause))
	assert.True(t, canTake(sandbox.StateKilling, sandbox.StateActionKill))
}

func TestIsStaleDecision(t *testing.T) {
	t.Parallel()

	t.Run("state moved since the scan", func(t *testing.T) {
		t.Parallel()

		err := &sandbox.InvalidStateTransitionError{
			CurrentState: sandbox.StateKilling,
			TargetState:  sandbox.StatePausing,
		}
		assert.True(t, isStaleDecision(err, sandbox.StateRunning))
		assert.True(t, isKnownEvictionError(err, sandbox.StateRunning))
	})

	t.Run("refusal from the scanned state stays a failure", func(t *testing.T) {
		t.Parallel()

		// An unknown state is refused from the same state it was scanned in.
		// Nothing moved; the record is broken.
		err := &sandbox.InvalidStateTransitionError{
			CurrentState: "",
			TargetState:  sandbox.StateKilling,
		}
		assert.False(t, isStaleDecision(err, ""))
		assert.False(t, isKnownEvictionError(err, ""))
	})

	t.Run("other errors are not stale decisions", func(t *testing.T) {
		t.Parallel()

		assert.False(t, isStaleDecision(sandbox.ErrNotFound, sandbox.StateRunning))
	})
}

func TestIsGone(t *testing.T) {
	t.Parallel()

	assert.True(t, isGone(sandbox.ErrNotFound))
	assert.True(t, isGone(sandbox.ErrExecutionMismatch))
	assert.True(t, isKnownEvictionError(sandbox.ErrExecutionMismatch, sandbox.StateRunning))
	assert.False(t, isGone(sandbox.ErrEvictionNotNeeded))
}

// Every error that leaves the sandbox running for a later sweep is a skip
// with its own reason; only a genuine failure logs as one. A draining
// replica's refusal reaches the sweep wrapped, and must not read as a
// failure on every tick of the shutdown.
func TestPauseSkipReason(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		err  error
		want pause.SkipReason
		skip bool
	}{
		"node refused":       {err: fmt.Errorf("failed to auto pause sandbox: %w", sandbox.PauseQueueExhaustedError{}), want: pause.SkipReasonAdmissionRefused, skip: true},
		"checkpoint running": {err: fmt.Errorf("failed to auto pause sandbox: %w", sandbox.PauseRefusedCheckpointInProgressError{}), want: pause.SkipReasonCheckpointInProgress, skip: true},
		"envd unresponsive":  {err: fmt.Errorf("failed to auto pause sandbox: %w", sandbox.PauseRefusedEnvdUnresponsiveError{}), want: pause.SkipReasonEnvdUnresponsive, skip: true},
		"disk writes lost":   {err: fmt.Errorf("failed to auto pause sandbox: %w", sandbox.PauseRefusedDiskWritesLostError{}), want: pause.SkipReasonDiskWritesLost, skip: true},
		"replica draining":   {err: fmt.Errorf("remove: %w", sandbox.ErrDraining), want: pause.SkipReasonDraining, skip: true},
		"eviction in flight": {err: sandbox.ErrEvictionInProgress, want: pause.SkipReasonNotEvictable, skip: true},
		"sandbox held":       {err: fmt.Errorf("sandbox %q: %w", "s", sandbox.ErrLifecycleHeld), want: pause.SkipReasonLifecycleHeld, skip: true},
		"lock lost":          {err: fmt.Errorf("sandbox %q: %w", "s", sandbox.ErrLockLost), want: pause.SkipReasonStateChanged, skip: true},
		"sandbox gone":       {err: sandbox.ErrNotFound, want: pause.SkipReasonNotFound, skip: true},
		"state moved":        {err: &sandbox.InvalidStateTransitionError{CurrentState: sandbox.StateKilling, TargetState: sandbox.StatePausing}, want: pause.SkipReasonStateChanged, skip: true},
		"real failure":       {err: errors.New("node exploded")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, ok := pauseSkipReason(tc.err, sandbox.StateRunning)
			assert.Equal(t, tc.skip, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

// With no retry budget a node's refusal degrades on the spot: the very next
// request asks for a filesystem-only snapshot, which the node cannot refuse
// for a pending memory parent, and the degrade is counted once it lands.
// A record's retry window keeps every replica's sweep off a held sandbox.
func TestRefusalHeld(t *testing.T) {
	t.Parallel()

	now := time.Now()
	sbx := sandbox.Sandbox{SandboxID: "sbx-held"}
	assert.False(t, refusalHeld(sbx, now), "a record with no retry window is swept")
	sbx.RefusedUntil = now.Add(10 * time.Second)
	assert.True(t, refusalHeld(sbx, now), "inside the window the sweep skips it")
	assert.True(t, refusalHeld(sbx, now.Add(10*time.Second-time.Millisecond)))
	assert.False(t, refusalHeld(sbx, now.Add(10*time.Second)), "at the window's end the sweep retries")
	sbx.DiskRefusedUntil = now.Add(time.Hour)
	assert.True(t, refusalHeld(sbx, now.Add(10*time.Second)), "a disk that lost writes keeps its own, longer window")
	assert.False(t, refusalHeld(sbx, now.Add(time.Hour)))
}

// The degrade is decided only on a refusal in the same sweep, against the
// budget counted from the first refusal of the current episode; the envd
// bypass likewise, against its own grace.
func TestEvictSandbox_DegradeDecision(t *testing.T) {
	t.Parallel()

	refusal := fmt.Errorf("failed to auto pause sandbox: %w", sandbox.PauseQueueExhaustedError{})
	hung := fmt.Errorf("failed to auto pause sandbox: %w", sandbox.PauseRefusedEnvdUnresponsiveError{})
	poweredOff := fmt.Errorf("failed to auto pause sandbox: %w", sandbox.PauseRefusedGuestPoweredOffError{})

	// request is what one removeSandbox call asked the node for: the kind,
	// whether a hung guest must refuse it (strict), and for a kill its reason.
	type request struct {
		fsOnly bool
		strict bool
		kill   sandbox.KillReason
	}
	memory := request{strict: true}
	fsOnly := request{fsOnly: true, strict: true}
	bypassed := request{}
	killed := request{kill: sandbox.KillReasonTimeout}

	// run sweeps one auto-pause sandbox; memoryErr is the node's answer to the
	// strict memory pause, fsOnlyErr to a filesystem-only one, bypassErr to a
	// memory pause not requiring a healthy guest. refusedFor is how long ago the
	// node's current episode's first refusal was stamped (zero: never),
	// envdRefusedFor the same for the guest agent's own episode, stale moves
	// the stamped retry window hours into the past, and noExecution scans a
	// record that names no execution to pin the removal to.
	type sweep struct {
		budgetMs        *int
		graceMs         *int
		killMs          *int
		refusedFor      time.Duration
		envdRefusedFor  time.Duration
		stale           bool
		noExecution     bool
		memoryErr       error
		fsOnlyErr       error
		bypassErr       error
		fsOnlyAutoPause bool
		// reread is what the store answers after the refusal, by default the
		// scanned record.
		reread func(scanned sandbox.Sandbox) (sandbox.Sandbox, error)
	}
	run := func(t *testing.T, sw sweep) ([]request, map[string]int64) {
		t.Helper()

		reader := sdkmetric.NewManualReader()
		meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("github.com/e2b-dev/infra/packages/api/internal/orchestrator/evictor")
		fsOnlyCounter, err := telemetry.GetCounter(meter, telemetry.ApiEvictorFsOnlyAutoPause)
		require.NoError(t, err)
		degraded, err := telemetry.GetCounter(meter, telemetry.ApiEvictorAutoPauseDegraded)
		require.NoError(t, err)

		var flags *featureflags.Client
		if sw.budgetMs == nil && sw.graceMs == nil && sw.killMs == nil {
			flags, err = featureflags.NewClientWithLogLevel("", "", "", ldlog.Error)
		} else {
			td := ldtestdata.DataSource()
			if sw.budgetMs != nil {
				td.Update(td.Flag(featureflags.AutoPauseOverstayBudgetMs.Key()).ValueForAll(ldvalue.Int(*sw.budgetMs)))
			}
			if sw.graceMs != nil {
				td.Update(td.Flag(featureflags.AutoPauseEnvdGraceMs.Key()).ValueForAll(ldvalue.Int(*sw.graceMs)))
			}
			if sw.killMs != nil {
				td.Update(td.Flag(featureflags.AutoPauseFilesystemOnlyEnvdKillMs.Key()).ValueForAll(ldvalue.Int(*sw.killMs)))
			}
			flags, err = featureflags.NewClientWithDatasource(td)
		}
		require.NoError(t, err)
		t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

		var requests []request
		e := &Evictor{
			featureFlags:           flags,
			fsOnlyAutoPauseCounter: fsOnlyCounter,
			degradedCounter:        degraded,
			removeSandbox: func(_ context.Context, _ uuid.UUID, _ string, opts sandbox.RemoveOpts) error {
				if opts.Action == sandbox.StateActionKill {
					requests = append(requests, request{kill: opts.Reason})

					return nil
				}
				requests = append(requests, request{fsOnly: opts.FilesystemOnly, strict: opts.RequireEnvdHealthy})
				switch {
				case opts.FilesystemOnly:
					return sw.fsOnlyErr
				case !opts.RequireEnvdHealthy:
					return sw.bypassErr
				default:
					return sw.memoryErr
				}
			},
		}
		now := time.Now()
		sbx := sandbox.Sandbox{State: sandbox.StateRunning, SandboxID: "sbx", TeamID: uuid.New(), ExecutionID: "exec-1", AutoPause: true, EndTime: now.Add(-time.Hour)}
		if sw.noExecution {
			sbx.ExecutionID = ""
		}
		sbx.AutoPauseFilesystemOnly = sw.fsOnlyAutoPause
		if sw.refusedFor > 0 {
			sbx.RefusedSince = now.Add(-sw.refusedFor)
			sbx.RefusedUntil = sbx.RefusedSince.Add(10 * time.Second)
		}
		if sw.envdRefusedFor > 0 {
			sbx.EnvdRefusedSince = now.Add(-sw.envdRefusedFor)
			// Every refusal renews the window, so a long episode's has just ended.
			sbx.EnvdRefusedUntil = sbx.EnvdRefusedSince.Add(10 * time.Second)
			if sbx.EnvdRefusedUntil.Before(now) {
				sbx.EnvdRefusedUntil = now
			}
			sbx.RefusedUntil = sbx.EnvdRefusedUntil
		}
		if sw.stale {
			if sw.refusedFor > 0 {
				sbx.RefusedSince = now.Add(-3 * time.Hour)
			}
			if sw.envdRefusedFor > 0 {
				sbx.EnvdRefusedSince = now.Add(-3 * time.Hour)
				sbx.EnvdRefusedUntil = now.Add(-3*time.Hour + 10*time.Second)
			}
			sbx.RefusedUntil = now.Add(-3*time.Hour + 10*time.Second)
		}
		e.getSandbox = func(context.Context, uuid.UUID, string) (sandbox.Sandbox, error) {
			if sw.reread != nil {
				return sw.reread(sbx)
			}

			return sbx, nil
		}
		e.evictSandbox(t.Context(), sbx, causeTimeout)

		return requests, counterByCause(t, reader, telemetry.ApiEvictorAutoPauseDegraded)
	}
	ms := func(v int) *int { return &v }

	t.Run("zero budget: the first refusal degrades in the same sweep", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(0), memoryErr: refusal})

		assert.Equal(t, []request{memory, fsOnly}, requests)
		assert.Equal(t, map[string]int64{"admission_refused": 1}, degraded)
	})

	t.Run("zero budget: a checkpoint in flight never degrades", func(t *testing.T) {
		t.Parallel()

		held := fmt.Errorf("failed to auto pause sandbox: %w", sandbox.PauseRefusedCheckpointInProgressError{})
		requests, degraded := run(t, sweep{budgetMs: ms(0), graceMs: ms(0), memoryErr: held})

		assert.Equal(t, []request{memory}, requests, "the next sweep retries the same memory pause")
		assert.Empty(t, degraded)
	})

	t.Run("a disk that lost writes is asked for the same pause, never degraded, bypassed or killed", func(t *testing.T) {
		t.Parallel()

		lost := fmt.Errorf("failed to auto pause sandbox: %w", sandbox.PauseRefusedDiskWritesLostError{})
		for _, sw := range []sweep{
			{},
			{budgetMs: ms(0), graceMs: ms(0), killMs: ms(0)},
			{refusedFor: 25 * time.Hour, envdRefusedFor: 25 * time.Hour},
			{budgetMs: ms(1000), graceMs: ms(1000), killMs: ms(1000), refusedFor: 25 * time.Hour, envdRefusedFor: 25 * time.Hour},
		} {
			sw.memoryErr, sw.fsOnlyErr, sw.bypassErr = lost, lost, lost
			requests, degraded := run(t, sw)
			assert.Equal(t, []request{memory}, requests)
			assert.Equal(t, map[string]int64{"disk_writes_lost": 1}, degraded)

			sw.fsOnlyAutoPause = true
			requests, degraded = run(t, sw)
			assert.Equal(t, []request{fsOnly}, requests)
			assert.Equal(t, map[string]int64{"disk_writes_lost": 1}, degraded)
		}
	})

	t.Run("a filesystem-only sweep past the kill limit decides the kill on the stored record", func(t *testing.T) {
		t.Parallel()

		for name, reread := range map[string]func(sandbox.Sandbox) (sandbox.Sandbox, error){
			"a capture since the scan ended the episode": func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
				s.EnvdRefusedSince, s.EnvdRefusedUntil = time.Now(), time.Now().Add(10*time.Second)

				return s, nil
			},
			"the disk lost writes since the scan": func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
				s.DiskRefusedSince = time.Now()

				return s, nil
			},
			"another execution": func(s sandbox.Sandbox) (sandbox.Sandbox, error) {
				s.ExecutionID = "exec-2"

				return s, nil
			},
			"no answer from the store": func(sandbox.Sandbox) (sandbox.Sandbox, error) {
				return sandbox.Sandbox{}, errors.New("store unavailable")
			},
		} {
			requests, degraded := run(t, sweep{graceMs: ms(1000), killMs: ms(1000), envdRefusedFor: time.Hour, fsOnlyAutoPause: true, fsOnlyErr: hung, reread: reread})
			assert.Equal(t, []request{fsOnly}, requests, name)
			assert.Empty(t, degraded, name)
		}
	})

	t.Run("zero budget: an unresponsive guest never degrades to filesystem-only", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(0), graceMs: ms(-1), memoryErr: hung})

		assert.Equal(t, []request{memory}, requests, "the next sweep retries the same memory pause")
		assert.Empty(t, degraded)
	})

	t.Run("positive budget: a refusal inside it is retried later", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(60000), refusedFor: 5 * time.Second, memoryErr: refusal})

		assert.Equal(t, []request{memory}, requests, "the only request this sweep was the memory pause")
		assert.Empty(t, degraded)
	})

	t.Run("positive budget: a refusal past it degrades in the same sweep", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(1000), refusedFor: 5 * time.Second, memoryErr: refusal})

		assert.Equal(t, []request{memory, fsOnly}, requests)
		assert.Equal(t, map[string]int64{"overstay_budget": 1}, degraded)
	})

	t.Run("a stale stamp from an old episode does not count against a fresh refusal", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(1000), refusedFor: 5 * time.Second, stale: true, memoryErr: refusal})

		assert.Equal(t, []request{memory}, requests, "a new episode starts now, so the budget has not run out")
		assert.Empty(t, degraded)
	})

	t.Run("a stale stamp and no refusal this sweep degrades nothing", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(1000), refusedFor: 5 * time.Second, stale: true})

		assert.Equal(t, []request{memory}, requests, "the node took the memory snapshot")
		assert.Empty(t, degraded)
	})

	t.Run("an exhausted budget and no refusal this sweep degrades nothing", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(1000), refusedFor: 5 * time.Second})

		assert.Equal(t, []request{memory}, requests)
		assert.Empty(t, degraded)
	})

	t.Run("negative budget never degrades", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(-1), refusedFor: 3 * time.Hour, memoryErr: refusal})

		assert.Equal(t, []request{memory}, requests)
		assert.Empty(t, degraded)
	})

	t.Run("the default budget degrades nothing without a refusal", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{})

		assert.Equal(t, []request{memory}, requests)
		assert.Empty(t, degraded)
	})

	t.Run("the default budget retries a fresh refusal", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{memoryErr: refusal})

		assert.Equal(t, []request{memory}, requests)
		assert.Empty(t, degraded)
	})

	t.Run("a degraded pause that fails is requested but not counted", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(0), memoryErr: refusal, fsOnlyErr: errors.New("node unreachable")})

		assert.Equal(t, []request{memory, fsOnly}, requests)
		assert.Empty(t, degraded, "nothing landed, so nothing is counted")
	})

	t.Run("negative grace: an unresponsive guest is retried every sweep", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(-1), envdRefusedFor: 3 * time.Hour, memoryErr: hung})

		assert.Equal(t, []request{memory}, requests, "every sweep's pause stays strict")
		assert.Empty(t, degraded)
	})

	t.Run("zero grace: the first envd refusal is retried non-strict in the same sweep", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(0), memoryErr: hung})

		assert.Equal(t, []request{memory, bypassed}, requests)
		assert.Equal(t, map[string]int64{"envd_grace": 1}, degraded)
	})

	t.Run("positive grace: an envd refusal inside it is retried later", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(60000), envdRefusedFor: 5 * time.Second, memoryErr: hung})

		assert.Equal(t, []request{memory}, requests, "the only request this sweep was the probed memory pause")
		assert.Empty(t, degraded)
	})

	t.Run("positive grace: an envd refusal past it is retried non-strict in the same sweep", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(1000), envdRefusedFor: 5 * time.Second, memoryErr: hung})

		assert.Equal(t, []request{memory, bypassed}, requests)
		assert.Equal(t, map[string]int64{"envd_grace": 1}, degraded)
	})

	t.Run("filesystem-only auto-pause: an envd refusal inside the grace is retried later", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(60000), envdRefusedFor: 5 * time.Second, fsOnlyAutoPause: true, fsOnlyErr: hung})

		assert.Equal(t, []request{fsOnly}, requests, "the only request this sweep was the probed filesystem-only pause")
		assert.Empty(t, degraded)
	})

	t.Run("filesystem-only auto-pause: an envd refusal inside the kill limit keeps the sandbox running", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(1000), killMs: ms(60000), envdRefusedFor: 5 * time.Second, fsOnlyAutoPause: true, fsOnlyErr: hung})

		assert.Equal(t, []request{fsOnly}, requests, "a filesystem-only capture of a hung guest cannot quiesce the rootfs; no unprobed retry, and never a memory capture the customer did not ask for")
		assert.Equal(t, map[string]int64{"envd_grace_fs_only": 1}, degraded)
	})

	t.Run("a powered-off guest is paused again at once, with no envd bypass", func(t *testing.T) {
		t.Parallel()

		for _, sw := range []sweep{
			{graceMs: ms(60000), envdRefusedFor: 5 * time.Second, memoryErr: poweredOff},
			{graceMs: ms(1000), envdRefusedFor: 5 * time.Second, memoryErr: poweredOff},
		} {
			requests, degraded := run(t, sw)
			assert.Equal(t, []request{memory, memory}, requests, "the node captures the held disk on the retry")
			assert.Empty(t, degraded)
		}

		requests, degraded := run(t, sweep{graceMs: ms(1000), envdRefusedFor: 5 * time.Second, fsOnlyAutoPause: true, fsOnlyErr: poweredOff})
		assert.Equal(t, []request{fsOnly, fsOnly}, requests)
		assert.Empty(t, degraded)
	})

	t.Run("filesystem-only auto-pause: a guest powered off past the kill limit is not killed", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{envdRefusedFor: 25 * time.Hour, fsOnlyAutoPause: true, fsOnlyErr: poweredOff})

		assert.Equal(t, []request{fsOnly, fsOnly}, requests, "paused again for the held disk, never killed")
		assert.Empty(t, degraded)
	})

	t.Run("filesystem-only auto-pause: an envd refusal past the kill limit kills the sandbox", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{envdRefusedFor: 25 * time.Hour, fsOnlyAutoPause: true, fsOnlyErr: hung})

		assert.Equal(t, []request{fsOnly, killed}, requests)
		assert.Equal(t, map[string]int64{"envd_fs_only_kill": 1}, degraded)
	})

	t.Run("filesystem-only auto-pause: a kill limit below the grace kills at the grace", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(60000), killMs: ms(0), envdRefusedFor: 5 * time.Second, fsOnlyAutoPause: true, fsOnlyErr: hung})
		assert.Equal(t, []request{fsOnly}, requests)
		assert.Empty(t, degraded)

		requests, degraded = run(t, sweep{graceMs: ms(1000), killMs: ms(0), envdRefusedFor: 5 * time.Second, fsOnlyAutoPause: true, fsOnlyErr: hung})
		assert.Equal(t, []request{fsOnly, killed}, requests)
		assert.Equal(t, map[string]int64{"envd_fs_only_kill": 1}, degraded)
	})

	t.Run("filesystem-only auto-pause: a negative kill limit never kills", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{killMs: ms(-1), envdRefusedFor: 25 * time.Hour, fsOnlyAutoPause: true, fsOnlyErr: hung})

		assert.Equal(t, []request{fsOnly}, requests)
		assert.Equal(t, map[string]int64{"envd_grace_fs_only": 1}, degraded)
	})

	t.Run("filesystem-only auto-pause: a record without an execution ID is not killed", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{envdRefusedFor: 25 * time.Hour, noExecution: true, fsOnlyAutoPause: true, fsOnlyErr: hung})

		assert.Equal(t, []request{fsOnly}, requests)
		assert.Equal(t, map[string]int64{"envd_grace_withheld": 1}, degraded)
	})

	t.Run("a stale envd episode is a fresh one for the grace", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(1000), envdRefusedFor: 5 * time.Second, stale: true, memoryErr: hung})

		assert.Equal(t, []request{memory}, requests, "the grace counts from this refusal, not a stamp hours old")
		assert.Empty(t, degraded)
	})

	t.Run("the node's episode and the guest agent's are measured apart", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(1000), refusedFor: 5 * time.Second, memoryErr: hung})
		assert.Equal(t, []request{memory}, requests, "a live node episode past the grace does not shorten it: the guest agent's own episode starts now")
		assert.Empty(t, degraded)

		requests, degraded = run(t, sweep{budgetMs: ms(1000), envdRefusedFor: 5 * time.Second, memoryErr: refusal})
		assert.Equal(t, []request{memory}, requests, "a live envd episode past the budget does not shorten it: the node's own episode starts now")
		assert.Empty(t, degraded)
	})

	t.Run("past the grace, a record with no execution id withholds the bypass", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(1000), envdRefusedFor: 5 * time.Second, noExecution: true, memoryErr: hung})

		assert.Equal(t, []request{memory}, requests, "the sandbox stays for the next sweep")
		assert.Equal(t, map[string]int64{"envd_grace_withheld": 1}, degraded)
	})

	t.Run("past the grace and the budget, an envd refusal is retried non-strict and still never filesystem-only", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{budgetMs: ms(0), graceMs: ms(0), memoryErr: hung})

		assert.Equal(t, []request{memory, bypassed}, requests)
		assert.Equal(t, map[string]int64{"envd_grace": 1}, degraded)
	})

	t.Run("the default grace retries a fresh envd refusal", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{memoryErr: hung})

		assert.Equal(t, []request{memory}, requests)
		assert.Empty(t, degraded)
	})

	t.Run("a bypassed pause that fails is requested and counted", func(t *testing.T) {
		t.Parallel()

		requests, degraded := run(t, sweep{graceMs: ms(0), memoryErr: hung, bypassErr: errors.New("node unreachable")})

		assert.Equal(t, []request{memory, bypassed}, requests)
		assert.Equal(t, map[string]int64{"envd_grace": 1}, degraded, "the non-strict pause was asked for; its failure is a pause failure")
	})
}

// counterByCause returns the counter's datapoints keyed by their cause attribute.
func counterByCause(t *testing.T, reader *sdkmetric.ManualReader, name telemetry.CounterType) map[string]int64 {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != string(name) {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				cause, _ := dp.Attributes.Value("cause")
				out[cause.Emit()] += dp.Value
			}
		}
	}

	return out
}
