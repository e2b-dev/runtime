package redis

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"

	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

func TestClassifyExpiredMember(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)
	teamID := uuid.New()
	execID := uuid.NewString()
	ref := memberRef{
		key:         globalExpirationSet,
		member:      expirationMember(teamID.String(), "sbx-1", execID),
		teamID:      teamID.String(),
		sandboxID:   "sbx-1",
		executionID: execID,
	}

	cases := []struct {
		name   string
		absent bool
		record *sandboxtypes.Sandbox
		want   expiredMemberDecision
	}{
		{
			name:   "missing execution is swept as orphan",
			absent: true,
			want:   expiredMemberDecision{action: expiredActionSweepOrphan},
		},
		{
			name: "skipped undecodable record is deferred",
			want: expiredMemberDecision{action: expiredActionDefer, nextAt: now.Add(transitionRecheckDelay)},
		},
		{
			name: "replaced execution is swept as dead execution",
			record: &sandboxtypes.Sandbox{
				SandboxID:   "sbx-1",
				TeamID:      teamID,
				ExecutionID: uuid.NewString(),
				EndTime:     now.Add(-time.Minute),
				State:       sandboxtypes.StateRunning,
			},
			want: expiredMemberDecision{action: expiredActionSweepDeadExecution},
		},
		{
			name: "rescheduled EndTime in future is rescored",
			record: &sandboxtypes.Sandbox{
				SandboxID:   "sbx-1",
				TeamID:      teamID,
				ExecutionID: execID,
				EndTime:     now.Add(5 * time.Minute),
				State:       sandboxtypes.StateRunning,
			},
			want: expiredMemberDecision{action: expiredActionRescore, nextAt: now.Add(5 * time.Minute)},
		},
		{
			name: "held expired sandbox is deferred",
			record: &sandboxtypes.Sandbox{
				SandboxID:          "sbx-1",
				TeamID:             teamID,
				ExecutionID:        execID,
				EndTime:            now.Add(-time.Minute),
				State:              sandboxtypes.StateRunning,
				LifecycleHold:      "op-1",
				LifecycleHoldUntil: now.Add(time.Minute).UnixMilli(),
			},
			want: expiredMemberDecision{action: expiredActionDefer, nextAt: now.Add(transitionRecheckDelay)},
		},
		{
			name: "transitioning sandbox within stale cutoff is deferred by recheck delay",
			record: &sandboxtypes.Sandbox{
				SandboxID:   "sbx-1",
				TeamID:      teamID,
				ExecutionID: execID,
				EndTime:     now.Add(-time.Minute),
				State:       sandboxtypes.StatePausing,
			},
			want: expiredMemberDecision{action: expiredActionDefer, nextAt: now.Add(transitionRecheckDelay)},
		},
		{
			name: "transitioning sandbox near stale cutoff is deferred clamped to stale cutoff",
			record: &sandboxtypes.Sandbox{
				SandboxID:   "sbx-1",
				TeamID:      teamID,
				ExecutionID: execID,
				EndTime:     now.Add(-sandboxtypes.StaleCutoff + 3*time.Second),
				State:       sandboxtypes.StatePausing,
			},
			want: expiredMemberDecision{action: expiredActionDefer, nextAt: now.Add(3 * time.Second)},
		},
		{
			name: "transitioning sandbox past stale cutoff is emitted",
			record: &sandboxtypes.Sandbox{
				SandboxID:   "sbx-1",
				TeamID:      teamID,
				ExecutionID: execID,
				EndTime:     now.Add(-sandboxtypes.StaleCutoff - time.Second),
				State:       sandboxtypes.StatePausing,
			},
			want: expiredMemberDecision{action: expiredActionEmit},
		},
		{
			name: "expired running sandbox is emitted",
			record: &sandboxtypes.Sandbox{
				SandboxID:   "sbx-1",
				TeamID:      teamID,
				ExecutionID: execID,
				EndTime:     now.Add(-time.Second),
				State:       sandboxtypes.StateRunning,
			},
			want: expiredMemberDecision{action: expiredActionEmit},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.want, classifyExpiredMember(ref, tc.absent, tc.record, now))
		})
	}
}
