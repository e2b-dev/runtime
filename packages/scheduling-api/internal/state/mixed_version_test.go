package state_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	statepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/state"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/remote"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

// earlierStorage behaves as the store of a server that predates the
// lost-writes class and stamps: it decodes the class as a busy node and drops
// the stamps from every record it writes.
type earlierStorage struct {
	sandboxtypes.Storage
}

func dropLostWritesStamps(sbx sandboxtypes.Sandbox) sandboxtypes.Sandbox {
	sbx.DiskRefusedSince, sbx.DiskRefusedUntil, sbx.RanUntil = time.Time{}, time.Time{}, time.Time{}

	return sbx
}

func (s earlierStorage) RestoreRunning(ctx context.Context, transition sandboxtypes.StateTransition, opts sandboxtypes.RestoreOpts) (sandboxtypes.Sandbox, error) {
	transition.Sandbox = dropLostWritesStamps(transition.Sandbox)

	return s.Storage.RestoreRunning(ctx, transition, opts)
}

func (s earlierStorage) WaitForTransition(ctx context.Context, teamID uuid.UUID, sandboxID string, transitionID string) (string, error) {
	id, err := s.Storage.WaitForTransition(ctx, teamID, sandboxID, transitionID)
	if restored, ok := err.(*sandboxtypes.RestoredTransitionError); ok && sandboxtypes.RefusalClass(restored.Refusal) == "disk_writes_lost" { //nolint:errorlint // the store returns it bare
		return id, &sandboxtypes.RestoredTransitionError{Refusal: sandboxtypes.PauseQueueExhaustedError{}}
	}

	return id, err
}

// joinRefused starts a pause through starter, lets a pause through joiner join
// it, restores the first as refused and returns the record and the joiner's
// answer.
func joinRefused(t *testing.T, s redisSetup, starter sandboxtypes.Storage, joinerStore sandboxtypes.Storage, refusal error, opts sandboxtypes.RestoreOpts) (stored sandboxtypes.Sandbox, answer error) {
	t.Helper()

	ctx := callContext(t)
	sbx := minimalRecord(uuid.New(), newSandboxID())
	require.NoError(t, s.records.Add(ctx, sbx))
	pause := sandboxtypes.RemoveOpts{Action: sandboxtypes.StateActionPause}
	transition, _, err := starter.BeginRemoving(ctx, sbx.TeamID, sbx.SandboxID, pause)
	require.NoError(t, err)

	begun, _, err := joinerStore.BeginRemoving(ctx, sbx.TeamID, sbx.SandboxID, pause)
	require.NoError(t, err)
	require.Equal(t, transition.ID, begun.InFlightID)

	transition.Sandbox.DiskRefusedUntil = time.Now().Add(opts.RetryAfter)
	_, err = starter.RestoreRunning(ctx, transition, opts)
	require.NoError(t, err)
	require.NoError(t, starter.FinishTransition(ctx, sbx.TeamID, sbx.SandboxID, transition.ID, pause.Action,
		sandboxtypes.TransitionOutcomeOf(&sandboxtypes.RestoredTransitionError{Refusal: refusal})))

	_, err = joinerStore.WaitForTransition(ctx, sbx.TeamID, sbx.SandboxID, begun.InFlightID)
	restored, ok := err.(*sandboxtypes.RestoredTransitionError) //nolint:errorlint // the store returns it bare
	require.True(t, ok, "%v", err)
	stored, err = s.records.Get(ctx, sbx.TeamID, sbx.SandboxID)
	require.NoError(t, err)

	return stored, restored.Refusal
}

// Behind a server that predates the class, a pause that joined a lost-writes
// refusal reads a busy node, and the sweep stays held.
func TestLostDiskWritesThroughAnEarlierServer(t *testing.T) {
	t.Parallel()

	s := setupRedis(t)
	conn := newConnWithWait(t, earlierStorage{s.records}, hangTimeout)
	earlier := remote.NewStorage(conn)

	for name, tt := range map[string]struct {
		refusal error
		opts    sandboxtypes.RestoreOpts
		joined  error
	}{
		"lost disk writes": {sandboxtypes.PauseRefusedDiskWritesLostError{}, sandboxtypes.RestoreOpts{RetryAfter: time.Hour, HoldOnly: true}, sandboxtypes.PauseQueueExhaustedError{}},
		"busy node":        {sandboxtypes.PauseQueueExhaustedError{}, sandboxtypes.RestoreOpts{RetryAfter: 10 * time.Second}, sandboxtypes.PauseQueueExhaustedError{}},
		"checkpoint":       {sandboxtypes.PauseRefusedCheckpointInProgressError{}, sandboxtypes.RestoreOpts{RetryAfter: 10 * time.Second, HoldOnly: true}, sandboxtypes.PauseRefusedCheckpointInProgressError{}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			stored, got := joinRefused(t, s, earlier, earlier, tt.refusal, tt.opts)
			assert.Equal(t, tt.joined, got)
			assert.True(t, stored.DiskRefusedUntil.IsZero(), "the server dropped the stamp")
			assert.WithinDuration(t, time.Now().Add(tt.opts.RetryAfter), stored.SweepHeldUntil(), 5*time.Second)
		})
	}
}

// This server hands a class it does not know from a newer writer to a newer
// reader unchanged.
func TestUnknownRefusalClassSurvivesTheServer(t *testing.T) {
	t.Parallel()

	s := setupRedis(t)
	ctx := callContext(t)
	sbx := minimalRecord(uuid.New(), newSandboxID())
	require.NoError(t, s.records.Add(ctx, sbx))
	id := s.startTransition(ctx, t, sbx, statepb.RemoveAction_REMOVE_ACTION_PAUSE).GetId()
	s.finishTransition(ctx, t, sbx, id, statepb.RemoveAction_REMOVE_ACTION_PAUSE, sandboxtypes.TransitionOutcome{Failed: true, Error: "x", Restored: true, RefusalClass: "a_later_refusal"})

	assert.Equal(t, "a_later_refusal", waitTransition(ctx, t, s.client, sbx, id).GetRefusalClass())
	_, err := s.remote.WaitForTransition(ctx, sbx.TeamID, sbx.SandboxID, id)
	require.ErrorIs(t, err, sandboxtypes.PauseQueueExhaustedError{}, "a reader that does not know it retries as for a busy node")
}

// An earlier replica rewrites a record without the stamps it does not know,
// and a record without them reads as one never refused.
func TestLostDiskWritesRecordAcrossVersions(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	written := sandboxtypes.Sandbox{SandboxID: "sbx", RefusedUntil: now.Add(time.Hour), DiskRefusedSince: now, DiskRefusedUntil: now.Add(time.Hour)}
	data, err := json.Marshal(written)
	require.NoError(t, err)

	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &fields))
	require.Contains(t, fields, "diskRefusedSince")
	require.Contains(t, fields, "diskRefusedUntil")
	delete(fields, "diskRefusedSince")
	delete(fields, "diskRefusedUntil")
	data, err = json.Marshal(fields)
	require.NoError(t, err)

	read := decode(t, data)
	assert.True(t, read.SweepHeldUntil().Equal(written.DiskRefusedUntil), "the window outlives the stamps")
	assert.Equal(t, now, read.DiskRefusalStart(now), "the episode's age starts again")
}
