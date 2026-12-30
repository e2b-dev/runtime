//go:build linux

package sandbox

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

func endedTestSandbox(executionID string) *Sandbox {
	sbx := &Sandbox{
		Metadata: &Metadata{
			Runtime: sandboxtypes.RuntimeMetadata{
				SandboxID:   "sbx-1",
				TeamID:      "team-id",
				ExecutionID: executionID,
			},
			Config: NewConfig(Config{Vcpu: 2, RamMB: 512}),
		},
	}
	sbx.SetStartedAt(time.Unix(1000, 0))

	return sbx
}

func TestEndedSandboxes(t *testing.T) {
	t.Parallel()

	now := time.Unix(1500, 0)

	t.Run("listed with what the node knew, until its lifetime runs out", func(t *testing.T) {
		t.Parallel()

		m := NewSandboxesMap()
		m.AddEnded(endedTestSandbox("exec-1"), fc.GuestEventCrashNoRestart, now)

		items := m.EndedItems(now.Add(EndedLifetime - time.Nanosecond))
		require.Len(t, items, 1)
		got := items[0]
		assert.Equal(t, "sbx-1", got.SandboxID)
		assert.Equal(t, "team-id", got.TeamID)
		assert.Equal(t, "exec-1", got.ExecutionID)
		assert.Equal(t, int64(2), got.Vcpu)
		assert.Equal(t, int64(512), got.RamMB)
		assert.Equal(t, time.Unix(1000, 0), got.StartedAt)
		assert.Equal(t, fc.GuestEventCrashNoRestart, got.GuestEvent)

		// Listing is no acknowledgement: it stays for the next sync.
		assert.Len(t, m.EndedItems(now.Add(EndedLifetime-time.Nanosecond)), 1)

		assert.Empty(t, m.EndedItems(now.Add(EndedLifetime)))
		// Forgotten, not just hidden.
		assert.Empty(t, m.EndedItems(now))
	})

	t.Run("a delete drops it", func(t *testing.T) {
		t.Parallel()

		m := NewSandboxesMap()
		m.AddEnded(endedTestSandbox("exec-1"), fc.GuestEventFailure, now)

		assert.True(t, m.DropEnded("sbx-1"))
		assert.Empty(t, m.EndedItems(now))
		assert.False(t, m.DropEnded("sbx-1"))
	})

	t.Run("a later end of the same sandbox replaces it", func(t *testing.T) {
		t.Parallel()

		m := NewSandboxesMap()
		m.AddEnded(endedTestSandbox("exec-1"), fc.GuestEventFailure, now)
		m.AddEnded(endedTestSandbox("exec-2"), fc.GuestEventUnknown, now.Add(time.Minute))

		items := m.EndedItems(now.Add(EndedLifetime))
		require.Len(t, items, 1)
		assert.Equal(t, "exec-2", items[0].ExecutionID)
		assert.Equal(t, fc.GuestEventUnknown, items[0].GuestEvent)
	})

	t.Run("not live", func(t *testing.T) {
		t.Parallel()

		m := NewSandboxesMap()
		m.AddEnded(endedTestSandbox("exec-1"), fc.GuestEventFailure, now)

		_, ok := m.Get("sbx-1")
		assert.False(t, ok)
		assert.Zero(t, m.Count())
	})
}

// requireFinalDisk checks what the node tells about the disk of a sandbox that
// ended; want is 0 for a size that is not known yet.
func requireFinalDisk(t *testing.T, m *Map, sbx *Sandbox, now time.Time, want int64) {
	t.Helper()
	live, size, found := m.DiskOfExecution(sbx.Runtime.SandboxID, sbx.Runtime.ExecutionID, now)
	require.True(t, found)
	require.Nil(t, live)
	require.Equal(t, want, size)
}

func finalDiskSandbox(t *testing.T, lifecycleID string, sizeMB int64, changing bool) *Sandbox {
	t.Helper()
	sbx := testMapSandbox(t, lifecycleID)
	sbx.Runtime.ExecutionID = "one execution"
	sbx.SetDiskSizeForTest(sizeMB<<20, changing)

	return sbx
}

// The size of a disk is told for as long as a caller may ask, however the
// sandbox ended and whatever the list of ended sandboxes still shows.
func TestFinalDiskOutlivesTheList(t *testing.T) {
	t.Parallel()
	m := NewSandboxesMap()
	sbx := finalDiskSandbox(t, "listed", 4, true)
	require.NoError(t, m.MarkRunning(t.Context(), sbx))
	live, _, found := m.DiskOfExecution("sandbox-1", "one execution", time.Now())
	require.True(t, found)
	require.Same(t, sbx, live)

	require.True(t, m.MarkStopping(t.Context(), "sandbox-1", "listed"))
	requireFinalDisk(t, m, sbx, time.Now(), 0)
	closed := time.Now()
	m.closeFinalDisk(sbx, closed)
	m.AddEnded(sbx, fc.GuestEventFailure, closed)
	requireFinalDisk(t, m, sbx, closed, 0)

	require.Empty(t, m.EndedItems(closed.Add(EndedLifetime)))
	sbx.SetDiskSizeForTest(8<<20, false)
	m.settleEndedDisk(sbx)
	requireFinalDisk(t, m, sbx, closed.Add(EndedLifetime+time.Second), 8)
	requireFinalDisk(t, m, sbx, closed.Add(FinalDiskLifetime-time.Nanosecond), 8)
	_, _, found = m.DiskOfExecution("sandbox-1", "one execution", closed.Add(FinalDiskLifetime))
	require.False(t, found)

	m.closeFinalDisk(testMapSandbox(t, "another"), closed.Add(FinalDiskLifetime))
	require.Empty(t, m.finalDisks, "the next sandbox that closes clears it away")
}

// A grow that outlasts the stop of its sandbox settles the final size while the
// matching final record is unexpired. Neither the API's kill, which drops the
// listed end, nor the next execution of the sandbox takes that size away.
// The test sets the size and settles the records itself: no grow or close runs.
func TestFinalDiskOfAGrowThatReturnsLate(t *testing.T) {
	t.Parallel()
	for _, returns := range []string{"while the sandbox closes", "while it is listed", "after the list dropped it", "during the next execution"} {
		t.Run(returns, func(t *testing.T) {
			t.Parallel()
			m := NewSandboxesMap()
			sbx, next := finalDiskSandbox(t, "first", 4, true), testMapSandbox(t, "next")
			next.Runtime.ExecutionID = "another execution"
			returned := false
			reached := func(step string) {
				if step == returns {
					sbx.SetDiskSizeForTest(8<<20, false)
					m.settleEndedDisk(sbx)
					returned = true
				}
				want := int64(0)
				if returned {
					want = 8
				}
				requireFinalDisk(t, m, sbx, time.Now(), want)
			}
			require.NoError(t, m.MarkRunning(t.Context(), sbx))
			require.True(t, m.MarkStopping(t.Context(), "sandbox-1", "first"))
			reached("while the sandbox closes")
			m.MarkStopped(t.Context(), sbx)
			m.AddEnded(sbx, fc.GuestEventFailure, time.Now())
			reached("while it is listed")
			require.True(t, m.DropEnded("sandbox-1"))
			reached("after the list dropped it")
			require.NoError(t, m.MarkRunning(t.Context(), next))
			reached("during the next execution")
			require.True(t, returned)
		})
	}
}

// A checkpoint and a reboot start the next lifecycle under the same execution.
// Whatever the old one still does, the new one's disk is the one told about.
func TestFinalDiskIsTheNewestLifecycles(t *testing.T) {
	t.Parallel()
	m := NewSandboxesMap()
	old, next := finalDiskSandbox(t, "old", 4, true), finalDiskSandbox(t, "next", 16, true)
	require.NoError(t, m.MarkRunning(t.Context(), old))
	require.True(t, m.MarkStopping(t.Context(), "sandbox-1", "old"))
	require.NoError(t, m.MarkRunning(t.Context(), next))

	old.SetDiskSizeForTest(8<<20, false)
	m.settleEndedDisk(old)
	live, _, _ := m.DiskOfExecution("sandbox-1", "one execution", time.Now())
	require.Same(t, next, live)

	require.True(t, m.MarkStopping(t.Context(), "sandbox-1", "next"))
	requireFinalDisk(t, m, old, time.Now(), 0)
	m.settleEndedDisk(old)
	m.MarkStopped(t.Context(), old)
	requireFinalDisk(t, m, old, time.Now(), 0)
	require.True(t, m.finalDisks["one execution"].expiresAt.IsZero(), "the next one has not closed")

	next.SetDiskSizeForTest(16<<20, false)
	m.MarkStopped(t.Context(), next)
	m.MarkStopped(t.Context(), old)
	requireFinalDisk(t, m, next, time.Now(), 16)
}

// The execution, and its disk, goes on elsewhere.
func TestNoFinalDiskAfterAMigration(t *testing.T) {
	t.Parallel()
	m := NewSandboxesMap()
	sbx := finalDiskSandbox(t, "source", 4, false)
	require.NoError(t, m.MarkRunning(t.Context(), sbx))
	require.True(t, m.EndMigrationStopping(t.Context(), "sandbox-1", "source"))
	m.MarkStopped(t.Context(), sbx)
	_, _, found := m.DiskOfExecution("sandbox-1", "one execution", time.Now())
	require.False(t, found)
}

// A migration that came to nothing and took its source with it leaves the
// execution without another node to ask.
func TestAFinalDiskAfterAFailedMigration(t *testing.T) {
	t.Parallel()
	for name, endedBefore := range map[string]bool{"stopped by the migration": false, "ended by itself before": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := NewSandboxesMap()
			sbx := finalDiskSandbox(t, "source", 4, true)
			require.NoError(t, m.MarkRunning(t.Context(), sbx))
			_, err := m.BeginMigration("sandbox-1", "source")
			require.NoError(t, err)
			if endedBefore {
				require.True(t, m.markStoppingAs(t.Context(), "sandbox-1", "source", true, false))
			}
			require.Equal(t, !endedBefore, m.EndFailedMigrationStopping(t.Context(), "sandbox-1", "source"))
			requireFinalDisk(t, m, sbx, time.Now(), 0)
			sbx.SetDiskSizeForTest(8<<20, false)
			m.settleEndedDisk(sbx)
			m.MarkStopped(t.Context(), sbx)
			requireFinalDisk(t, m, sbx, time.Now(), 8)
		})
	}
}

// Nor is there one of the lifecycle before the one that migrated, which a
// checkpoint or a reboot ended, whenever its last grow and its close return.
func TestNoFinalDiskOfAPredecessorAfterAMigration(t *testing.T) {
	t.Parallel()
	for name, closedFirst := range map[string]bool{"closed before": true, "closes after": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := NewSandboxesMap()
			requireUnknown := func(step string) {
				t.Helper()
				_, size, found := m.DiskOfExecution("sandbox-1", "one execution", time.Now())
				require.False(t, found, "%s: answered %d", step, size)
				require.Empty(t, m.finalDisks, step)
			}
			first, second := finalDiskSandbox(t, "first", 4, !closedFirst), finalDiskSandbox(t, "second", 4, false)
			require.NoError(t, m.MarkRunning(t.Context(), first))
			require.True(t, m.MarkStopping(t.Context(), "sandbox-1", "first"))
			if closedFirst {
				m.MarkStopped(t.Context(), first)
				requireFinalDisk(t, m, first, time.Now(), 4)
			}
			require.NoError(t, m.MarkRunning(t.Context(), second))
			second.SetDiskSizeForTest(8<<20, false)

			_, err := m.BeginMigration("sandbox-1", "second")
			require.NoError(t, err)
			require.True(t, m.EndMigrationStopping(t.Context(), "sandbox-1", "second"))
			requireUnknown("migrated")
			first.SetDiskSizeForTest(4<<20, false)
			m.settleEndedDisk(first)
			requireUnknown("the first one's grow returned")
			m.MarkStopped(t.Context(), first)
			requireUnknown("the first one closed")
			m.MarkStopped(t.Context(), second)
			requireUnknown("the second one closed")
		})
	}
}

// A source whose process ends by itself during the migration leaves none either,
// once the migration is over.
func TestNoFinalDiskOfASourceThatEndedInItsMigration(t *testing.T) {
	t.Parallel()
	m := NewSandboxesMap()
	sbx := finalDiskSandbox(t, "source", 4, false)
	require.NoError(t, m.MarkRunning(t.Context(), sbx))
	_, err := m.BeginMigration("sandbox-1", "source")
	require.NoError(t, err)
	require.True(t, m.markStoppingAs(t.Context(), "sandbox-1", "source", true, false))
	require.False(t, m.EndMigrationStopping(t.Context(), "sandbox-1", "source"))
	m.MarkStopped(t.Context(), sbx)
	_, _, found := m.DiskOfExecution("sandbox-1", "one execution", time.Now())
	require.False(t, found)
}
