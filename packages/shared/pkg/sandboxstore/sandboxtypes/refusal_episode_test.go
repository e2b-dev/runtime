package sandboxtypes

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRefusalEpisodeStart(t *testing.T) {
	t.Parallel()

	now := time.Now()

	assert.Equal(t, now, Sandbox{}.RefusalEpisodeStart(now), "never refused: the episode starts now")

	alive := Sandbox{RefusedSince: now.Add(-time.Minute), RefusedUntil: now.Add(-5 * time.Second)}
	assert.Equal(t, alive.RefusedSince, alive.RefusalEpisodeStart(now), "the window ended seconds ago: same episode")

	edge := Sandbox{RefusedSince: now.Add(-time.Minute), RefusedUntil: now.Add(-RefusalEpisodeGap)}
	assert.Equal(t, edge.RefusedSince, edge.RefusalEpisodeStart(now), "exactly at the gap: still the same episode")

	stale := Sandbox{RefusedSince: now.Add(-3 * time.Hour), RefusedUntil: now.Add(-3*time.Hour + 10*time.Second)}
	assert.Equal(t, now, stale.RefusalEpisodeStart(now), "a refusal hours after the window: a new episode")
}

func TestEnvdRefusalEpisodeStart(t *testing.T) {
	t.Parallel()

	now := time.Now()

	assert.Equal(t, now, Sandbox{}.EnvdRefusalEpisodeStart(now), "never refused by envd: the episode starts now")

	alive := Sandbox{EnvdRefusedSince: now.Add(-time.Minute), EnvdRefusedUntil: now.Add(-5 * time.Second)}
	assert.Equal(t, alive.EnvdRefusedSince, alive.EnvdRefusalEpisodeStart(now), "envd's window ended seconds ago: same episode")

	// Another refusal class kept the node's window fresh for minutes while
	// envd itself was last refused long ago: the guest agent's episode is over.
	heldByOthers := Sandbox{
		EnvdRefusedSince: now.Add(-10 * time.Minute), EnvdRefusedUntil: now.Add(-9 * time.Minute),
		RefusedSince: now.Add(-8 * time.Minute), RefusedUntil: now.Add(-2 * time.Second),
	}
	assert.Equal(t, now, heldByOthers.EnvdRefusalEpisodeStart(now), "other refusals do not keep envd's episode alive")

	nodeOnly := Sandbox{RefusedSince: now.Add(-time.Minute), RefusedUntil: now.Add(-5 * time.Second)}
	assert.Equal(t, now, nodeOnly.EnvdRefusalEpisodeStart(now), "a live node episode is not an envd episode")
}

func TestDiskRefusalStart(t *testing.T) {
	t.Parallel()

	now := time.Now()
	busy := Sandbox{RefusedSince: now.Add(-time.Minute), RefusedUntil: now}
	assert.False(t, busy.DiskLossUnresolved(), "a busy node says nothing about the disk")
	assert.Equal(t, now, busy.DiskRefusalStart(now))

	lost := Sandbox{DiskRefusedSince: now.Add(-50 * time.Hour), DiskRefusedUntil: now.Add(-40 * time.Hour)}
	assert.True(t, lost.DiskLossUnresolved(), "time alone does not store the writes")
	assert.Equal(t, lost.DiskRefusedSince, lost.DiskRefusalStart(now))
}

func TestSweepHeldUntil(t *testing.T) {
	t.Parallel()

	early, late := time.Now(), time.Now().Add(time.Hour)
	assert.True(t, Sandbox{}.SweepHeldUntil().IsZero())
	assert.Equal(t, late, Sandbox{RefusedUntil: late, DiskRefusedUntil: early}.SweepHeldUntil())
	assert.Equal(t, late, Sandbox{RefusedUntil: early, DiskRefusedUntil: late}.SweepHeldUntil())
}
