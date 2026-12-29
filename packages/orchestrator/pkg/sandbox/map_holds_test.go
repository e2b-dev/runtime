//go:build linux

package sandbox

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A state that reads as not held while this process can still use the
// sandbox's files lets them be removed under their user. Every such state
// reads as held until it ends, and holds that sandbox ID alone.
func TestMapHolds(t *testing.T) {
	t.Parallel()

	for name, begin := range map[string]func(t *testing.T, m *Map, sbx *Sandbox) (end func()){
		"live": func(t *testing.T, m *Map, sbx *Sandbox) func() {
			t.Helper()
			require.NoError(t, m.MarkRunning(t.Context(), sbx))

			return func() {
				require.True(t, m.MarkStopping(t.Context(), sbx.Runtime.SandboxID, sbx.LifecycleID))
				m.MarkStopped(t.Context(), sbx)
			}
		},
		"out of the live map, cleanup outstanding": func(t *testing.T, m *Map, sbx *Sandbox) func() {
			t.Helper()
			require.NoError(t, m.MarkRunning(t.Context(), sbx))
			require.True(t, m.MarkStopping(t.Context(), sbx.Runtime.SandboxID, sbx.LifecycleID))

			return func() { m.MarkStopped(t.Context(), sbx) }
		},
		"reserved by a start": func(t *testing.T, m *Map, sbx *Sandbox) func() {
			t.Helper()
			reservation, err := m.Reserve(sbx.Runtime.SandboxID)
			require.NoError(t, err)

			return reservation.Release
		},
		// A pause that exports in the background closes the sandbox before it
		// returns, so only its reservation is left.
		"reserved by a pause, the lifecycle closed": func(t *testing.T, m *Map, sbx *Sandbox) func() {
			t.Helper()
			require.NoError(t, m.MarkRunning(t.Context(), sbx))
			reservation, err := m.MarkStoppingReserved(t.Context(), sbx.Runtime.SandboxID, sbx.LifecycleID)
			require.NoError(t, err)
			m.MarkStopped(t.Context(), sbx)

			return reservation.Release
		},
		// The lifecycle whose guest reset is closed here, so only the boot is left.
		"rebooting in place": func(t *testing.T, m *Map, sbx *Sandbox) func() {
			t.Helper()
			require.NoError(t, m.MarkRunning(t.Context(), sbx))
			endBoot, err := m.BeginBootForTest(t.Context(), sbx)
			require.NoError(t, err)
			m.MarkStopped(t.Context(), sbx)

			return func() {
				_, err := endBoot(nil)
				require.NoError(t, err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			m := NewSandboxesMap()
			end := begin(t, m, testMapSandbox(t, "lifecycle-1"))
			assert.True(t, m.Holds("sandbox-1"))
			assert.False(t, m.Holds("sandbox-2"), "an ID one character apart is another sandbox")
			assert.False(t, m.Holds("sandbox"), "an ID that the held one begins with is another sandbox")
			assert.False(t, m.Holds("sandbox-10"), "an ID that begins with the held one is another sandbox")

			end()
			assert.False(t, m.Holds("sandbox-1"), "nothing holds the sandbox once the state has ended")
		})
	}

	// A sandbox that is started again while its last lifecycle still cleans up
	// is held by one of the two at every instant. Sampled, not proven: a
	// reader that looks for a lifecycle and only then for a reservation is
	// caught in most runs, one that looks in the other order in few.
	t.Run("handed from an ending lifecycle to a start", func(t *testing.T) {
		t.Parallel()

		m := NewSandboxesMap()
		ending := testMapSandbox(t, "lifecycle-0")
		m.TrackLifecycle(t.Context(), ending)

		var notHeld atomic.Int64
		stop := make(chan struct{})
		var asking sync.WaitGroup
		asking.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					if !m.Holds("sandbox-1") {
						notHeld.Add(1)
					}
				}
			}
		})
		stopAsking := sync.OnceFunc(func() {
			close(stop)
			asking.Wait()
		})
		defer stopAsking()

		for i := range 1000 {
			reservation, err := m.Reserve("sandbox-1")
			require.NoError(t, err)
			m.MarkStopped(t.Context(), ending)
			ending = testMapSandbox(t, "lifecycle-"+strconv.Itoa(i+1))
			m.TrackLifecycle(t.Context(), ending)
			reservation.Release()
		}

		stopAsking()
		assert.Zero(t, notHeld.Load(), "asked while the sandbox went from one holder to the next")
	})
}
