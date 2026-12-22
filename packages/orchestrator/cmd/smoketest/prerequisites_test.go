//go:build linux

package smoketest

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// helperOutcome is how a test helper ended: whether it failed the test or
// skipped it, and what it reported on the way.
type helperOutcome struct {
	failed   bool
	skipped  bool
	messages []string
}

func (o helperOutcome) said() string {
	return strings.Join(o.messages, "\n")
}

// recordingTB stands in for a test where a helper's verdict has to be read
// rather than obeyed. It keeps a failure or a skip to itself and only ends the
// calling goroutine, as a test would. It overrides what the helpers under test
// and testify call; everything else reaches the test it wraps.
type recordingTB struct {
	testing.TB

	outcome helperOutcome
}

func (r *recordingTB) Errorf(format string, args ...any) {
	r.outcome.failed = true
	r.outcome.messages = append(r.outcome.messages, fmt.Sprintf(format, args...))
}

func (r *recordingTB) FailNow() {
	r.outcome.failed = true
	runtime.Goexit()
}

func (r *recordingTB) Skipf(format string, args ...any) {
	r.outcome.skipped = true
	r.outcome.messages = append(r.outcome.messages, fmt.Sprintf(format, args...))
	runtime.Goexit()
}

// outcomeOf runs a helper to its end, or to where it failed or skipped, and
// returns how it ended without failing or skipping the test that asks.
func outcomeOf(t *testing.T, helper func(tb *recordingTB)) helperOutcome {
	t.Helper()

	recorder := &recordingTB{TB: t}
	done := make(chan struct{})

	// On a goroutine of its own, because a failure or a skip ends the goroutine
	// that reports it.
	go func() {
		defer close(done)
		helper(recorder)
	}()
	<-done

	return recorder.outcome
}

// failsBeforePrerequisites reports whether checkPrerequisites cannot reach a
// missing prerequisite on this host: as root with KVM, it fails on disabled IP
// forwarding first, whatever the mode.
func failsBeforePrerequisites(t *testing.T) bool {
	t.Helper()

	if os.Geteuid() != 0 {
		return false
	}

	if _, err := os.Stat("/dev/kvm"); err != nil {
		return false
	}

	forward, err := os.ReadFile("/proc/sys/net/ipv4/ip_forward")
	require.NoError(t, err)

	return strings.TrimSpace(string(forward)) != "1"
}

func TestMissingPrerequisiteSkipsOrFailsByMode(t *testing.T) { //nolint:paralleltest,tparallel // two helpers read the environment and the working directory
	modes := []struct {
		name     string
		mode     onMissing
		wantFail bool
	}{
		{name: "skip", mode: skipWhenMissing, wantFail: false},
		{name: "fail", mode: failWhenMissing, wantFail: true},
	}

	assertOutcome := func(t *testing.T, outcome helperOutcome, wantFail bool) {
		t.Helper()

		assert.Equal(t, wantFail, outcome.failed, "failed")
		assert.Equal(t, !wantFail, outcome.skipped, "skipped")
	}

	for _, tc := range modes {
		t.Run("the mode itself/"+tc.name, func(t *testing.T) {
			t.Parallel()

			returned := false
			outcome := outcomeOf(t, func(tb *recordingTB) {
				tc.mode.missingf(tb, "no %s", "kvm")
				returned = true
			})

			assertOutcome(t, outcome, tc.wantFail)
			assert.Contains(t, outcome.said(), "no kvm")
			assert.False(t, returned, "the helper does not go on past a missing prerequisite")
		})
	}

	for _, tc := range modes { //nolint:paralleltest // sets the environment
		t.Run("host prerequisites/"+tc.name, func(t *testing.T) {
			if failsBeforePrerequisites(t) {
				t.Skip("IP forwarding is off: the helper fails before it looks for a prerequisite")
			}

			// An empty directory holds no BusyBox binary, so whatever else the
			// host has, one prerequisite is missing. The helper stops at the
			// first one the host lacks: as root with KVM, as on a CI runner,
			// that is BusyBox, and the root and KVM branches run only on a
			// host without them.
			t.Setenv("HOST_BUSYBOX_DIR", t.TempDir())

			outcome := outcomeOf(t, func(tb *recordingTB) { checkPrerequisites(tb, tc.mode) })

			assertOutcome(t, outcome, tc.wantFail)
			assert.NotEmpty(t, outcome.said(), "the missing prerequisite is named")
		})
	}

	for _, tc := range modes { //nolint:paralleltest // sets the environment and changes directory
		t.Run("envd source/"+tc.name, func(t *testing.T) {
			t.Setenv("HOST_ENVD_PATH", "")
			t.Chdir(t.TempDir())
			require.Empty(t, locateEnvdSource(t), "TMPDIR is inside a tree that holds envd; point it outside")

			outcome := outcomeOf(t, func(tb *recordingTB) { findOrBuildEnvd(tb, tc.mode) })

			assertOutcome(t, outcome, tc.wantFail)
			assert.Contains(t, outcome.said(), "cannot locate envd source directory")
		})
	}

	for _, tc := range modes { //nolint:paralleltest // sets the environment and changes directory
		t.Run("envd build/"+tc.name, func(t *testing.T) {
			root := t.TempDir()
			source := filepath.Join(root, "packages", "envd")
			require.NoError(t, os.MkdirAll(source, 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(source, "main.go"), []byte("not a Go file\n"), 0o644))

			t.Setenv("HOST_ENVD_PATH", "")
			t.Chdir(root)

			outcome := outcomeOf(t, func(tb *recordingTB) { findOrBuildEnvd(tb, tc.mode) })

			assertOutcome(t, outcome, tc.wantFail)
			assert.Contains(t, outcome.said(), "failed to build envd")
		})
	}
}
