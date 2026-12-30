package orchestrator

import (
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/auth/pkg/teamdata"
	teamtypes "github.com/e2b-dev/infra/packages/auth/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
)

// A pause that was cut off leaves its record, and a start then finds that record.
func TestJoinStart_OfARecordThatDoesNotRun(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct {
		action    sandbox.StateAction
		code      int
		retryable apierrors.Retryability
	}{
		"pausing": {action: sandbox.StateActionPause, code: http.StatusServiceUnavailable, retryable: apierrors.CanRetry},
		"killing": {action: sandbox.StateActionKill, code: http.StatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			f := newDiskRunFixture(t)
			_, _, finish, err := f.o.sandboxStore.StartRemoving(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, sandbox.RemoveOpts{Action: tt.action})
			require.NoError(t, err)
			finish(t.Context(), errors.New("cut off"))
			_, waitForStart, err := f.o.sandboxStore.Reserve(t.Context(), f.sbx.TeamID, f.sbx.SandboxID, uuid.NewString(), 10)
			require.NoError(t, err)
			require.NotNil(t, waitForStart)
			for _, connect := range []bool{false, true} {
				_, apiErr, retry := f.o.joinStart(t.Context(), &teamtypes.Team{Team: &teamdata.Team{ID: f.sbx.TeamID}}, f.sbx.SandboxID, time.Minute, false, createOptions{connect: connect}, waitForStart, true)
				require.NotNil(t, apiErr)
				assert.False(t, retry)
				assert.Equal(t, tt.code, apiErr.Code)
				assert.Equal(t, tt.retryable, apiErr.Retryable)
			}
		})
	}
}
