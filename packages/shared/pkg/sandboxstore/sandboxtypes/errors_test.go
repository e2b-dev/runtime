package sandboxtypes

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestLimitExceededErrorIsTheSameTeamsLimit(t *testing.T) {
	t.Parallel()

	teamID := uuid.New()
	err := fmt.Errorf("refused: %w", &LimitExceededError{TeamID: teamID})

	require.ErrorIs(t, err, &LimitExceededError{TeamID: teamID})
	require.NotErrorIs(t, err, &LimitExceededError{TeamID: uuid.New()})
}
