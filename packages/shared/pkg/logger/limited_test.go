package logger

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestLimitedLogger(t *testing.T) {
	t.Parallel()

	t.Run("should write the first entry and drop the others within the interval", func(t *testing.T) {
		t.Parallel()

		// Arrange
		core, logs := observer.New(zapcore.DebugLevel)
		limited := NewTracedLoggerFromCore(core).Limited(time.Hour)

		// Act
		limited.Error(t.Context(), "read failed", zap.Int("attempt", 1))
		limited.Error(t.Context(), "read failed", zap.Int("attempt", 2))
		limited.Warn(t.Context(), "read failed", zap.Int("attempt", 3))

		// Assert
		entries := logs.AllUntimed()
		require.Len(t, entries, 1)
		assert.Equal(t, zapcore.ErrorLevel, entries[0].Level)
		assert.Equal(t, int64(1), entries[0].ContextMap()["attempt"])
	})

	t.Run("should write again once the interval has passed", func(t *testing.T) {
		t.Parallel()

		// Arrange
		core, logs := observer.New(zapcore.DebugLevel)
		limited := NewTracedLoggerFromCore(core).Limited(time.Millisecond)
		limited.Error(t.Context(), "read failed")

		// Act
		time.Sleep(10 * time.Millisecond)
		limited.Error(t.Context(), "read failed")

		// Assert
		assert.Len(t, logs.AllUntimed(), 2)
	})
}
