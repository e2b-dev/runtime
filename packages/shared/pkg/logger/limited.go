package logger

import (
	"context"
	"time"

	"go.uber.org/zap"
	"golang.org/x/time/rate"
)

// LimitedLogger writes at most one entry per interval and drops the others.
// It suits a failure that can repeat on every request, such as a broken
// dependency: count each one with a metric, and log a sample. Keep one for
// each kind of entry, for as long as its call site lives. It is safe for
// concurrent use.
type LimitedLogger struct {
	logger    Logger
	sometimes rate.Sometimes
}

// Limited returns a LimitedLogger that writes through t at most once per
// interval.
func (t *TracedLogger) Limited(interval time.Duration) *LimitedLogger {
	return &LimitedLogger{logger: t, sometimes: rate.Sometimes{Interval: interval}}
}

func (l *LimitedLogger) Info(ctx context.Context, msg string, fields ...zap.Field) {
	l.sometimes.Do(func() { l.logger.Info(ctx, msg, fields...) })
}

func (l *LimitedLogger) Warn(ctx context.Context, msg string, fields ...zap.Field) {
	l.sometimes.Do(func() { l.logger.Warn(ctx, msg, fields...) })
}

func (l *LimitedLogger) Error(ctx context.Context, msg string, fields ...zap.Field) {
	l.sometimes.Do(func() { l.logger.Error(ctx, msg, fields...) })
}
