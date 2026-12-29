package sandboxtypes

import (
	"context"
	"time"
)

type completionTimeoutKey struct{}

// WithCompletionTimeout limits each step that Detach lets run on past ctx, such
// as the end of a start or the release of a lock.
func WithCompletionTimeout(ctx context.Context, timeout time.Duration) context.Context {
	return context.WithValue(ctx, completionTimeoutKey{}, timeout)
}

// Detach returns ctx without its cancellation, for a step that has to be tried
// whatever became of the caller. It has a deadline only if ctx carries a
// completion timeout.
func Detach(ctx context.Context) (context.Context, context.CancelFunc) {
	detached := context.WithoutCancel(ctx)
	timeout, ok := ctx.Value(completionTimeoutKey{}).(time.Duration)
	if !ok {
		return detached, func() {}
	}

	return context.WithTimeout(detached, timeout)
}
