//go:build linux

package server

import (
	"context"
	"errors"
	"time"
)

// errSnapshotDeadline is the cause of a write that the snapshot's write
// window ended or refused.
var errSnapshotDeadline = errors.New("the snapshot's write window ended")

type snapshotDeadlineKey struct{}

// withSnapshotDeadline starts the write window of the snapshot that the call
// behind ctx takes. Every entry point that takes a snapshot calls it first,
// through beginSnapshot, before any wait, so the window is counted from the
// receipt of the call (for a migration's capture, from the start of the
// capture); the writes of a snapshot taken without it have no window. The
// deadline travels as a value: context.WithoutCancel keeps it, and it ends no
// step by itself.
// The steps that write the snapshot's files to storage apply it with
// beforeSnapshotDeadline. A context made under the call carries the deadline
// for as long as it lives, so a later snapshot must not be started from such
// a context (a sandbox's lifecycle context, for example) without calling this
// again.
func withSnapshotDeadline(ctx context.Context) context.Context {
	return context.WithValue(ctx, snapshotDeadlineKey{}, time.Now().Add(snapshotWriteWindow))
}

// beforeSnapshotDeadline returns ctx ended at the deadline
// withSnapshotDeadline set, and ctx as it is when none was set.
func beforeSnapshotDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Value(snapshotDeadlineKey{}).(time.Time)
	if !ok {
		return ctx, func() {}
	}

	return context.WithDeadlineCause(ctx, deadline, errSnapshotDeadline)
}

// snapshotDeadlinePassed reports whether the snapshot's deadline has passed.
// It reads the clock and does not ask ctx: a writer can wake at the deadline
// before the context's timer has marked the context done.
func snapshotDeadlinePassed(ctx context.Context) bool {
	deadline, ok := ctx.Value(snapshotDeadlineKey{}).(time.Time)

	return ok && !time.Now().Before(deadline)
}

// runUpload runs one attempt of the upload, and none once the snapshot's
// deadline has passed. The upload's own waits let a settled result pass an
// ended context, and a store that does not look at its context would then
// begin an attempt after the deadline.
func (r *snapshotResult) runUpload(ctx context.Context) error {
	if snapshotDeadlinePassed(ctx) {
		return errSnapshotDeadline
	}

	return r.upload.Run(ctx)
}
