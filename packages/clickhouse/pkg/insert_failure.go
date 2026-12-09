package clickhouse

import (
	"context"
	"errors"
	"net"
)

// Why a batch's insert failed, as the batcher's failure metrics name it.
const (
	// InsertNotSent: PrepareBatch failed, so no row left the writer.
	InsertNotSent = "not_sent"
	// InsertUnconfirmed: Send ran out of time before the server answered, and
	// whether the rows were stored is unknown. A server that received them
	// completes the insert without the writer, which is what a slow flush
	// looks like. The driver reports a deadline that passed while the rows
	// were still being written the same way, and those rows are lost.
	InsertUnconfirmed = "unconfirmed"
	// InsertFailed: any other failure.
	InsertFailed = "failed"
)

// InsertFailureReason names why an insert attempt built on PrepareBatch
// failed. It separates the batches a writer stopped waiting for from the ones
// it knows were not stored.
func InsertFailureReason(err error) string {
	if _, ok := errors.AsType[*prepareError](err); ok {
		return InsertNotSent
	}
	// Send ends at the insert deadline with the context's error, and at the
	// connection's read deadline with a read timeout. A write that timed out
	// did not deliver the rows.
	if errors.Is(err, context.DeadlineExceeded) {
		return InsertUnconfirmed
	}
	if op, ok := errors.AsType[*net.OpError](err); ok && op.Op == "read" && op.Timeout() {
		return InsertUnconfirmed
	}

	return InsertFailed
}
