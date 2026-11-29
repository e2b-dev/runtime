package hoststats

import (
	"context"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chconfig "github.com/e2b-dev/infra/packages/clickhouse/pkg"
	"github.com/e2b-dev/infra/packages/clickhouse/pkg/batcher"
)

// stalledConn takes a batch and never confirms it, as a server does when its
// flush outlasts the insert timeout.
type stalledConn struct {
	driver.Conn
}

func (stalledConn) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	return stalledBatch{}, nil
}

type stalledBatch struct {
	driver.Batch
}

func (stalledBatch) Append(...any) error { return nil }
func (stalledBatch) Send() error         { return context.DeadlineExceeded }
func (stalledBatch) Close() error        { return nil }

// A batch whose send ran out of time is reported apart from a lost one:
// whether the server stored its rows is unknown.
func TestWriterNamesAnUnconfirmedInsert(t *testing.T) {
	t.Parallel()

	writer, err := NewClickhouseHostStatsDelivery(t.Context(), stalledConn{}, batcher.BatcherOptions{}, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Close(context.WithoutCancel(t.Context()))) })

	err = writer.batchInserter(t.Context(), []SandboxHostStat{{}})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NotNil(t, writer.batcher.FailureReason)
	assert.Equal(t, chconfig.InsertUnconfirmed, writer.batcher.FailureReason(err))
}
