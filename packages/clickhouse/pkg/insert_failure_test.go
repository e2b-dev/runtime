package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Only a send that ran out of time waiting is unconfirmed. A failed prepare
// sent no row, a write that timed out did not deliver them, and any other
// failure is the server's or the connection's word that the insert is gone.
func TestInsertFailureReason(t *testing.T) {
	t.Parallel()

	prepare := func(err error) error {
		return fmt.Errorf("error preparing batch: %w", &prepareError{err: err})
	}
	send := func(err error) error { return fmt.Errorf("error sending 10 events batch: %w", err) }
	tooManyQueries := &proto.Exception{Code: 202, Message: "Too many simultaneous queries"}
	ioTimeout := func(op string) error {
		return fmt.Errorf("query processing: %s: %w", op, &net.OpError{Op: op, Net: "tcp", Err: os.ErrDeadlineExceeded})
	}

	tests := []struct {
		name string
		err  error
		want string
	}{
		{name: "refused in prepare", err: prepare(tooManyQueries), want: InsertNotSent},
		{name: "deadline in prepare", err: prepare(context.DeadlineExceeded), want: InsertNotSent},
		{name: "network error in prepare", err: prepare(errors.New("connection reset")), want: InsertNotSent},
		{name: "deadline in send", err: send(context.DeadlineExceeded), want: InsertUnconfirmed},
		{name: "read timeout in send", err: send(ioTimeout("read")), want: InsertUnconfirmed},
		{name: "write timeout in send", err: send(ioTimeout("write")), want: InsertFailed},
		{name: "refused in send", err: send(tooManyQueries), want: InsertFailed},
		{name: "network error in send", err: send(errors.New("connection reset")), want: InsertFailed},
		{name: "cancelled in send", err: send(context.Canceled), want: InsertFailed},
		{name: "append", err: errors.New("error appending 10 events to batch: clickhouse: expected 11 arguments, got 10"), want: InsertFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, InsertFailureReason(tt.err))
		})
	}
}

// Run against an isolated ClickHouse server. The server completes an insert
// it has received after the writer stopped waiting, whether the insert sits
// in the async buffer or runs synchronously.
func TestUnconfirmedInsertClickHouse(t *testing.T) {
	t.Parallel()
	dsn := os.Getenv("CLICKHOUSE_INSERT_TEST_DSN")
	if dsn == "" {
		t.Skip("set CLICKHOUSE_INSERT_TEST_DSN to an isolated ClickHouse server")
	}
	opts, err := clickhouse.ParseDSN(dsn)
	require.NoError(t, err)

	tests := []struct {
		name     string
		settings clickhouse.Settings
		// slow is a materialized view that makes the insert itself slow.
		slow bool
	}{
		{name: "async", settings: clickhouse.Settings{
			"async_insert":                           1,
			"wait_for_async_insert":                  1,
			"async_insert_use_adaptive_busy_timeout": 0,
			"async_insert_busy_timeout_max_ms":       4000,
		}},
		{name: "sync", settings: clickhouse.Settings{"async_insert": 0}, slow: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			conn, err := clickhouse.Open(opts)
			require.NoError(t, err)
			defer conn.Close()
			table := "insert_probe_unconfirmed_" + tt.name
			require.NoError(t, conn.Exec(t.Context(), "CREATE TABLE "+table+" (v UInt64) ENGINE=MergeTree ORDER BY tuple()"))
			defer conn.Exec(context.WithoutCancel(t.Context()), "DROP TABLE "+table)
			stored := table
			if tt.slow {
				stored = table + "_slow"
				require.NoError(t, conn.Exec(t.Context(), "CREATE TABLE "+stored+" (v UInt64, slept UInt8) ENGINE=MergeTree ORDER BY tuple()"))
				defer conn.Exec(context.WithoutCancel(t.Context()), "DROP TABLE "+stored)
				require.NoError(t, conn.Exec(t.Context(), "CREATE MATERIALIZED VIEW "+table+"_view TO "+stored+" AS SELECT v, sleepEachRow(1) AS slept FROM "+table))
				defer conn.Exec(context.WithoutCancel(t.Context()), "DROP VIEW "+table+"_view")
			}

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			batch, err := PrepareBatch(clickhouse.Context(ctx, clickhouse.WithSettings(tt.settings)), conn, "INSERT INTO "+table)
			require.NoError(t, err)
			defer batch.Close()
			for v := range 3 {
				require.NoError(t, batch.Append(uint64(v)))
			}
			err = batch.Send()
			require.Error(t, err, "the insert outlasts its deadline")
			assert.Equal(t, InsertUnconfirmed, InsertFailureReason(fmt.Errorf("error sending batch: %w", err)))

			require.Eventually(t, func() bool {
				var rows uint64

				return conn.QueryRow(t.Context(), "SELECT count() FROM "+stored).Scan(&rows) == nil && rows == 3
			}, 15*time.Second, 250*time.Millisecond, "the server stores the rows once the insert completes")
		})
	}
}
