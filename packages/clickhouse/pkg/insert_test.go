package clickhouse_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chconfig "github.com/e2b-dev/infra/packages/clickhouse/pkg"
	chevents "github.com/e2b-dev/infra/packages/clickhouse/pkg/events"
	"github.com/e2b-dev/infra/packages/clickhouse/pkg/hoststats"
	sharedevents "github.com/e2b-dev/infra/packages/shared/pkg/events"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
)

type refusingConn struct {
	driver.Conn

	err error
}

func (c refusingConn) PrepareBatch(context.Context, string, ...driver.PrepareBatchOption) (driver.Batch, error) {
	return nil, c.err
}

// Any PrepareBatch failure may be retried, since no row was sent; the same
// failure from Send can follow a partial commit, so a retry would duplicate rows.
func TestIsRetryableInsertError(t *testing.T) {
	t.Parallel()

	prepare := func(err error) error {
		_, err = chconfig.PrepareBatch(t.Context(), refusingConn{err: err}, "INSERT INTO t")

		return fmt.Errorf("error preparing batch: %w", err)
	}
	tooManyQueries := &proto.Exception{Code: 202, Message: "Too many simultaneous queries"}
	writeTimeout := &net.OpError{Op: "write", Net: "tcp", Err: os.ErrDeadlineExceeded}

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "too many simultaneous queries in prepare", err: prepare(tooManyQueries), want: true},
		{name: "too many parts in prepare", err: prepare(&proto.Exception{Code: 252}), want: true},
		{name: "other server error in prepare", err: prepare(&proto.Exception{Code: 241}), want: true},
		{name: "network error in prepare", err: prepare(errors.New("connection reset")), want: true},
		{name: "write timeout in prepare", err: prepare(writeTimeout), want: true},
		{name: "deadline in prepare", err: prepare(context.DeadlineExceeded), want: true},
		{name: "too many simultaneous queries in send", err: fmt.Errorf("error sending batch: %w", tooManyQueries), want: false},
		{name: "deadline in send", err: fmt.Errorf("error sending batch: %w", context.DeadlineExceeded), want: false},
		{name: "write timeout in send", err: fmt.Errorf("error sending batch: %w", writeTimeout), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, chconfig.IsRetryableInsertError(tt.err))
		})
	}
}

func TestInsertSettingsTargeting(t *testing.T) {
	t.Parallel()
	ff, source := insertTestFlags(t)
	source.Update(source.Flag(featureflags.ClickhouseAsyncInsertFlag.Key()).IfMatchContext(featureflags.BatcherKind, "key", ldvalue.String("sandbox-events")).ThenReturn(true).FallthroughVariation(false))
	source.Update(source.Flag(featureflags.ClickhouseWaitForAsyncInsertFlag.Key()).IfMatchContext(featureflags.BatcherKind, "key", ldvalue.String("sandbox-host-stats")).ThenReturn(false).FallthroughVariation(true))
	require.Equal(t, clickhouse.Settings{"async_insert": 1, "wait_for_async_insert": 1}, chconfig.InsertSettings(t.Context(), ff, "sandbox-events", nil))
	fallback := clickhouse.Settings{"async_insert": 1}
	require.Equal(t, clickhouse.Settings{"async_insert": 0, "wait_for_async_insert": 0}, chconfig.InsertSettings(t.Context(), ff, "sandbox-host-stats", fallback))
	require.Equal(t, clickhouse.Settings{"async_insert": 1}, fallback)
	source.Update(source.Flag(featureflags.ClickhouseAsyncInsertFlag.Key()).VariationForAll(false))
	source.Update(source.Flag(featureflags.ClickhouseWaitForAsyncInsertFlag.Key()).VariationForAll(false))
	require.Equal(t, clickhouse.Settings{"async_insert": 0, "wait_for_async_insert": 0}, chconfig.InsertSettings(t.Context(), ff, "sandbox-events", nil))
}

func TestInsertSettingsFallbacks(t *testing.T) {
	t.Parallel()
	ff, source := insertTestFlags(t)
	for _, invalid := range []bool{false, true} {
		if invalid {
			source.Update(source.Flag(featureflags.ClickhouseAsyncInsertFlag.Key()).ValueForAll(ldvalue.String("invalid boolean")))
		}
		require.Equal(t, clickhouse.Settings{"wait_for_async_insert": 1}, chconfig.InsertSettings(t.Context(), ff, "sandbox-events", nil))
		for _, writer := range []string{"sandbox-host-stats", "webhook-deliveries"} {
			require.Equal(t, clickhouse.Settings{"async_insert": 1, "wait_for_async_insert": 1}, chconfig.InsertSettings(t.Context(), ff, writer, clickhouse.Settings{"async_insert": 1}))
		}
	}
	source.Update(source.Flag(featureflags.ClickhouseWaitForAsyncInsertFlag.Key()).VariationForAll(false))
	require.Equal(t, clickhouse.Settings{"wait_for_async_insert": 0}, chconfig.InsertSettings(t.Context(), ff, "sandbox-events", nil))
	require.Nil(t, chconfig.InsertSettings(t.Context(), nil, "sandbox-events", nil))
}

func TestInsertSettingsBusyTimeout(t *testing.T) {
	t.Parallel()
	ff, source := insertTestFlags(t)
	flag := featureflags.ClickhouseAsyncInsertBusyTimeoutMaxMsFlag
	const setting = "async_insert_busy_timeout_max_ms"
	require.NotContains(t, chconfig.InsertSettings(t.Context(), ff, "sandbox-events", nil), setting)
	source.Update(source.Flag(flag.Key()).Variations(ldvalue.Int(1500), ldvalue.Int(0)).IfMatchContext(featureflags.BatcherKind, "key", ldvalue.String("sandbox-host-stats")).ThenReturnIndex(0).FallthroughVariationIndex(1))
	require.Equal(t, 1500, chconfig.InsertSettings(t.Context(), ff, "sandbox-host-stats", nil)[setting])
	require.NotContains(t, chconfig.InsertSettings(t.Context(), ff, "sandbox-events", nil), setting)
	half := int(chconfig.InsertTimeout.Milliseconds()) / 2
	source.Update(source.Flag(flag.Key()).ValueForAll(ldvalue.Int(half)))
	require.Equal(t, half, chconfig.InsertSettings(t.Context(), ff, "sandbox-host-stats", nil)[setting])
	for _, ms := range []int{-1, half + 1} {
		source.Update(source.Flag(flag.Key()).ValueForAll(ldvalue.Int(ms)))
		require.NotContains(t, chconfig.InsertSettings(t.Context(), ff, "sandbox-host-stats", nil), setting)
	}
}

func insertTestFlags(t *testing.T) (*featureflags.Client, *ldtestdata.TestDataSource) {
	t.Helper()
	source := ldtestdata.DataSource()
	ff, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ff.Close(context.WithoutCancel(t.Context()))) })

	return ff, source
}

type insertCaptureConn struct {
	driver.Conn

	contexts chan context.Context
}

// PrepareBatch records the insert context, then fails the batch at Append. A
// PrepareBatch failure would be retried, and each retry would record another
// context, so a pass could read the previous pass's retry instead of its own
// flush. An Append failure is not retried, so each push records one context.
func (c *insertCaptureConn) PrepareBatch(ctx context.Context, _ string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	// The writer cancels its insert context when the attempt returns.
	c.contexts <- context.WithoutCancel(ctx)

	return appendFailingBatch{}, nil
}

type appendFailingBatch struct {
	driver.Batch
}

func (appendFailingBatch) Append(...any) error { return errors.New("intentional append failure") }
func (appendFailingBatch) Close() error        { return nil }

// Run against an isolated ClickHouse server. Each subtest creates its own table.
func TestInsertWritersClickHouse(t *testing.T) {
	t.Parallel()
	dsn := os.Getenv("CLICKHOUSE_INSERT_TEST_DSN")
	if dsn == "" {
		t.Skip("set CLICKHOUSE_INSERT_TEST_DSN to an isolated ClickHouse server")
	}
	for _, writer := range []string{"sandbox-events", "sandbox-host-stats"} {
		t.Run(writer, func(t *testing.T) {
			t.Parallel()
			ff, source := insertTestFlags(t)
			source.Update(source.Flag(featureflags.ClickhouseBatcherMaxBatchSize.Key()).ValueForAll(ldvalue.Int(1)))
			source.Update(source.Flag(featureflags.ClickhouseAsyncInsertBusyTimeoutMaxMsFlag.Key()).ValueForAll(ldvalue.Int(1500)))
			captured := &insertCaptureConn{contexts: make(chan context.Context, 2)}
			var push func() error
			var closeWriter func() error
			if writer == "sandbox-events" {
				d, err := chevents.NewDefaultClickhouseSandboxEventsDelivery(t.Context(), captured, ff, writer)
				require.NoError(t, err)
				push = func() error { return d.Publish(t.Context(), "", sharedevents.SandboxEvent{}) }
				closeWriter = func() error { return d.Close(t.Context()) }
			} else {
				d, err := hoststats.NewDefaultClickhouseHostStatsDelivery(t.Context(), captured, ff, writer)
				require.NoError(t, err)
				push = func() error { return d.Push(hoststats.SandboxHostStat{}) }
				closeWriter = func() error { return d.Close(t.Context()) }
			}
			t.Cleanup(func() { require.NoError(t, closeWriter()) })
			opts, err := clickhouse.ParseDSN(dsn)
			require.NoError(t, err)
			// Contradictory DSN defaults ensure the writer's per-query values win.
			opts.Settings = clickhouse.Settings{"async_insert": 0, "wait_for_async_insert": 0}
			conn, err := clickhouse.Open(opts)
			require.NoError(t, err)
			defer conn.Close()
			table := "insert_probe_" + writer[len("sandbox-"):]
			if writer == "sandbox-host-stats" {
				table = "insert_probe_host_stats"
			}
			require.NoError(t, conn.Exec(t.Context(), "CREATE TABLE "+table+" (v UInt64) ENGINE=MergeTree ORDER BY tuple()"))
			defer conn.Exec(context.WithoutCancel(t.Context()), "DROP TABLE "+table)
			for _, enabled := range []bool{true, false} {
				source.Update(source.Flag(featureflags.ClickhouseAsyncInsertFlag.Key()).VariationForAll(enabled))
				require.NoError(t, push())
				var ctx context.Context
				select {
				case ctx = <-captured.contexts:
				case <-time.After(5 * time.Second):
					require.Fail(t, "writer did not flush")
				}
				var async, wait bool
				var busyTimeoutMaxMs uint64
				require.NoError(t, conn.QueryRow(ctx, "SELECT getSetting('async_insert'), getSetting('wait_for_async_insert'), toUInt64(getSetting('async_insert_busy_timeout_max_ms'))").Scan(&async, &wait, &busyTimeoutMaxMs))
				require.Equal(t, enabled, async)
				require.True(t, wait)
				require.Equal(t, uint64(1500), busyTimeoutMaxMs)
				batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table, driver.WithReleaseConnection())
				require.NoError(t, err)
				defer batch.Close()
				require.NoError(t, batch.Append(uint64(7)))
				require.NoError(t, batch.Send())
			}
			// Wait out the batcher's retry backoffs: a retried flush records a
			// second context for one push.
			select {
			case <-captured.contexts:
				require.Fail(t, "writer retried a flush, so a pass may have read another pass's context")
			case <-time.After(1500 * time.Millisecond):
			}
			var rows uint64
			require.NoError(t, conn.QueryRow(t.Context(), "SELECT count() FROM "+table).Scan(&rows))
			require.Equal(t, uint64(2), rows, "acknowledged inserts must be immediately visible")
		})
	}
}
