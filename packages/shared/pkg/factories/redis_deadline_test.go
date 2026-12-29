package factories

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

func newDeadlineClient(t *testing.T) (server *redis.Client, client redis.UniversalClient) {
	t.Helper()

	server, ok := redis_utils.SetupContainerInstance(t).(*redis.Client)
	require.True(t, ok)
	client, closeAll, err := NewRedisClientWithDeadlines(t.Context(), RedisConfig{RedisURL: server.Options().Addr})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, closeAll()) })

	return server, client
}

// Only a marked context's deadline ends the wait for a reply. Every other command of
// the client waits as before.
func TestRedisDeadline_EndsOnlyMarkedCommands(t *testing.T) {
	t.Parallel()

	server, client := newDeadlineClient(t)
	marked := WithRedisDeadline(t.Context())
	require.NoError(t, client.Set(marked, "key", "value", 0).Err())
	pipe := client.Pipeline()
	got, missing := pipe.Get(marked, "key"), pipe.Get(marked, "missing")
	_, err := pipe.Exec(marked)
	require.ErrorIs(t, err, redis.Nil)
	assert.Equal(t, "value", got.Val())
	require.ErrorIs(t, missing.Err(), redis.Nil)
	require.NoError(t, server.Do(t.Context(), "CLIENT", "PAUSE", 60000, "WRITE").Err())
	const limit = 200 * time.Millisecond
	limited := func(ctx context.Context, run func(ctx context.Context) error) error {
		ctx, cancel := context.WithTimeout(ctx, limit)
		defer cancel()

		return run(ctx)
	}
	set := func(ctx context.Context) error { return client.Set(ctx, "key", "late", 0).Err() }
	unmarked := make(chan error, 1)
	go func() {
		unmarked <- limited(t.Context(), func(ctx context.Context) error { return client.Append(ctx, "key", "late").Err() })
	}()
	// Nothing else here appends. The server lists a command also while it holds it back.
	require.Eventually(t, func() bool {
		clients, err := server.ClientList(t.Context()).Result()

		return err == nil && strings.Contains(clients, " cmd=append ")
	}, 10*time.Second, 5*time.Millisecond, "the server has the unmarked command")
	require.Error(t, limited(marked, set))
	require.Error(t, limited(marked, func(ctx context.Context) error {
		pipe := client.Pipeline()
		pipe.Set(ctx, "key", "late", 0)
		_, err := pipe.Exec(ctx)

		return err
	}))
	// The server had it before the others were sent, and it still waits for the answer.
	select {
	case err := <-unmarked:
		require.Fail(t, "the unmarked command ended before the server answered", "%v", err)
	default:
	}
	require.NoError(t, server.Do(t.Context(), "CLIENT", "UNPAUSE").Err())
	require.NoError(t, <-unmarked)
}

// Sent through two clients, a transaction would lose its conflict check, and on the
// first client alone its deadline.
func TestRedisDeadline_RefusesTransactions(t *testing.T) { //nolint:tparallel // the server is paused for the subtests
	t.Parallel()

	server, client := newDeadlineClient(t)
	marked := WithRedisDeadline(t.Context())
	require.NoError(t, client.Set(marked, "key", "one", 0).Err())

	err := client.Watch(marked, func(tx *redis.Tx) error {
		_, err := tx.TxPipelined(marked, func(pipe redis.Pipeliner) error {
			return pipe.Set(marked, "key", "stale", 0).Err()
		})

		return err
	}, "key")
	require.ErrorIs(t, err, errDeadlineTransaction)

	require.NoError(t, server.Do(t.Context(), "CLIENT", "PAUSE", 60000, "WRITE").Err())
	var set *redis.StatusCmd
	_, err = client.TxPipelined(marked, func(pipe redis.Pipeliner) error {
		set = pipe.Set(marked, "key", "stale", 0)

		return nil
	})
	require.ErrorIs(t, err, errDeadlineTransaction)
	require.ErrorIs(t, set.Err(), errDeadlineTransaction)
	for _, name := range []string{"WATCH", "MULTI", "EXEC", "DISCARD", "UNWATCH"} { //nolint:paralleltest // as above
		t.Run(name, func(t *testing.T) {
			require.ErrorIs(t, client.Do(marked, name, "key").Err(), errDeadlineTransaction)
		})
	}
	require.NoError(t, server.Do(t.Context(), "CLIENT", "UNPAUSE").Err())
	assert.Equal(t, "one", client.Get(t.Context(), "key").Val())

	err = client.Watch(t.Context(), func(tx *redis.Tx) error {
		require.NoError(t, client.Set(t.Context(), "key", "two", 0).Err())
		_, err := tx.TxPipelined(t.Context(), func(pipe redis.Pipeliner) error {
			return pipe.Set(t.Context(), "key", "stale", 0).Err()
		})

		return err
	}, "key")
	require.ErrorIs(t, err, redis.TxFailedErr)
	assert.Equal(t, "two", client.Get(t.Context(), "key").Val())
}

func TestRedisDeadline_ObservesACommandOnce(t *testing.T) { //nolint:paralleltest // replaces the process-wide telemetry providers
	spans, reader := tracetest.NewSpanRecorder(), sdkmetric.NewManualReader()
	tracers, meters := otel.GetTracerProvider(), otel.GetMeterProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() {
		otel.SetTracerProvider(tracers)
		otel.SetMeterProvider(meters)
	})
	server, client := newDeadlineClient(t)
	pool := server.Options().Addr

	// Only this test's commands ask for a missing key, so "nil" leaves out those that
	// open a connection.
	samples := func() map[string]uint64 {
		var data metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(t.Context(), &data))
		counts := map[string]uint64{}
		for _, scope := range data.ScopeMetrics {
			for _, metric := range scope.Metrics {
				histogram, ok := metric.Data.(metricdata.Histogram[float64])
				if !ok || metric.Name != "db.client.connections.use_time" {
					continue
				}
				for _, point := range histogram.DataPoints {
					if status, _ := point.Attributes.Value(attribute.Key("status")); status.AsString() == "nil" {
						name, _ := point.Attributes.Value(attribute.Key("pool.name"))
						counts[name.AsString()] += point.Count
					}
				}
			}
		}

		return counts
	}
	gets := func() (n int) {
		for _, span := range spans.Ended() {
			if span.Name() == "get" {
				n++
			}
		}

		return n
	}

	require.ErrorIs(t, client.Get(t.Context(), "missing").Err(), redis.Nil)
	assert.Equal(t, 1, gets())
	assert.Equal(t, map[string]uint64{pool: 1}, samples())
	require.ErrorIs(t, client.Get(WithRedisDeadline(t.Context()), "missing").Err(), redis.Nil)
	assert.Equal(t, 2, gets())
	assert.Equal(t, map[string]uint64{pool: 1, pool + "/deadline": 1}, samples())
}

// An address can come with credentials, and metrics and errors are read by more people
// than those are for.
func TestRedisClients_LeaveCredentialsOutOfMetricsAndErrors(t *testing.T) { //nolint:paralleltest // replaces the process-wide meter provider
	ordinary := func(ctx context.Context, config RedisConfig) (redis.UniversalClient, func() error, error) {
		client, err := NewRedisClient(ctx, config)
		if err != nil {
			return nil, nil, err
		}

		return client, client.Close, nil
	}
	for name, tt := range map[string]struct { //nolint:paralleltest // replaces the process-wide meter provider
		config  RedisConfig
		refused bool
	}{
		"a URL":                           {config: RedisConfig{RedisURL: "rediss://a-user:a-secret@localhost:1/0"}},
		"a URL that cannot be parsed":     {config: RedisConfig{RedisURL: "rediss://a-user:a-secret#@localhost:1/0"}, refused: true},
		"an address with credentials":     {config: RedisConfig{RedisURL: "a-user:a-secret@localhost:1"}, refused: true},
		"a cluster address":               {config: RedisConfig{RedisClusterURL: "localhost:1", RedisPassword: "a-secret", RedisTLSEnabled: true}},
		"a cluster URL":                   {config: RedisConfig{RedisClusterURL: "rediss://a-user:a-secret@localhost:1/0"}, refused: true},
		"a cluster URL and TLS":           {config: RedisConfig{RedisClusterURL: "redis://a-user:a-secret@localhost:1", RedisTLSEnabled: true}, refused: true},
		"a cluster address with a secret": {config: RedisConfig{RedisClusterURL: "a-user:a-secret@localhost:1"}, refused: true},
	} {
		for kind, create := range map[string]func(ctx context.Context, config RedisConfig) (redis.UniversalClient, func() error, error){
			"the ordinary client": ordinary, "the client with deadlines": NewRedisClientWithDeadlines,
		} {
			t.Run(name+" for "+kind, func(t *testing.T) { //nolint:paralleltest // replaces the process-wide meter provider
				reader, meters := sdkmetric.NewManualReader(), otel.GetMeterProvider()
				otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
				t.Cleanup(func() { otel.SetMeterProvider(meters) })

				tt.config.LazyConnect = true
				client, closeAll, err := create(t.Context(), tt.config)
				seen := []string{fmt.Sprint(err)}
				if tt.refused {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					defer closeAll() //nolint:errcheck // Nothing was connected.
					for _, ctx := range []context.Context{t.Context(), WithRedisDeadline(t.Context())} {
						err := client.Get(ctx, "key").Err()
						require.Error(t, err)
						seen = append(seen, err.Error())
					}
				}

				var data metricdata.ResourceMetrics
				require.NoError(t, reader.Collect(t.Context(), &data))
				metrics := fmt.Sprintf("%+v", data)
				if !tt.refused {
					assert.Contains(t, metrics, "localhost:1")
					assert.Equal(t, kind == "the client with deadlines", strings.Contains(metrics, "localhost:1/deadline"))
				}
				for _, text := range append(seen, metrics) {
					assert.NotContains(t, text, "a-secret")
					assert.NotContains(t, text, "a-user")
				}
			})
		}
	}
}
