package outbox

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	dbmodule "github.com/e2b-dev/infra/packages/api/internal/db"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// awaitCompleted returns the first job of kind that completes.
func awaitCompleted(t *testing.T, completed <-chan *river.Event, kind string) *rivertype.JobRow {
	t.Helper()

	timeout := time.After(30 * time.Second)
	for {
		select {
		case event := <-completed:
			if event.Job.Kind == kind {
				return event.Job
			}
		case <-timeout:
			require.Failf(t, "no job completed", "no %s job completed", kind)

			return nil
		}
	}
}

// sandboxDataDeletionRows counts the job rows of the pass's kind and the rows
// of its queue. River writes a queue's row when a replica starts to work it.
func sandboxDataDeletionRows(t *testing.T, pool *pgxpool.Pool) (jobs, queues int) {
	t.Helper()

	require.NoError(t, pool.QueryRow(t.Context(),
		"SELECT count(*) FROM "+dbmodule.RiverSchema+".river_job WHERE kind = $1", sandboxDataDeletionKind).Scan(&jobs))
	require.NoError(t, pool.QueryRow(t.Context(),
		"SELECT count(*) FROM "+dbmodule.RiverSchema+".river_queue WHERE name = $1", sandboxDataDeletionQueue).Scan(&queues))

	return jobs, queues
}

func TestSandboxDataDeletionRunsOnlyWithAListedCluster(t *testing.T) {
	t.Parallel()

	t.Run("with a list, a job is made on start and worked on its own queue", func(t *testing.T) {
		t.Parallel()

		db := testutils.SetupDatabase(t)
		outboxRiver, err := New(Dependencies{
			Pool:         db.SqlcClient.Pool(),
			PausedExpiry: &expirerStub{},
			FeatureFlags: modeFlags(t, featureflags.PausedSandboxExpiryDisabled, nil),
			Logger:       logger.NewNopLogger(),
			Telemetry:    telemetry.NewNoopClient(),
			Config: Config{
				MaxWorkers: 1, BacklogInterval: time.Second, PausedExpiryInterval: time.Hour, PausedExpiryBatchSize: 100,
				SandboxDataDeletionClusters: []uuid.UUID{uuid.New()},
			},
		})
		require.NoError(t, err)

		completed, cancelSubscription := outboxRiver.client.Subscribe(river.EventKindJobCompleted)
		defer cancelSubscription()
		expiryCompleted, cancelExpirySubscription := outboxRiver.client.Subscribe(river.EventKindJobCompleted)
		defer cancelExpirySubscription()

		require.NoError(t, outboxRiver.Start(t.Context()))
		t.Cleanup(func() { require.NoError(t, outboxRiver.Stop(context.WithoutCancel(t.Context()))) })

		job := awaitCompleted(t, completed, sandboxDataDeletionKind)
		assert.Equal(t, sandboxDataDeletionQueue, job.Queue)
		var args sweepDeletedSandboxDataArgs
		require.NoError(t, json.Unmarshal(job.EncodedArgs, &args))
		assert.True(t, args.Period.Equal(args.Period.Truncate(sandboxDataDeletionPeriod)), "the job's period starts on a mark")
		assert.False(t, args.Period.After(time.Now()), "the job's period has begun")
		assert.WithinDuration(t, time.Now(), args.Period, sandboxDataDeletionPeriod+time.Minute, "the job is of the period it was made in")
		jobs, queues := sandboxDataDeletionRows(t, db.SqlcClient.Pool())
		assert.GreaterOrEqual(t, jobs, 1, "job rows of the kind: a tick past a mark adds the next period's")
		assert.Equal(t, 1, queues, "rows of the queue")
		// The pass is scheduled beside the expiry sweep, not in its place, and
		// River inserts the jobs a leader makes on start together.
		expiry := awaitCompleted(t, expiryCompleted, expirePausedSandboxesKind)
		assert.WithinDuration(t, expiry.ScheduledAt, job.ScheduledAt, time.Second, "the job was made when the leader started")
	})

	t.Run("with none, no job of the kind is made and its queue is not worked", func(t *testing.T) {
		t.Parallel()

		db := testutils.SetupDatabase(t)
		outboxRiver, err := New(Dependencies{
			Pool:         db.SqlcClient.Pool(),
			PausedExpiry: &expirerStub{},
			FeatureFlags: modeFlags(t, featureflags.PausedSandboxExpiryDisabled, nil),
			Logger:       logger.NewNopLogger(),
			Telemetry:    telemetry.NewNoopClient(),
			Config:       Config{MaxWorkers: 1, BacklogInterval: time.Second, PausedExpiryInterval: time.Hour, PausedExpiryBatchSize: 100},
		})
		require.NoError(t, err)

		completed, cancelSubscription := outboxRiver.client.Subscribe(river.EventKindJobCompleted)
		defer cancelSubscription()

		require.NoError(t, outboxRiver.Start(t.Context()))
		t.Cleanup(func() { require.NoError(t, outboxRiver.Stop(context.WithoutCancel(t.Context()))) })

		// River inserts the jobs a leader makes on start together, so the expiry
		// sweep's job shows that this replica's whole schedule has been inserted.
		awaitCompleted(t, completed, expirePausedSandboxesKind)
		jobs, queues := sandboxDataDeletionRows(t, db.SqlcClient.Pool())
		assert.Zero(t, jobs, "job rows of the kind")
		assert.Zero(t, queues, "rows of the queue")
	})
}

func TestSandboxDataDeletionIsOnePerPeriod(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	// This replica lists no cluster. It has the worker all the same, or River
	// would refuse the inserts.
	outboxRiver, err := New(Dependencies{Pool: db.SqlcClient.Pool(), Config: Config{MaxWorkers: 1, BacklogInterval: time.Second}})
	require.NoError(t, err)

	period := time.Now().UTC().Truncate(sandboxDataDeletionPeriod)
	insert := func(period time.Time) *rivertype.JobInsertResult {
		inserted, err := outboxRiver.Client().Insert(t.Context(), sweepDeletedSandboxDataArgs{Period: period}, nil)
		require.NoError(t, err)

		return inserted
	}

	first := insert(period)
	require.False(t, first.UniqueSkippedAsDuplicate)
	assert.True(t, insert(period).UniqueSkippedAsDuplicate, "a second job of the same period is skipped")
	assert.False(t, insert(period.Add(sandboxDataDeletionPeriod)).UniqueSkippedAsDuplicate,
		"the next period gets its job while the one before is unfinished")

	_, err = db.SqlcClient.Pool().Exec(t.Context(),
		"UPDATE "+dbmodule.RiverSchema+".river_job SET state = 'completed', finalized_at = now() WHERE id = $1", first.Job.ID)
	require.NoError(t, err)
	assert.True(t, insert(period).UniqueSkippedAsDuplicate, "a completed job still holds its period")

	_, err = db.SqlcClient.Pool().Exec(t.Context(),
		"UPDATE "+dbmodule.RiverSchema+".river_job SET state = 'cancelled' WHERE id = $1", first.Job.ID)
	require.NoError(t, err)
	assert.True(t, insert(period).UniqueSkippedAsDuplicate, "a cancelled job still holds its period")
}

// The schedule ticks a second into each period, so that the period a tick
// names is its own also when the tick runs a little early or late.
func TestSandboxDataDeletionSchedule(t *testing.T) {
	t.Parallel()

	mark := time.Date(2026, 1, 2, 12, 5, 0, 0, time.UTC)
	for _, current := range []time.Time{mark.Add(-100 * time.Second), mark.Add(-time.Millisecond), mark.Add(-sandboxDataDeletionPeriod + time.Second)} {
		assert.Equal(t, mark.Add(time.Second), sandboxDataDeletionSchedule{}.Next(current), current)
	}
	assert.Equal(t, mark.Add(sandboxDataDeletionPeriod+time.Second), sandboxDataDeletionSchedule{}.Next(mark.Add(time.Second)))

	made, _ := newSweepDeletedSandboxData()
	period := made.(sweepDeletedSandboxDataArgs).Period
	assert.Equal(t, time.UTC, period.Location())
	assert.True(t, period.Equal(period.Truncate(sandboxDataDeletionPeriod)))
	assert.False(t, period.After(time.Now()), "the period has begun")
	assert.Less(t, time.Since(period), sandboxDataDeletionPeriod+time.Second, "and it is the present one")
}

// passRun is what one run of the job returned to River and the pass durations
// it recorded, counted by result.
type passRun struct {
	err     error
	results map[string]uint64
}

func runSandboxDataDeletion(t *testing.T, ctx context.Context, period time.Time) passRun {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("github.com/e2b-dev/infra/packages/api/internal/outbox")
	passDuration, err := telemetry.GetHistogram(meter, telemetry.ApiSandboxDataDeletionPassDuration)
	require.NoError(t, err)

	// River rewrites the scheduled time of a job it hands back or rescues, so
	// the row's times are the present here and only the period is old.
	job := &river.Job[sweepDeletedSandboxDataArgs]{
		JobRow: &rivertype.JobRow{CreatedAt: time.Now(), ScheduledAt: time.Now()},
		Args:   sweepDeletedSandboxDataArgs{Period: period},
	}
	run := passRun{err: (&sandboxDataDeletionWorker{passDuration: passDuration}).Work(ctx, job), results: map[string]uint64{}}

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.WithoutCancel(ctx), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			for _, dp := range m.Data.(metricdata.Histogram[int64]).DataPoints {
				result, _ := dp.Attributes.Value("result")
				run.results[result.AsString()] += dp.Count
			}
		}
	}

	return run
}

func TestSandboxDataDeletionJobEndsItself(t *testing.T) {
	t.Parallel()

	t.Run("a job works only inside the window of its period", func(t *testing.T) {
		t.Parallel()

		run := runSandboxDataDeletion(t, t.Context(), time.Now().Add(time.Minute-sandboxDataDeletionBudget))
		require.NoError(t, run.err)
		assert.Equal(t, map[string]uint64{passReachedEnd: 1}, run.results)

		// Past the window, and still inside the period.
		run = runSandboxDataDeletion(t, t.Context(), time.Now().Add(-30*time.Second-sandboxDataDeletionBudget))
		require.NoError(t, run.err)
		assert.Equal(t, map[string]uint64{passStale: 1}, run.results)

		// A window that closes between the check and the pass.
		closed, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer cancel()
		assert.Equal(t, passStale, (&sandboxDataDeletionWorker{}).pass(closed))
	})

	t.Run("its timeout is above the budget and under the rescue time", func(t *testing.T) {
		t.Parallel()

		timeout := (&sandboxDataDeletionWorker{}).Timeout(nil)
		assert.Greater(t, timeout, sandboxDataDeletionBudget, "River must not cancel a pass before its window closes")
		assert.Less(t, timeout, rescueStuckJobsAfter)
		assert.Less(t, sandboxDataDeletionBudget, sandboxDataDeletionPeriod, "the jobs of two periods must not work at once")
	})

	t.Run("a pass that a stop cut short completes", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		run := runSandboxDataDeletion(t, ctx, time.Now())
		require.NoError(t, run.err, "a job handed back would wait for a replica that lists a cluster")
		assert.Equal(t, map[string]uint64{passStopped: 1}, run.results)
	})
}
