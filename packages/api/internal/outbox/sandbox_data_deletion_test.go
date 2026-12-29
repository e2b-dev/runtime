package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	dbmodule "github.com/e2b-dev/infra/packages/api/internal/db"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// teamsStub serves each cluster's teams two at a time, in the order given, and
// records what the pass asked of it.
type teamsStub struct {
	teams map[uuid.UUID][]uuid.UUID
	// failingAt is, by cluster, the team after which the read fails.
	failingAt map[uuid.UUID]uuid.UUID
	onRead    func()
	afterRead func()

	mu       sync.Mutex
	reads    []uuid.UUID
	deadline time.Time
}

func (s *teamsStub) SandboxDataDeletionTeams(ctx context.Context, clusterID, after uuid.UUID) ([]uuid.UUID, error) {
	if s.onRead != nil {
		s.onRead()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads = append(s.reads, clusterID)
	// A walk that does not end would hang the test until its lane's timeout.
	if len(s.reads) > 1000 {
		panic("the walk of a cluster's teams does not end")
	}
	s.deadline, _ = ctx.Deadline()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if at, fails := s.failingAt[clusterID]; fails && at == after {
		return nil, errors.New("database unavailable")
	}
	teams := s.teams[clusterID]
	from := slices.Index(teams, after) + 1
	if s.afterRead != nil {
		s.afterRead()
	}

	return teams[from:min(from+2, len(teams))], nil
}

func (s *teamsStub) readClusters() []uuid.UUID {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.reads)
}

var testMarkSince = time.Date(2026, 1, 2, 15, 4, 5, 0, time.UTC)

func markedSince(clusters ...uuid.UUID) cfg.SandboxDataDeletionClusterValues {
	values := cfg.SandboxDataDeletionClusterValues{}
	for _, clusterID := range clusters {
		values[clusterID] = cfg.SandboxDataDeletionCluster{MarkSince: testMarkSince}
	}

	return values
}

func TestSandboxDataDeletionSkipsAClusterWithoutMarkSince(t *testing.T) {
	t.Parallel()

	first, unmarked, last := uuid.New(), uuid.New(), uuid.New()
	stub := &teamsStub{teams: map[uuid.UUID][]uuid.UUID{first: {uuid.New()}, unmarked: {uuid.New()}, last: {uuid.New()}}}
	values := markedSince(first, last)
	values[unmarked] = cfg.SandboxDataDeletionCluster{}
	run := runSandboxDataDeletion(t, t.Context(), &sandboxDataDeletionWorker{
		store: stub, flags: &featureflags.Client{}, clusters: []uuid.UUID{first, unmarked, last}, values: values,
	}, time.Now())

	require.NoError(t, run.err)
	assert.NotContains(t, stub.readClusters(), unmarked)
	summaries := run.summaries()
	require.Len(t, summaries, 3)
	assert.Subset(t, summaries[0], map[string]any{"cluster.id": first.String(), "teams_read": int64(1)})
	assert.Subset(t, summaries[1], map[string]any{"cluster.id": unmarked.String(), "mark_since": "unset", "teams_read": int64(0)})
	assert.Subset(t, summaries[2], map[string]any{
		"cluster.id": last.String(), "mark_since": testMarkSince.Format(time.RFC3339Nano), "teams_read": int64(1),
	})
}

func TestSandboxDataDeletionCountsTeamsByMode(t *testing.T) {
	t.Parallel()

	cluster := uuid.New()
	off, dryRun, on, dryRunOnTheCluster, misspelt := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	stub := &teamsStub{teams: map[uuid.UUID][]uuid.UUID{cluster: {off, dryRun, on, dryRunOnTheCluster, misspelt}}}

	// The literals pin the flag's published key and values: a constant that
	// drifts from them must fail this test.
	rules := ldtestdata.DataSource()
	rules.Update(rules.Flag("sandbox-data-deletion-mode").
		Variations(ldvalue.String("disabled"), ldvalue.String("dry_run"), ldvalue.String("enabled"), ldvalue.String("DRY_RUN")).
		FallthroughVariationIndex(0).
		VariationIndexForKey(featureflags.TeamKind, dryRun.String(), 1).
		VariationIndexForKey(featureflags.TeamKind, on.String(), 2).
		VariationIndexForKey(featureflags.TeamKind, misspelt.String(), 3).
		IfMatchContext(featureflags.TeamKind, "key", ldvalue.String(dryRunOnTheCluster.String())).
		AndMatchContext(featureflags.ClusterKind, "key", ldvalue.String(cluster.String())).
		ThenReturnIndex(1))
	assert.Equal(t, "disabled", featureflags.SandboxDataDeletionMode.Fallback(), "a deployment without a flag service serves the fallback")
	client := func(source *ldtestdata.TestDataSource) *featureflags.Client {
		flags, err := featureflags.NewClientWithDatasource(source)
		require.NoError(t, err)
		t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

		return flags
	}

	for _, tt := range []struct {
		name  string
		flags *featureflags.Client
		want  map[string]any
	}{
		{
			name:  "a team counts by the value its flag serves for the team and the cluster, as it is spelt",
			flags: client(rules),
			want:  map[string]any{"teams_read": int64(5), "teams_dry_run": int64(2), "teams_on": int64(1), "teams_unreadable": int64(0)},
		},
		{
			name:  "a team whose flag the flag service does not have counts as unreadable",
			flags: client(ldtestdata.DataSource()),
			want:  map[string]any{"teams_read": int64(5), "teams_dry_run": int64(0), "teams_on": int64(0), "teams_unreadable": int64(5)},
		},
		{
			name:  "so does every team while the flag client has no data",
			flags: &featureflags.Client{},
			want:  map[string]any{"teams_read": int64(5), "teams_dry_run": int64(0), "teams_on": int64(0), "teams_unreadable": int64(5)},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			run := runSandboxDataDeletion(t, t.Context(), &sandboxDataDeletionWorker{
				store: stub, flags: tt.flags, clusters: []uuid.UUID{cluster}, values: markedSince(cluster),
			}, time.Now())

			require.NoError(t, run.err)
			summaries := run.summaries()
			require.Len(t, summaries, 1)
			assert.Subset(t, summaries[0], tt.want)
		})
	}
}

func TestSandboxDataDeletionGoesOnAfterAFailedRead(t *testing.T) {
	t.Parallel()

	failing, cluster := uuid.New(), uuid.New()
	secondOfThree := uuid.New()
	stub := &teamsStub{
		teams:     map[uuid.UUID][]uuid.UUID{failing: {uuid.New(), secondOfThree, uuid.New()}, cluster: {uuid.New()}},
		failingAt: map[uuid.UUID]uuid.UUID{failing: secondOfThree},
	}
	run := runSandboxDataDeletion(t, t.Context(), &sandboxDataDeletionWorker{
		store: stub, flags: &featureflags.Client{}, clusters: []uuid.UUID{failing, cluster}, values: markedSince(failing, cluster),
	}, time.Now())

	require.NoError(t, run.err)
	assert.Equal(t, map[string]uint64{passReachedEnd: 1}, run.results)
	failures := run.logs.FilterLevelExact(zap.ErrorLevel).All()
	require.Len(t, failures, 1)
	assert.Equal(t, failing.String(), failures[0].ContextMap()["cluster.id"])
	summaries := run.summaries()
	require.Len(t, summaries, 2)
	assert.Subset(t, summaries[0], map[string]any{"cluster.id": failing.String(), "result": "failed", "failed_reads": int64(1), "teams_read": int64(2)})
	assert.Subset(t, summaries[1], map[string]any{"cluster.id": cluster.String(), "result": passReachedEnd, "failed_reads": int64(0), "teams_read": int64(1)})
}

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
		cluster := uuid.New()
		stub := &teamsStub{teams: map[uuid.UUID][]uuid.UUID{cluster: {uuid.New()}}}
		outboxRiver, err := New(Dependencies{
			Pool:                db.SqlcClient.Pool(),
			PausedExpiry:        &expirerStub{},
			SandboxDataDeletion: stub,
			FeatureFlags:        modeFlags(t, featureflags.PausedSandboxExpiryDisabled, nil),
			Logger:              logger.NewNopLogger(),
			Telemetry:           telemetry.NewNoopClient(),
			Config: Config{
				MaxWorkers: 1, BacklogInterval: time.Second, PausedExpiryInterval: time.Hour, PausedExpiryBatchSize: 100,
				SandboxDataDeletionClusters: []uuid.UUID{cluster}, SandboxDataDeletionClusterValues: markedSince(cluster),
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

		// The leader's own job can be past its window. One of a period that
		// begins now is not.
		inWindow, err := outboxRiver.Client().Insert(t.Context(), sweepDeletedSandboxDataArgs{Period: time.Now()}, nil)
		require.NoError(t, err)
		for job.ID != inWindow.Job.ID {
			job = awaitCompleted(t, completed, sandboxDataDeletionKind)
		}
		assert.Contains(t, stub.readClusters(), cluster, "a job reads the listed cluster through the store the outbox was given")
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

// passRun is what one run of the job returned to River, the pass durations it
// recorded, counted by result, and what it logged.
type passRun struct {
	err     error
	results map[string]uint64
	logs    *observer.ObservedLogs
}

func (r passRun) summaries() []map[string]any {
	lines := r.logs.FilterMessage("sandbox data deletion: pass").All()
	summaries := make([]map[string]any, len(lines))
	for i, line := range lines {
		summaries[i] = line.ContextMap()
	}

	return summaries
}

func runSandboxDataDeletion(t *testing.T, ctx context.Context, worker *sandboxDataDeletionWorker, period time.Time) passRun {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("github.com/e2b-dev/infra/packages/api/internal/outbox")
	passDuration, err := telemetry.GetHistogram(meter, telemetry.ApiSandboxDataDeletionPassDuration)
	require.NoError(t, err)
	core, logs := observer.New(zap.InfoLevel)
	worker.passDuration, worker.log = passDuration, logger.NewTracedLoggerFromCore(core)

	// River rewrites the scheduled time of a job it hands back or rescues, so
	// the row's times are the present here and only the period is old.
	job := &river.Job[sweepDeletedSandboxDataArgs]{
		JobRow: &rivertype.JobRow{CreatedAt: time.Now(), ScheduledAt: time.Now()},
		Args:   sweepDeletedSandboxDataArgs{Period: period},
	}
	run := passRun{err: worker.Work(ctx, job), results: map[string]uint64{}, logs: logs}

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

		cluster, period := uuid.New(), time.Now().Add(time.Minute-sandboxDataDeletionBudget)
		stub := &teamsStub{}
		run := runSandboxDataDeletion(t, t.Context(), &sandboxDataDeletionWorker{
			store: stub, clusters: []uuid.UUID{cluster}, values: markedSince(cluster),
		}, period)
		require.NoError(t, run.err)
		assert.Equal(t, map[string]uint64{passReachedEnd: 1}, run.results)
		assert.True(t, period.Add(sandboxDataDeletionBudget).Equal(stub.deadline), "a read ends when the window closes")

		// Past the window, and still inside the period.
		late := &teamsStub{}
		run = runSandboxDataDeletion(t, t.Context(), &sandboxDataDeletionWorker{
			store: late, clusters: []uuid.UUID{cluster}, values: markedSince(cluster),
		}, time.Now().Add(-30*time.Second-sandboxDataDeletionBudget))
		require.NoError(t, run.err)
		assert.Equal(t, map[string]uint64{passStale: 1}, run.results)
		assert.Empty(t, late.readClusters())
		assert.Empty(t, run.summaries())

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
		defer cancel()
		clusters := []uuid.UUID{uuid.New(), uuid.New()}
		stub := &teamsStub{onRead: cancel}

		run := runSandboxDataDeletion(t, ctx, &sandboxDataDeletionWorker{store: stub, clusters: clusters, values: markedSince(clusters...)}, time.Now())
		require.NoError(t, run.err, "a job handed back would wait for a replica that lists a cluster")
		assert.Equal(t, map[string]uint64{passStopped: 1}, run.results)
		assert.Equal(t, clusters[:1], stub.readClusters(), "the stop ends the reads")
		assert.Empty(t, run.logs.FilterLevelExact(zap.ErrorLevel).All(), "a read that the stop cut short has not failed")
		summaries := run.summaries()
		require.Len(t, summaries, 2)
		for _, summary := range summaries {
			assert.Subset(t, summary, map[string]any{"result": passStopped, "failed_reads": int64(0)})
		}
	})

	t.Run("a stop ends the flag reads of the page it arrives in", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cluster := uuid.New()
		stub := &teamsStub{teams: map[uuid.UUID][]uuid.UUID{cluster: {uuid.New(), uuid.New()}}, afterRead: cancel}

		run := runSandboxDataDeletion(t, ctx, &sandboxDataDeletionWorker{
			store: stub, flags: &featureflags.Client{}, clusters: []uuid.UUID{cluster}, values: markedSince(cluster),
		}, time.Now())
		require.NoError(t, run.err)
		summaries := run.summaries()
		require.Len(t, summaries, 1)
		assert.Subset(t, summaries[0], map[string]any{"result": passStopped, "teams_read": int64(0), "failed_reads": int64(0)})
	})

	t.Run("a read that the end of the window cut short has not failed", func(t *testing.T) {
		t.Parallel()

		synctest.Test(t, func(t *testing.T) {
			clusters := []uuid.UUID{uuid.New(), uuid.New()}
			stub := &teamsStub{onRead: func() { time.Sleep(sandboxDataDeletionBudget + time.Second) }}

			run := runSandboxDataDeletion(t, t.Context(), &sandboxDataDeletionWorker{store: stub, clusters: clusters, values: markedSince(clusters...)}, time.Now())
			require.NoError(t, run.err)
			assert.Equal(t, map[string]uint64{passStale: 1}, run.results)
			assert.Equal(t, clusters[:1], stub.readClusters(), "the end of the window ends the reads")
			assert.Empty(t, run.logs.FilterLevelExact(zap.ErrorLevel).All())
			summaries := run.summaries()
			require.Len(t, summaries, 2)
			for _, summary := range summaries {
				assert.Subset(t, summary, map[string]any{"result": passStale, "failed_reads": int64(0)})
			}
		})
	})
}
