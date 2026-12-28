package outbox

import (
	"context"
	"errors"
	"time"

	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/e2b-dev/infra/packages/shared/pkg/sharedriver"
)

const (
	sandboxDataDeletionKind = "sweep_deleted_sandbox_data"
	sandboxDataDeletionID   = "sweep-deleted-sandbox-data"
	// Only a replica that lists a cluster works this queue, so one that lists
	// none, or that does not know the kind, never fetches the job.
	sandboxDataDeletionQueue = "sandbox_data_deletion"

	sandboxDataDeletionPeriod = 5 * time.Minute
	// A job works only this long after its period began, so the jobs of two
	// periods never work at once, whichever leaders made them, while the
	// replicas' clocks agree to within a minute.
	sandboxDataDeletionBudget = 4 * time.Minute
)

// sweepDeletedSandboxDataArgs names the period a job belongs to: the start of
// a sandboxDataDeletionPeriod on the UTC clock.
type sweepDeletedSandboxDataArgs struct {
	Period time.Time `json:"period"`
}

func (sweepDeletedSandboxDataArgs) Kind() string { return sandboxDataDeletionKind }

func (sweepDeletedSandboxDataArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{
		Queue: sandboxDataDeletionQueue,
		// One job per period, whatever became of it.
		UniqueOpts: sharedriver.UniqueByArgsEver,
	}
}

// sandboxDataDeletionSchedule ticks a second after each period begins, so a
// tick that runs a little early or late still names its own period.
type sandboxDataDeletionSchedule struct{}

func (sandboxDataDeletionSchedule) Next(current time.Time) time.Time {
	return current.Truncate(sandboxDataDeletionPeriod).Add(sandboxDataDeletionPeriod + time.Second)
}

func newSweepDeletedSandboxData() (river.JobArgs, *river.InsertOpts) {
	return sweepDeletedSandboxDataArgs{Period: time.Now().UTC().Truncate(sandboxDataDeletionPeriod)}, nil
}

type sandboxDataDeletionWorker struct {
	river.WorkerDefaults[sweepDeletedSandboxDataArgs]

	passDuration metric.Int64Histogram
}

// Pass results, the result attribute of the pass duration.
const (
	passReachedEnd = "reached_end"
	passStopped    = "stopped"
	passStale      = "stale"
)

// Work never returns an error. A job that a stop cut short completes too: a
// job handed back would wait for a replica that lists a cluster, and a rollout
// can leave none.
func (w *sandboxDataDeletionWorker) Work(ctx context.Context, job *river.Job[sweepDeletedSandboxDataArgs]) error {
	start := time.Now()
	result := passStale
	if deadline := job.Args.Period.Add(sandboxDataDeletionBudget); start.Before(deadline) {
		passCtx, cancel := context.WithDeadline(ctx, deadline)
		result = w.pass(passCtx)
		cancel()
	}
	w.passDuration.Record(context.WithoutCancel(ctx), time.Since(start).Milliseconds(),
		metric.WithAttributes(attribute.String("result", result)))

	return nil
}

// pass has nothing to read or decide: it reports only how its context stands.
func (*sandboxDataDeletionWorker) pass(ctx context.Context) string {
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		return passStopped
	case ctx.Err() != nil:
		return passStale
	default:
		return passReachedEnd
	}
}

// River's own limit for one attempt is a minute. A job ends its work when its
// window closes, so this only has to be above the budget and under the rescue
// time.
func (*sandboxDataDeletionWorker) Timeout(*river.Job[sweepDeletedSandboxDataArgs]) time.Duration {
	return sandboxDataDeletionPeriod
}
