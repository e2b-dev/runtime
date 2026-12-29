package outbox

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/riverqueue/river"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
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

// sandboxDataDeletionStore is the API side of the pass: the handlers' store.
type sandboxDataDeletionStore interface {
	// SandboxDataDeletionTeams returns the next live teams of a cluster after
	// the given team, by ID, and none after the last. The all-zero cluster ID
	// is the API's own cluster, whose teams store no cluster.
	SandboxDataDeletionTeams(ctx context.Context, clusterID, after uuid.UUID) ([]uuid.UUID, error)
}

type sandboxDataDeletionWorker struct {
	river.WorkerDefaults[sweepDeletedSandboxDataArgs]

	store        sandboxDataDeletionStore
	flags        *featureflags.Client
	clusters     []uuid.UUID
	values       cfg.SandboxDataDeletionClusterValues
	passDuration metric.Int64Histogram
	log          logger.Logger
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

// pass takes the listed clusters in the list's order and writes one summary
// line for each. A team's mode is only counted: nothing acts on it.
func (w *sandboxDataDeletionWorker) pass(ctx context.Context) string {
	for _, clusterID := range w.clusters {
		var counts teamCounts
		markSince := zap.String("mark_since", "unset")
		// Without a mark_since the pass cannot tell which sandboxes of the
		// cluster had a fork or a snapshot, so it reads nothing there.
		if since := w.values[clusterID].MarkSince; !since.IsZero() {
			markSince = logger.Time("mark_since", since)
			counts = w.countTeams(ctx, clusterID)
		}
		result := passResult(ctx)
		// Failed is a result of the cluster's line only: the pass goes on.
		if counts.failedReads > 0 {
			result = "failed"
		}
		w.log.Info(ctx, "sandbox data deletion: pass", logger.WithClusterID(clusterID), markSince,
			zap.Int("teams_read", counts.read), zap.Int("teams_dry_run", counts.dryRun), zap.Int("teams_on", counts.on),
			zap.Int("teams_unreadable", counts.unreadable), zap.Int("failed_reads", counts.failedReads),
			zap.String("result", result))
	}

	return passResult(ctx)
}

// teamCounts is what a pass read of one cluster's teams: how many, how many of
// them in dry run and on, and how many whose flag was not served. A failed
// read ends the walk, so the other counts are then short.
type teamCounts struct {
	read, dryRun, on, unreadable, failedReads int
}

// countTeams walks the cluster's live teams and reads each team's mode. A read
// that fails ends the walk of this cluster only.
func (w *sandboxDataDeletionWorker) countTeams(ctx context.Context, clusterID uuid.UUID) teamCounts {
	var counts teamCounts
	after := uuid.Nil
	for ctx.Err() == nil {
		teams, err := w.store.SandboxDataDeletionTeams(ctx, clusterID, after)
		if err != nil {
			// A read that a stop or the end of the window cut short has not failed.
			if ctx.Err() == nil {
				counts.failedReads++
				w.log.Error(ctx, "sandbox data deletion: failed to read a cluster's teams", logger.WithClusterID(clusterID), zap.Error(err))
			}

			break
		}
		if len(teams) == 0 {
			break
		}
		for _, teamID := range teams {
			// A flag read does not end with its context.
			if ctx.Err() != nil {
				break
			}
			counts.read++
			mode, served := w.flags.StringFlagOverride(ctx, featureflags.SandboxDataDeletionMode,
				featureflags.TeamContext(teamID.String()), featureflags.ClusterContext(clusterID))
			switch {
			case !served:
				counts.unreadable++
			case mode == featureflags.SandboxDataDeletionDryRun:
				counts.dryRun++
			case mode == featureflags.SandboxDataDeletionEnabled:
				counts.on++
			}
		}
		after = teams[len(teams)-1]
	}

	return counts
}

func passResult(ctx context.Context) string {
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
