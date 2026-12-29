// Package outbox works the API's River jobs: the jobs another service enqueues
// in the shared database for work only the API can do, because it holds the
// orchestrator connections, the jobs the API enqueues with its own writes to
// carry them to another service, and the API's own periodic jobs: the expiry
// sweep of paused sandboxes and the sandbox data deletion pass. River schedules
// periodic jobs on its elected leader only.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertype"

	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	dbmodule "github.com/e2b-dev/infra/packages/api/internal/db"
	authdb "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/outbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	trustbindingsgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/trustbindings/management"
	webhooksgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/webhooks/management"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sharedriver"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const (
	rescueStuckJobsAfter = 45 * time.Minute
	jobRetention         = 7 * 24 * time.Hour
	// River reads -1 as never: a discarded job stays until someone retries or
	// deletes it.
	discardedJobRetention time.Duration = -1

	retryFloor = 30 * time.Second
	retryCap   = 15 * time.Minute

	// softStopTimeout is how long Stop waits for running jobs before it
	// cancels them. A job cancelled by the stop goes straight back to
	// available for another replica; one the process outlives stays running
	// until rescueStuckJobsAfter, and a unique job like the expiry sweep
	// blocks its own next runs until then. It is shorter than the API's
	// 75 s outbox stop deadline, which starts with the shutdown.
	softStopTimeout = 60 * time.Second
)

type Config struct {
	MaxWorkers      int
	BacklogInterval time.Duration
	// PausedExpiryInterval is how often the expiry sweep runs,
	// PausedExpiryBatchSize how many expired paused sandboxes it reads at once,
	// and PausedExpiryConcurrency how many of them it handles at once.
	PausedExpiryInterval    time.Duration
	PausedExpiryBatchSize   int32
	PausedExpiryConcurrency int
	// SandboxDataDeletionClusters and SandboxDataDeletionClusterValues are the
	// cfg.Config fields of the same names. A replica with a list schedules the
	// sandbox data deletion pass and works its queue.
	SandboxDataDeletionClusters      []uuid.UUID
	SandboxDataDeletionClusterValues cfg.SandboxDataDeletionClusterValues
	// SoftStopTimeout is how long Stop lets running jobs finish before it
	// cancels them; zero means softStopTimeout.
	SoftStopTimeout time.Duration
}

type Dependencies struct {
	Configure        func(*river.Workers, map[string]river.QueueConfig) error
	Webhooks         webhooksgrpc.WebhookManagementServiceClient
	TrustBindings    trustbindingsgrpc.TrustBindingManagementServiceClient
	Pool             *pgxpool.Pool
	Sandboxes        teamSandboxes
	Containment      teamContainer
	TeamCache        teamCache
	ProjectAuthCache ProjectAuthCache
	Teams            *authdb.Client

	SandboxDataDeletion sandboxDataDeletionStore
	// PausedExpiry, when set, schedules the expiry sweep, which FeatureFlags
	// gate per team.
	PausedExpiry pausedSandboxExpirer
	FeatureFlags *featureflags.Client
	Logger       logger.Logger
	Telemetry    *telemetry.Client
	Config       Config
}

type River struct {
	client  *river.Client[pgx.Tx]
	backlog *sharedriver.Backlog
}

func New(deps Dependencies) (*River, error) {
	steps := sharedriver.NewSteps(deps.Telemetry, deps.Logger, sharedriver.StepsConfig{MetricPrefix: "api"})

	workers := river.NewWorkers()
	// The leader rescues jobs from every queue, including ones it does not consume.
	river.AddWorker(workers, &retireProjectWebhooksWorker{
		client: deps.Webhooks,
		steps:  steps.Job(outbox.RetireProjectWebhooks{}.Kind()),
	})
	river.AddWorker(workers, &deleteProjectTrustBindingsWorker{
		client: deps.TrustBindings,
		steps:  steps.Job(outbox.DeleteProjectTrustBindings{}.Kind()),
	})
	queues := map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: deps.Config.MaxWorkers}}
	if deps.Webhooks != nil {
		queues[outbox.WebhookRetirementQueue] = river.QueueConfig{MaxWorkers: 1}
	}
	if deps.TrustBindings != nil {
		queues[outbox.TrustBindingDeletionQueue] = river.QueueConfig{MaxWorkers: 1}
	}
	if deps.ProjectAuthCache != nil {
		queues[outbox.ProjectAuthEvictionQueue] = river.QueueConfig{MaxWorkers: deps.Config.MaxWorkers}
	}
	river.AddWorker(workers, &teamResourcesTeardownWorker{
		sandboxes: deps.Sandboxes,
		teams:     deps.Teams,
		steps:     steps.Job(outbox.TeardownTeamResources{}.Kind()),
	})
	river.AddWorker(workers, &evictDeletedProjectAuthCacheWorker{
		cache: deps.ProjectAuthCache,
		steps: steps.Job(outbox.EvictDeletedProjectAuthCache{}.Kind()),
	})
	river.AddWorker(workers, &bannedTeamContainmentWorker{
		teams:     deps.Teams,
		cache:     deps.TeamCache,
		container: deps.Containment,
		settle:    containSettleDelay,
		steps:     steps.Job(outbox.ContainBannedTeam{}.Kind()),
	})

	kinds := []string{
		outbox.TeardownTeamResources{}.Kind(),
		outbox.EvictDeletedProjectAuthCache{}.Kind(),
		outbox.RetireProjectWebhooks{}.Kind(),
		outbox.DeleteProjectTrustBindings{}.Kind(),
		outbox.ContainBannedTeam{}.Kind(),
	}
	var periodic []*river.PeriodicJob
	if deps.PausedExpiry != nil {
		meter := deps.Telemetry.MeterProvider.Meter("github.com/e2b-dev/infra/packages/api/internal/outbox")
		swept, err := telemetry.GetCounter(meter, telemetry.ApiSandboxPausedExpirySwept)
		if err != nil {
			return nil, fmt.Errorf("create paused expiry counter: %w", err)
		}
		runDuration, err := telemetry.GetHistogram(meter, telemetry.ApiSandboxPausedExpiryRunDuration)
		if err != nil {
			return nil, fmt.Errorf("create paused expiry run duration: %w", err)
		}
		river.AddWorker(workers, &pausedExpiryWorker{
			expirer:     deps.PausedExpiry,
			flags:       deps.FeatureFlags,
			batchSize:   deps.Config.PausedExpiryBatchSize,
			concurrency: deps.Config.PausedExpiryConcurrency,
			swept:       swept,
			runDuration: runDuration,
			log:         deps.Logger,
			softBudget:  expirePausedSandboxesSoftBudget,
			now:         time.Now,
		})
		kinds = append(kinds, expirePausedSandboxesKind)
		periodic = append(periodic, expirePausedSandboxes(deps.Config.PausedExpiryInterval))
	}

	// A leader discards a stuck job whose kind it has no worker for, so every
	// replica has this worker. Only a replica that lists a cluster schedules
	// the job and works its queue.
	tel := deps.Telemetry
	if tel == nil {
		tel = telemetry.NewNoopClient()
	}
	meter := tel.MeterProvider.Meter("github.com/e2b-dev/infra/packages/api/internal/outbox")
	passDuration, err := telemetry.GetHistogram(meter, telemetry.ApiSandboxDataDeletionPassDuration)
	if err != nil {
		return nil, fmt.Errorf("create sandbox data deletion pass duration: %w", err)
	}
	river.AddWorker(workers, &sandboxDataDeletionWorker{
		store:        deps.SandboxDataDeletion,
		flags:        deps.FeatureFlags,
		clusters:     deps.Config.SandboxDataDeletionClusters,
		values:       deps.Config.SandboxDataDeletionClusterValues,
		passDuration: passDuration,
		log:          deps.Logger,
	})
	if len(deps.Config.SandboxDataDeletionClusters) > 0 {
		kinds = append(kinds, sandboxDataDeletionKind)
		queues[sandboxDataDeletionQueue] = river.QueueConfig{MaxWorkers: 1}
		periodic = append(periodic, river.NewPeriodicJob(sandboxDataDeletionSchedule{}, newSweepDeletedSandboxData,
			&river.PeriodicJobOpts{ID: sandboxDataDeletionID, RunOnStart: true}))
	}

	if deps.Configure != nil {
		if err := deps.Configure(workers, queues); err != nil {
			return nil, fmt.Errorf("configure outbox: %w", err)
		}
	}
	stopAfter := deps.Config.SoftStopTimeout
	if stopAfter <= 0 {
		stopAfter = softStopTimeout
	}
	client, err := river.NewClient(riverpgxv5.New(deps.Pool), &river.Config{
		Schema:               dbmodule.RiverSchema,
		Queues:               queues,
		Workers:              workers,
		PeriodicJobs:         periodic,
		SoftStopTimeout:      stopAfter,
		Plugins:              []rivertype.Plugin{sharedriver.NewOTelMiddleware(deps.Telemetry)},
		Middleware:           []rivertype.Middleware{sharedriver.NewOutboxJobTelemetry(deps.Telemetry, deps.Logger)},
		Logger:               sharedriver.NewLogger(deps.Logger),
		RetryPolicy:          retryPolicy{floor: retryFloor, cap: retryCap},
		RescueStuckJobsAfter: rescueStuckJobsAfter,

		CompletedJobRetentionPeriod: jobRetention,
		CancelledJobRetentionPeriod: jobRetention,
		DiscardedJobRetentionPeriod: discardedJobRetention,
	})
	if err != nil {
		return nil, fmt.Errorf("create river client: %w", err)
	}
	backlog, err := sharedriver.NewBacklog(deps.Pool, deps.Telemetry, deps.Logger, sharedriver.BacklogConfig{
		Schema:   dbmodule.RiverSchema,
		Kinds:    kinds,
		Interval: deps.Config.BacklogInterval,
	})
	if err != nil {
		return nil, fmt.Errorf("create river backlog: %w", err)
	}

	return &River{client: client, backlog: backlog}, nil
}

// Client enqueues jobs in a caller's transaction, so they run only if it
// commits.
func (r *River) Client() *river.Client[pgx.Tx] {
	return r.client
}

func (r *River) Start(ctx context.Context) error {
	if err := r.client.Start(ctx); err != nil {
		return err
	}
	r.backlog.Start(ctx)

	return nil
}

// Stop waits for running jobs until ctx ends. A job still running then is
// rescued after rescueStuckJobsAfter and retried.
func (r *River) Stop(ctx context.Context) error {
	err := r.client.Stop(ctx)
	r.backlog.Stop()
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return err
	}

	return nil
}

// retryPolicy waits attempt⁴ seconds between attempts, held between floor and
// cap, with ±20% jitter so jobs that failed together do not retry together.
type retryPolicy struct {
	floor time.Duration
	cap   time.Duration
}

func (p retryPolicy) NextRetry(job *rivertype.JobRow) time.Time {
	return time.Now().Add(p.delay(job.ID, job.Attempt))
}

func (p retryPolicy) delay(jobID int64, attempt int) time.Duration {
	backoff := time.Duration(attempt*attempt*attempt*attempt) * time.Second
	backoff = min(max(backoff, p.floor), p.cap)

	return backoff + time.Duration(int64(backoff)*(jobID%41-20)/100)
}
