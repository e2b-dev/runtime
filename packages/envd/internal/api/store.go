package api

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"golang.org/x/sync/semaphore"

	"github.com/e2b-dev/infra/packages/envd/internal/execcontext"
	"github.com/e2b-dev/infra/packages/envd/internal/host"
	"github.com/e2b-dev/infra/packages/envd/internal/services/cgroups"
	"github.com/e2b-dev/infra/packages/envd/internal/services/cpus"
	"github.com/e2b-dev/infra/packages/envd/internal/services/fsfreeze"
	"github.com/e2b-dev/infra/packages/envd/internal/services/fsgrow"
	"github.com/e2b-dev/infra/packages/envd/internal/services/memlimit"
	"github.com/e2b-dev/infra/packages/envd/internal/utils"
)

// MMDSClient provides access to MMDS metadata.
type MMDSClient interface {
	GetAccessTokenHash(ctx context.Context) (string, error)
}

// LogFlusher flushes and purges logs before the guest is paused.
type LogFlusher interface {
	FlushAndPurge(ctx context.Context) error
}

type noopLogFlusher struct{}

func (noopLogFlusher) FlushAndPurge(context.Context) error { return nil }

// NewNoopLogFlusher returns a log flusher that performs no work.
func NewNoopLogFlusher() LogFlusher { return noopLogFlusher{} }

// LocalhostForwarder is the port forwarder's switch for services bound to
// loopback, set by /init.
type LocalhostForwarder interface {
	SetLocalhostForwarding(on bool) error
	Release()
}

// DefaultMMDSClient is the production implementation that calls the real MMDS endpoint.
type DefaultMMDSClient struct{}

func (c *DefaultMMDSClient) GetAccessTokenHash(ctx context.Context) (string, error) {
	return host.GetAccessTokenHashFromMMDS(ctx)
}

type API struct {
	isNotFC     bool
	logger      *zerolog.Logger
	accessToken *SecureToken
	defaults    *execcontext.Defaults

	mmdsChan      chan *host.MMDSOpts
	hyperloopLock sync.Mutex
	mmdsClient    MMDSClient

	lastSetTime *utils.AtomicMax
	initLock    *semaphore.Weighted
	// setSystemTime steps the guest clock; tests replace it so they never step the host's.
	setSystemTime func(time.Time) error
	// now reads the time /init's clock correction is measured with; tests replace it.
	now func() time.Time

	caCertInstaller *host.CACertInstaller
	// workloadFreezer freezes/thaws the user+pty cgroups. Shared with the process
	// service (the live-upgrade handover) so every freeze/unfreeze caller — this
	// API's /freeze, /unfreeze and /init's thaw, plus the upgrade — is
	// serialized through one lock.
	workloadFreezer *cgroups.WorkloadFreezer
	logFlusher      LogFlusher

	nfs        nfsMounter
	nfsFailure nfsFailure // guarded by initLock
	// nfsMountRetryFor is how long a mount that fails without timing out is retried.
	nfsMountRetryFor time.Duration
	// nfsMountRetryDelay is the pause between those retries.
	nfsMountRetryDelay time.Duration
	mountedPaths       sync.Map // map[path]lifecycleID - tracks which lifecycle each path was mounted for

	// fsFreezer freezes/thaws the guest rootfs for filesystem-only pauses;
	// fsFreezeLock serializes /fsfreeze and /fsthaw.
	fsFreezer    fsfreeze.Freezer
	fsFreezeLock *semaphore.Weighted

	// fsGrower grows the guest rootfs; fsGrowLock serializes /fsgrow. It is
	// not fsFreezeLock: a grow of a frozen filesystem waits in the kernel for
	// the thaw, which needs that one.
	fsGrower   fsGrower
	fsGrowLock *semaphore.Weighted

	// cpuManager applies the target online CPU count.
	cpuManager cpus.Manager

	// memLimits keeps the user and PTY cgroups' memory limit sized to the guest's
	// current memory.
	memLimits memlimit.Manager

	// handover, when non-nil, is the outcome of the live-upgrade handover this
	// envd booted from; PostInit advertises it to the orchestrator via the
	// X-Envd-Handover header. Set once at startup, before serving.
	handover *handoverResult

	// memory is the memory protection configured on envd's cgroup chain, read once
	// at construction; PostInit advertises it to the orchestrator via the
	// X-Envd-Memory header and does no reading of its own. It is a boot-time value:
	// it survives a memory resume inside the snapshot, and only a fresh process (a
	// cold boot, a live-upgrade re-exec) reads it again. The chain's values are the
	// init system's, written at boot, so the two agree unless something changed the
	// cgroups after envd started.
	memory cgroups.MemoryProtection

	// oomKills is nil when OOM kills aren't watched, as outside Firecracker.
	oomKills *host.OOMWatcher

	// initialized flips true on the first authenticated /init. It gates the
	// live-upgrade /upgrade endpoint and the handover fallback thaw so a
	// re-adopted (possibly hostile) guest process can neither drive an upgrade
	// nor be handed a running workload before /init has re-established auth.
	initialized atomic.Bool

	forwarder LocalhostForwarder
}

// SetLocalhostForwarder must be called before serving: the forwarder is built
// after the API.
func (a *API) SetLocalhostForwarder(f LocalhostForwarder) {
	a.forwarder = f
}

// Initialized reports whether the first authenticated /init has completed.
func (a *API) Initialized() bool {
	return a.initialized.Load()
}

// handoverResult is the outcome of a live-upgrade handover, reported to the
// orchestrator on the next /init so the envd-side result (otherwise only logged
// in-guest) is observable fleet-wide.
type handoverResult struct {
	// Failed is true when ResumeFromHandover itself errored/panicked post-execve:
	// the workload was NOT re-adopted (it is orphaned and won't be reaped), so
	// the version flipping to the target does NOT mean a healthy sandbox. Distinct
	// from the per-item *Failed counts below, which are partial degradations of an
	// otherwise-successful handover.
	Failed bool `json:"failed"`
	// Every item is total-carried + failed-subset (ok = total - failed).
	Procs          int `json:"procs"`
	ProcsFailed    int `json:"procs_failed"`
	Retained       int `json:"retained"`
	RetainedFailed int `json:"retained_failed"`
	Watchers       int `json:"watchers"`
	WatchersFailed int `json:"watchers_failed"`
	EnvVars        int `json:"env_vars"`
}

// SetHandoverResult records the live-upgrade handover outcome so PostInit can
// advertise it. Called once at startup (before serving) when this envd booted
// via --resume-handover. failed reports whether the handover itself failed (the
// workload was not re-adopted), so the orchestrator can tear the sandbox down
// rather than mistake the version flip for success.
func (a *API) SetHandoverResult(failed bool, procs, procsFailed, retained, retainedFailed, watchers, watchersFailed, envVars int) {
	a.handover = &handoverResult{
		Failed:         failed,
		Procs:          procs,
		ProcsFailed:    procsFailed,
		Retained:       retained,
		RetainedFailed: retainedFailed,
		Watchers:       watchers,
		WatchersFailed: watchersFailed,
		EnvVars:        envVars,
	}
}

func New(l *zerolog.Logger, defaults *execcontext.Defaults, mmdsChan chan *host.MMDSOpts, isNotFC bool, workloadFreezer *cgroups.WorkloadFreezer, oomKills *host.OOMWatcher, cpuManager cpus.Manager, memLimits memlimit.Manager, logFlushers ...LogFlusher) *API {
	logFlusher := NewNoopLogFlusher()
	if len(logFlushers) > 0 && logFlushers[0] != nil {
		logFlusher = logFlushers[0]
	}

	return &API{
		logger:             l,
		defaults:           defaults,
		mmdsChan:           mmdsChan,
		isNotFC:            isNotFC,
		mmdsClient:         &DefaultMMDSClient{},
		lastSetTime:        utils.NewAtomicMax(),
		setSystemTime:      setSystemTime,
		now:                time.Now,
		accessToken:        &SecureToken{},
		caCertInstaller:    host.NewCACertInstaller(l),
		workloadFreezer:    workloadFreezer,
		memory:             workloadFreezer.MemoryProtection(),
		oomKills:           oomKills,
		logFlusher:         logFlusher,
		initLock:           semaphore.NewWeighted(1),
		fsFreezer:          fsfreeze.New(),
		fsFreezeLock:       semaphore.NewWeighted(1),
		fsGrower:           fsgrow.New(),
		fsGrowLock:         semaphore.NewWeighted(1),
		cpuManager:         cpuManager,
		nfs:                execNFSMounter{},
		nfsMountRetryFor:   nfsMountTimeout,
		nfsMountRetryDelay: nfsMountRetryDelay,
		memLimits:          memLimits,
	}
}

func (a *API) RunCACertCleanup(ctx context.Context) {
	a.caCertInstaller.Run(ctx)
}

func (a *API) GetHealth(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	a.logger.Trace().Msg("Health check")

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "")

	w.WriteHeader(http.StatusNoContent)
}

func (a *API) GetMetrics(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	a.logger.Trace().Msg("Get metrics")

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")

	metrics, err := host.GetMetrics()
	if err != nil {
		a.logger.Error().Err(err).Msg("Failed to get metrics")
		w.WriteHeader(http.StatusInternalServerError)

		return
	}
	cpu := a.cpuManager.Status()
	metrics.CPUPossible = uint32(cpu.Possible)
	metrics.CPUTarget = uint32(cpu.Target)
	metrics.CPUTargetAttempts = uint32(cpu.Attempts)
	metrics.CPUWritePendingMs = uint64(cpu.WritePending.Milliseconds())
	mem := a.memLimits.Status()
	metrics.MemLimit = mem.Limit
	metrics.MemMovable, metrics.MemKernel, metrics.MemOnlinePolicy = mem.Layout.Movable, mem.Layout.Kernel, mem.Layout.OnlinePolicy

	if a.oomKills != nil {
		if kills, ok := a.oomKills.Kills(); ok {
			metrics.OomKills = &kills
		}
	}

	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(metrics); err != nil {
		a.logger.Error().Err(err).Msg("Failed to encode metrics")
	}
}
