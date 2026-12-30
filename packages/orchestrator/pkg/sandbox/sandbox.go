//go:build linux

package sandbox

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldcontext"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/e2b-dev/infra/packages/clickhouse/pkg/hoststats"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/cgroup"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/envd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/envdbin"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc/cputemplate"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/prefetch"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/uffd/userfaultfd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/scheduling"
	buildenvd "github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/envd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	catalog "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-catalog"
	sandbox_network "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-network"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/sync/ctxmutex"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

var (
	meter                         = otel.Meter("github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox")
	envdInitCalls                 = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdInitCalls))
	envdInitTimestampAge          = utils.Must(telemetry.GetFloatHistogram(meter, telemetry.EnvdInitTimestampAgeHistogramName))
	envdInitClockCorrection       = utils.Must(telemetry.GetFloatHistogram(meter, telemetry.EnvdInitClockCorrectionHistogramName))
	envdInitUnobservedHandlers    = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdInitUnobservedHandlers))
	envdInitSlowDials             = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdInitSlowDials))
	harvestThaw                   = utils.Must(telemetry.GetCounter(meter, telemetry.PauseResumePrefetchHarvestThaw))
	envdReinitCut                 = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdReinitCut))
	envdRedirectsRefused          = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdRedirectsRefused))
	envdCpuReports                = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdCpuReport))
	waitForEnvdDurationHistogram  = utils.Must(telemetry.GetHistogram(meter, telemetry.WaitForEnvdDurationHistogramName))
	envdCollapseDurationHistogram = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdCollapseDurationHistogramName))
	envdFreezeDurationHistogram   = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdFreezeDurationHistogramName))
	envdFreezeSweepHistogram      = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdFreezeSweepHistogramName))
	envdFreezeWaitHistogram       = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdFreezeWaitHistogramName))
	envdFreezeVisitedHistogram    = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdFreezeVisitedHistogramName))
	envdFreezeAuditHistogram      = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdFreezeAuditHistogramName))
	envdMemoryProtectionHistogram = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdMemoryProtectionHistogramName))
	envdDefaultsApplied           = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdDefaultsApplied))
	envdDefaultsMismatch          = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdDefaultsMismatch))
	envdDefaultsWorkdirWithheld   = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdDefaultsWorkdirWithheld))
	envdDefaultsBuiltinFallback   = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdDefaultsBuiltinFallback))
	envdFreezeCgroupsHistogram    = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdFreezeCgroupsHistogramName))
	envdUnfreezeDurationHistogram = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdUnfreezeDurationHistogramName))
	envdFsthawDurationHistogram   = utils.Must(telemetry.GetHistogram(meter, telemetry.EnvdFsthawDurationHistogramName))
	envdCollapseChunks            = utils.Must(telemetry.GetCounter(meter, telemetry.EnvdCollapseChunks))
	guestSyncDurationHistogram    = utils.Must(telemetry.GetHistogram(meter, telemetry.GuestSyncDurationHistogramName))
	fsQuiescedPauseCounter        = utils.Must(telemetry.GetCounter(meter, telemetry.SandboxPauseFsQuiescedCounterName))
	resumeWPModeCounter           = utils.Must(telemetry.GetCounter(meter, telemetry.SandboxResumeWPModeCounterName))
	lifecycleUnstoppedCounter     = utils.Must(telemetry.GetCounter(meter, telemetry.SandboxLifecycleUnstoppedCounterName))
	ancestorResolutionsCounter    = utils.Must(telemetry.GetCounter(meter, telemetry.OrchestratorTemplateCacheAncestorResolutionsCounterName))

	processMemoryDurationHistogram = utils.Must(telemetry.GetHistogram(meter, telemetry.SnapshotProcessMemoryDurationName))
	processRootfsDurationHistogram = utils.Must(telemetry.GetHistogram(meter, telemetry.SnapshotProcessRootfsDurationName))
	guestFreezeDurationHistogram   = utils.Must(telemetry.GetHistogram(meter, telemetry.SnapshotGuestFreezeDurationName))
	fprResumeCounter               = utils.Must(telemetry.GetCounter(meter, telemetry.OrchestratorFPRResumeCounterName))
	rootfsSealDurationHistogram    = utils.Must(telemetry.GetHistogram(meter, telemetry.SnapshotRootfsSealDurationName))
	memorySealDurationHistogram    = utils.Must(telemetry.GetHistogram(meter, telemetry.SnapshotMemorySealDurationName))

	uffdStartupPagesHistogram       = utils.Must(telemetry.GetHistogram(meter, telemetry.UffdStartupPagesHistogramName))
	uffdStartupSourcePagesHistogram = utils.Must(telemetry.GetHistogram(meter, telemetry.UffdStartupSourcePagesHistogramName))
	uffdStartupBytesHistogram       = utils.Must(telemetry.GetHistogram(meter, telemetry.UffdStartupBytesHistogramName))
)

// Sandbox start types recorded on sandbox start/init metrics via the
// start_type attribute.
type StartType string

const (
	StartTypeCreate StartType = "create" // cold boot (template build)
	StartTypeResume StartType = "resume" // resume from a snapshot (the common runtime path)
	StartTypeReboot StartType = "reboot" // cold boot from a snapshot rootfs (filesystem-only resume)
)

// ErrWaitForEnvdTimeout is the cancel cause used when WaitForEnvd exceeds its timeout.
var ErrWaitForEnvdTimeout = errors.New("syncing took too long")

// ErrFcProcessExited is the cancel cause used when the Firecracker process exits during WaitForEnvd.
var ErrFcProcessExited = errors.New("fc process exited prematurely")

// ErrMemoryBackendExited is the cancel cause used when the memory backend fails during WaitForEnvd.
var ErrMemoryBackendExited = errors.New("memory backend exited prematurely")

// envdHTTPTransport carries every request to envd, over vsock or TCP.
var envdHTTPTransport = &http.Transport{
	DialContext: dialEnvd,
	// dialEnvd picks the sandbox from the request's context, not from the
	// address, so a pooled connection could carry the next request to the
	// wrong sandbox. One connection per request keeps every request on the
	// socket of the sandbox it is for.
	DisableKeepAlives:      true,
	ForceAttemptHTTP2:      false,
	MaxResponseHeaderBytes: envdHeaderMaxBytes,
	// A transparent gunzip would let the body caps count expanded bytes only.
	DisableCompression: true,
}

var sandboxHttpTransport = otelhttp.NewTransport(envdDeadlineTransport{envdHTTPTransport})

// Http client that should be used for requests to sandboxes.
var sandboxHttpClient = envdHTTPClient(sandboxHttpTransport, 10*time.Second)

type Config struct {
	// TODO: Remove when the rootfs path is constant.
	// Only used for v1 rootfs paths format.
	BaseTemplateID string

	Vcpu  int64
	RamMB int64
	// ConfiguredVmVcpus is the requested or inherited VM capacity; 0 means unspecified.
	// On a memory resume, the snapshot's recorded capacity takes precedence.
	ConfiguredVmVcpus int64
	// MemoryHotplugMB is the virtio-mem hotplug region, in MiB above RamMB, a cold boot
	// configures with nothing plugged; 0 is none. A memory resume ignores it and keeps the
	// region its snapshot recorded.
	MemoryHotplugMB int64
	// MemoryMB is the memory the sandbox runs with, in MiB: RamMB of boot RAM and the rest
	// plugged into the hotplug region. 0 keeps what the snapshot had asked for (nothing for a
	// template build or a fresh cold boot).
	MemoryMB int64
	// MemoryShrinkToMB is a smaller size, in MiB, the start was asked to shrink to, MemoryMB being
	// the size it paused with; 0 is none. A memory resume restores at MemoryMB and unplugs towards
	// it within the start; the server turns it into MemoryMB for a cold boot.
	MemoryShrinkToMB int64
	// MemoryShrinkWait is how long a memory resume asked to shrink waits for the guest to unplug the
	// difference; 0 is a node whose shrinking is off, which ignores MemoryShrinkToMB.
	MemoryShrinkWait time.Duration

	// TotalDiskSizeMB optional, now used only for metrics.
	TotalDiskSizeMB   int64
	HugePages         bool
	FreePageReporting bool
	FreePageHinting   bool

	Envd EnvdMetadata

	FirecrackerConfig fc.Config

	// SkipEnvdWait skips the post-resume wait for envd readiness. Used by the
	// resume-build gdb debugging flow: the guest is held at a gdb entry
	// breakpoint and never boots envd, so the readiness wait would otherwise
	// time out and tear the sandbox down before a debugger can attach.
	SkipEnvdWait bool

	VolumeMounts []VolumeMountConfig

	MaxSandboxLengthHours int64

	// mu protects mutable sub-fields of Network (Egress, Ingress).
	// The Network pointer itself is set once at construction and never replaced.
	mu      *sync.RWMutex
	Network *orchestrator.SandboxNetworkConfig
}

// NewConfig creates a Config, normalizing a nil Network to an empty config
// so that Network is never nil.
func NewConfig(c Config) *Config {
	if c.Network == nil {
		c.Network = &orchestrator.SandboxNetworkConfig{}
	}

	c.mu = &sync.RWMutex{}

	return &c
}

// bootBalloonCaps is the balloon a cold boot installs: the configured one,
// or none for a profile whose boot omits the device (Process.Create installs
// none then). The stamp follows the device, so such a lineage never records a
// balloon it never had.
func bootBalloonCaps(config *Config, freePageHinting bool) fc.BalloonCaps {
	if config.GuestProfile().Boot().NoBalloon {
		return fc.BalloonCaps{}
	}

	return fc.BalloonCaps{Reporting: config.FreePageReporting, Hinting: freePageHinting}
}

// GetNetworkEgress returns the egress config in a thread-safe manner.
func (c *Config) GetNetworkEgress() *orchestrator.SandboxNetworkEgressConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.Network.GetEgress()
}

// SetNetworkEgress updates the egress config in a thread-safe manner.
func (c *Config) SetNetworkEgress(egress *orchestrator.SandboxNetworkEgressConfig) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.Network.Egress = egress
}

// GetNetworkIngress returns the ingress config in a thread-safe manner.
func (c *Config) GetNetworkIngress() *orchestrator.SandboxNetworkIngressConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.Network.GetIngress()
}

// Clone returns a copy with its own lock and its own network config, snapshotted
// under this config's lock. A throwaway resumed from the copy therefore starts
// from a consistent egress and ingress even while a concurrent Update rewrites
// the original's, and nothing done to the copy reaches the live sandbox.
func (c *Config) Clone() *Config {
	c.mu.RLock()
	defer c.mu.RUnlock()

	clone := *c
	clone.Network, _ = proto.Clone(c.Network).(*orchestrator.SandboxNetworkConfig)
	if clone.Network == nil {
		clone.Network = &orchestrator.SandboxNetworkConfig{}
	}
	clone.mu = &sync.RWMutex{}

	return &clone
}

// setTotalDiskSizeMB is for a sandbox's update; Clone may run at the same time.
func (c *Config) setTotalDiskSizeMB(sizeMB int64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.TotalDiskSizeMB = sizeMB
}

func (c *Config) totalDiskSizeMB() int64 {
	c.mu.RLock()
	defer c.mu.RUnlock()

	return c.TotalDiskSizeMB
}

type VolumeMountConfig struct {
	ID   uuid.UUID
	Name string
	Path string
	Type string
}

type EnvdMetadata struct {
	Vars           map[string]string
	DefaultUser    *string
	DefaultWorkdir *string
	AccessToken    *string
	Version        string
}

// inPlaceStateFlipTimeout bounds the FC pause and resume PATCH calls made on a
// live VM (in-place checkpoint, ResumeVM). The flip normally takes
// milliseconds, but the bound must exceed Firecracker's internal 30s vcpu-ack
// deadline (RECV_TIMEOUT_SEC), so a Go-side trip means FC itself gave up on
// the flip, not that we abandoned one still running on FC's serial API loop.
const inPlaceStateFlipTimeout = 40 * time.Second

// ErrResumeNotStarted reports a ResumeVM whose caller had ended before it
// sent the flip: nothing reached the VM.
var ErrResumeNotStarted = errors.New("the VM was not resumed: the caller had ended")

// StopReason says why a sandbox execution ended. It is a metric label, so the
// set of values has to stay small and closed.
type StopReason string

const (
	// StopReasonKilled covers Delete and the teardowns the orchestrator does
	// itself after an operation leaves the sandbox unusable.
	StopReasonKilled             StopReason = "killed"
	StopReasonPaused             StopReason = "paused"
	StopReasonCheckpointing      StopReason = "checkpointing"
	StopReasonRegistrationFailed StopReason = "registration_failed"
	// StopReasonRebooted ends a lifecycle whose guest reset and which a
	// reboot in place continued: the sandbox is still running, on the next
	// lifecycle.
	StopReasonRebooted StopReason = "rebooted"
	// StopReasonCrashed is the absence of a recorded reason: nothing asked the
	// sandbox to stop and it went down anyway.
	StopReasonCrashed StopReason = "crashed"
)

// sandboxLDContext builds an LD context with envd/kernel/FC-version attributes for
// per-sandbox flag targeting. Team/template targeting comes from the team and
// template contexts the caller embeds in ctx.
func sandboxLDContext(runtime sandboxtypes.RuntimeMetadata, config *Config) ldcontext.Context {
	return ldcontext.NewBuilder(runtime.SandboxID).
		Kind(featureflags.SandboxKind).
		SetString(featureflags.SandboxTemplateAttribute, runtime.TemplateID).
		SetString(featureflags.SandboxKernelVersionAttribute, config.FirecrackerConfig.KernelVersion).
		SetString(featureflags.SandboxFirecrackerVersionAttribute, config.FirecrackerConfig.FirecrackerVersion).
		SetString(featureflags.SandboxEnvdVersionAttribute, config.Envd.Version).
		SetString(featureflags.SandboxTypeAttribute, runtime.SandboxType.String()).
		Build()
}

type Resources struct {
	Slot   *network.Slot
	rootfs rootfs.Provider
	memory uffd.MemoryBackend
}

type internalConfig struct {
	EnvdInitRequestTimeout time.Duration

	// envdServerURLOverride, when non-empty, replaces the default
	// http://<slot-ip>:<envd-port> base address used for envd HTTP calls.
	// Test-only: it lets unit tests point envd ops (e.g. fsfreeze/fsthaw) at an
	// httptest server.
	envdServerURLOverride string
}

type Metadata struct {
	internalConfig internalConfig
	Config         *Config
	Runtime        sandboxtypes.RuntimeMetadata

	rwmu               sync.RWMutex // protects timing and stop reason
	startedAt          time.Time
	endAt              time.Time
	stoppedAt          time.Time
	stopReason         StopReason
	executionStartedAt time.Time
}

// GetEndAt returns the sandbox end time in a thread-safe manner.
func (m *Metadata) GetEndAt() time.Time {
	m.rwmu.RLock()
	defer m.rwmu.RUnlock()

	return m.endAt
}

// SetEndAt sets the sandbox end time in a thread-safe manner.
func (m *Metadata) SetEndAt(t time.Time) {
	m.rwmu.Lock()
	defer m.rwmu.Unlock()

	m.endAt = t
}

// ErrSandboxUpdateClosed reports that sandbox teardown owns update admission.
var ErrSandboxUpdateClosed = errors.New("sandbox is closing or closed")

// updateAdmission owns the boundary between live Update callbacks and
// teardown. updatesClosed is the authoritative monotonic admission state;
// activeDone identifies the one callback serialized by Sandbox.updateMu.
type updateAdmission struct {
	stateMu sync.Mutex

	updatesClosed chan struct{}
	activeDone    chan struct{}
	// ended keeps the admission of a sandbox being torn down closed.
	ended bool

	// guestOps end and reopen with the admission, but are not waited for with
	// it: they may take as long as a guest likes, so nothing waits for more
	// than their cancellation.
	guestOps guestOps
}

func (a *updateAdmission) initialize() {
	a.stateMu.Lock()
	_ = a.closedSignalLocked()
	a.stateMu.Unlock()
}

func (a *updateAdmission) closedSignalLocked() chan struct{} {
	if a.updatesClosed == nil {
		a.updatesClosed = make(chan struct{})
	}

	return a.updatesClosed
}

func (a *updateAdmission) closedSignal() <-chan struct{} {
	a.stateMu.Lock()
	closed := a.closedSignalLocked()
	a.stateMu.Unlock()

	return closed
}

// admit refuses a callback while migrating is set, read under stateMu:
// Map.BeginMigration sets it before it reads the active callback, so a
// callback is either refused or waited for.
func (a *updateAdmission) admit(migrating *atomic.Bool) (chan struct{}, error) {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()

	select {
	case <-a.closedSignalLocked():
		return nil, ErrSandboxUpdateClosed
	default:
	}
	if migrating.Load() {
		return nil, ErrSandboxMigrating
	}

	activeDone := make(chan struct{})
	a.activeDone = activeDone

	return activeDone, nil
}

func (a *updateAdmission) complete(activeDone chan struct{}) {
	a.stateMu.Lock()
	if a.activeDone == activeDone {
		a.activeDone = nil
		close(activeDone)
	}
	a.stateMu.Unlock()
}

func (a *updateAdmission) closeAndSnapshotActive() <-chan struct{} {
	a.stateMu.Lock()
	closed := a.closedSignalLocked()
	select {
	case <-closed:
	default:
		close(closed)
	}
	activeDone := a.activeDone
	// Under stateMu: no reopen comes between the two.
	a.guestOps.stop()
	a.stateMu.Unlock()

	return activeDone
}

// end is closeAndSnapshotActive for a teardown, which nothing reopens.
func (a *updateAdmission) end() <-chan struct{} {
	a.stateMu.Lock()
	a.ended = true
	a.stateMu.Unlock()

	return a.closeAndSnapshotActive()
}

// reopen admits callbacks again on a sandbox that goes back to the live map
// after an operation that had taken it out left it running.
func (a *updateAdmission) reopen() {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()

	if a.ended {
		return
	}
	select {
	case <-a.closedSignalLocked():
		a.updatesClosed = make(chan struct{})
		a.guestOps.reopen()
	default:
	}
}

// active returns the callback running now, nil for none.
func (a *updateAdmission) active() <-chan struct{} {
	a.stateMu.Lock()
	defer a.stateMu.Unlock()

	return a.activeDone
}

type Sandbox struct {
	*Resources
	*Metadata

	updateMu        ctxmutex.LazyMutex
	updateAdmission updateAdmission
	// growMu runs one GrowDisk at a time. Taken before updateMu.
	growMu ctxmutex.LazyMutex
	// diskSizeMu keeps the root disk's size still while a pause captures it.
	// GrowDisk takes it inside updateMu, for its steps on the host.
	diskSizeMu ctxmutex.LazyMutex
	// diskSize is the size of the root disk in bytes, 0 when it is not known.
	diskSize atomic.Int64
	// diskSizeChanging is set while a grow is on the device. It can outlast the
	// caller of the grow and the sandbox.
	diskSizeChanging atomic.Bool
	// diskFilled is set once a start saw that the guest's filesystem fills the disk.
	diskFilled atomic.Bool
	// diskBudget is the node's; it admits a larger disk.
	diskBudget *diskBudget
	// diskID names the root disk in diskBudget. A reboot in place keeps it.
	diskID string
	// committedUpdates counts the RunUpdate callbacks that succeeded in this
	// lifecycle. Guarded by updateMu.
	committedUpdates uint64

	// fphMu serialises free-page-hinting runs (the pre-pause drain and the
	// periodic hinter): FC accepts one hinting cycle at a time, and Pause takes
	// it as a barrier so no cycle survives into the snapshot.
	fphMu sync.Mutex
	// fphObserve and fphObserveFreed, when set (tests only), receive every
	// recorded hinting outcome as "phase:outcome" (stops as "stop:outcome")
	// with its duration, and every freed-bytes delta with its phase.
	fphObserve       func(outcome string, took time.Duration)
	fphObserveFreed  func(phase string, bytes uint64)
	fphObserveFaults func(kind, window, outcome string, n int64)
	// stopping is set before the checks are cancelled on the stop path: the
	// hinter then lets the dying process take its cycle with it.
	stopping atomic.Bool
	// poweredOff is set once the guest powered off and the sandbox is held
	// for its timeout action; a stop asked for by a kill or a pause releases
	// it, and poweredOffEnded records that one was asked for.
	poweredOff      atomic.Pointer[poweredOffHold]
	poweredOffEnded atomic.Bool
	// hintUnresponsive is latched by the periodic hinter when the guest sits
	// out consecutive runs; it lives and dies with the loop. hintWarned
	// dedupes the hinter's failure logs between completed runs.
	hintUnresponsive atomic.Bool
	hintWarned       atomic.Bool

	// LifecycleID is a unique identifier for each Firecracker process.
	// It is used internally by the orchestrator for map eviction guards
	// and proxy connection pooling. Unlike ExecutionID (which is stable
	// across checkpoints and shared with the API), LifecycleID changes
	// every time a new Firecracker VM is started.
	LifecycleID string

	// Fresh host timestamp marking lifecycle start.
	LifecycleStartedAt time.Time

	config  cfg.BuilderConfig
	files   *storage.SandboxFiles
	cleanup *Cleanup

	sandboxes *Map

	featureFlags *featureflags.Client

	process      *fc.Process
	cgroupHandle *cgroup.CgroupHandle

	// checkpointInFlight excludes concurrent checkpoints of this sandbox
	// on either route: it stays live and addressable through an in-place
	// one (no MarkStopping), and a resume-fresh one claims it before its
	// reservation takes it out of the live map, so nothing else prevents a
	// second Checkpoint RPC from racing Pause/CreateSnapshot/ResumeInPlace on
	// the same FC process. See Server.checkpointInPlace and
	// Server.registerDetachedCheckpoint.
	checkpointInFlight atomic.Bool
	// migrationInFlight marks a migration between Map.BeginMigration and
	// EndMigration. BeginMigration sets it under the Map's registry lock,
	// where MarkStopping reads it.
	migrationInFlight atomic.Bool
	// wentLive is set once the lifecycle was registered live (Map.MarkRunning
	// and its reserved forms): from then on the API has it running.
	wentLive atomic.Bool
	// lastCheckpointEndedAt (unix nanos) marks the end of the last in-place
	// checkpoint: the periodic hinter stays quiet for QuietAfterStart after it.
	lastCheckpointEndedAt atomic.Int64

	// useSyncWP records whether this sandbox was resumed with synchronous
	// userfault write-protect delivery (use_sync_wp on snapshot load). Only
	// then can the page tracker serve as the pause-time dirty source.
	// Written once during resume, before the sandbox is published; read-only
	// afterwards (see UseSyncWP).
	useSyncWP bool

	// NetworkPlacement is where the network-assign hook sent the execution's
	// traffic; nil when the sandbox uses the worker's own network. Written
	// once before the guest runs, so it needs no locking.
	NetworkPlacement *orchestrator.SandboxNetworkPlacement

	// balloonMode is the balloon's free-page mechanism as last stamped: from
	// the template metadata at resume, the configuration at boot, or a device
	// read (labelBalloonMode after start, ResolveBalloonMode at checkpoint).
	// Unknown until one of those landed. A known value does not imply the
	// device was consulted; decisions that must match the VM resolve it.
	balloonMode atomic.Uint32
	// resolvedVmVcpus is the capacity recorded on pause; inferred for legacy snapshots.
	resolvedVmVcpus int64
	// memoryHotplugMB is the hotplug region this VM has: the one a cold boot configured, or
	// the one its snapshot recorded. Pause records it.
	memoryHotplugMB int64
	// memoryHotplugRequestedMB is how much of that region this VM asked Firecracker to plug: a
	// resume's target or what its snapshot had asked for, or a cold boot's request. Pause
	// records it.
	memoryHotplugRequestedMB atomic.Int64
	// deviceDiskWriteback is the disk flush mode the rootfs device was opened with: a cold
	// boot's, or the one the snapshot of a restored VM recorded. The device keeps it.
	deviceDiskWriteback bool
	// diskErrorPending is set once the disk refused a write, until Firecracker's
	// descriptor of it is replaced.
	diskErrorPending atomic.Bool
	// diskRefusalsReopened is the disk's WriteRefusals when Firecracker opened it.
	diskRefusalsReopened atomic.Uint64
	// memoryShrink is this start's shrink towards a smaller memory size than its snapshot had,
	// which the start runs once envd answered; nil when the start keeps or grows its size.
	memoryShrink atomic.Pointer[memoryShrink]
	// memoryResizeSuperseded is set once a shrink lowered the request this start's resize
	// confirmation waits for, which then stops instead of waiting for a size it no longer asks.
	memoryResizeSuperseded atomic.Bool
	// memoryRelease is the background release of a shrink's unplugged slots, which Pause, Stop and
	// Close stop before they touch the guest memory file; nil when none was started.
	memoryRelease atomic.Pointer[memoryRelease]
	// releasedMemory are the ranges of the guest memory file a shrink released, or is releasing. No
	// copy of guest memory may read them: a read would take a huge page back without a reservation.
	releasedMemory atomic.Pointer[[]block.Range]
	// prefetchDone is closed once the resume's prefaulting prefetcher has finished, or never
	// started; nil for a start with no prefetcher.
	prefetchDone <-chan struct{}
	// stopPostCopyPrefetch joins the prefetch before a reboot passes on the template pin.
	stopPostCopyPrefetch func()
	// memoryReclaim replaces envd's memory reclaim call in tests; nil means envd.
	memoryReclaim func(ctx context.Context, bytes int64, timeout time.Duration) (envd.MemoryReclaimResult, error)
	// memoryResize is this start's change to the plugged memory, which the start completes once
	// envd answered; nil when the size did not change. Completing it claims it, so it runs once
	// per lifecycle, however many times ResumeVM runs the same sandbox.
	memoryResize atomic.Pointer[memoryResize]
	// readBalloonCaps replaces the device read in tests; nil means the process.
	readBalloonCaps func(context.Context) (fc.BalloonCaps, error)
	// readPluggedMemory replaces the hotplug status read in tests; nil means the process.
	readPluggedMemory func(context.Context) (int64, error)
	// hotplugOps replaces the Firecracker hotplug reads and requests in tests; nil means the process.
	hotplugOps memoryHotplugOps
	// memoryReinit replaces the envd re-init a memory confirmation sends, in tests; nil means
	// startEnvdReinit.
	memoryReinit func(context.Context) *envdReinit
	// balloonReadRetryAt (unix ns) holds off the checkpoint-time device read
	// after a failure, so an unreadable balloon does not cost every checkpoint
	// the full read bound.
	balloonReadRetryAt atomic.Int64

	Template template.Template

	// liveEnvdVersion is the version the running envd reported on its most recent
	// /init response (X-Envd-Version). Empty until first captured. The resume-time
	// upgrade trigger uses this ground truth — not the template built-with, which
	// never changes across live upgrades — to decide, label, and confirm upgrades.
	liveEnvdVersion atomic.Pointer[string]
	// envdTargets is the node's resolved upgrade target versions (Factory.envdTargets).
	envdTargets *envdTargetVersions
	// offlineEnvdVersion is the envd version an offline upgrade swapped onto the rootfs
	// before this boot, nil when none did.
	offlineEnvdVersion atomic.Pointer[string]
	// deliveredEnvdVersion is the envd version a confirmed live upgrade delivered in this
	// life (MarkEnvdDelivered), nil until one does.
	deliveredEnvdVersion atomic.Pointer[string]
	// capturedEnvVars is the user environment CaptureEnvdEnvVars read from the running envd
	// before a live upgrade, nil until one is read. Only CaptureEnvdEnvVars writes it, after
	// checking it against Config.Envd.Vars; every later /init sends it in place of an empty
	// Config.Envd.Vars.
	capturedEnvVars atomic.Pointer[map[string]string]
	// envdReinit is the most recent post-checkpoint re-init's handle (startEnvdReinit),
	// which a following Pause stops before freezing. envdReinitHolds, under envdReinitMu,
	// counts the Pauses between their cut and their freeze (cutEnvdReinit,
	// releaseEnvdReinit): while one is held, no fresh handle is published.
	envdReinit      atomic.Pointer[envdReinit]
	envdReinitMu    sync.Mutex
	envdReinitHolds int
	// memoryConfirmReinit is the latest /init a memory confirmation sent, apart from envdReinit
	// so neither replaces the other; a Pause stops it too, under the same hold.
	memoryConfirmReinit atomic.Pointer[envdReinit]
	// lastEnvdInitLoop is the readiness loop the handle's most recent initEnvd ran, which
	// labels the envd-init duration histogram beside the init call counter.
	lastEnvdInitLoop atomic.Pointer[envdInitLoop]
	// vsockFallbackLogged keeps the fallback log to one line per sandbox: one whose vsock keeps
	// failing would otherwise log on every envd call.
	vsockFallbackLogged atomic.Bool
	// handoverResult is the live-upgrade handover outcome the running envd
	// reported on its most recent /init (X-Envd-Handover header), or nil if the
	// running envd did not boot from a handover.
	handoverResult atomic.Pointer[EnvdHandoverResult]
	// envdMemory is the memory protection the running envd most recently reported on
	// its cgroup chain (X-Envd-Memory on /init); nil until a report has decoded, which a
	// start that never got a response stays at. It is what the init instruments derive
	// their protection cohort attribute from.
	envdMemory atomic.Pointer[EnvdMemoryProtection]
	// envdMemoryReading is the memory limit and layout the latest served /init reported, and
	// envdMemoryReadings numbers those readings.
	envdMemoryReading  atomic.Pointer[envdMemoryReading]
	envdMemoryReadings atomic.Uint64
	// lastPluggedMB is the memory Firecracker last reported plugged into the hotplug region,
	// read while a start confirmed its size; 0 until a read landed.
	lastPluggedMB atomic.Int64
	// envdReportedDefaults is what the running envd said it is effectively serving
	// with, from the X-Envd-Defaults header on its most recent /init. Nil means the
	// running envd never reported any — which is a CAPABILITY signal, not an empty
	// value: only an envd that carries the exec context across a handover emits this
	// header, so its absence says the blob cannot preserve the identity either.
	envdReportedDefaults atomic.Pointer[EnvdEffectiveDefaults]

	// envdWorkdirWithheld records that this sandbox's metadata names a default workdir
	// that the start path did NOT re-send, so the value survives only in the running
	// envd's memory. Written once during resume, before the sandbox is published;
	// read-only afterwards (see EnvdWorkdirWithheld).
	//
	// Only the memory-resume path sets it. A filesystem-only cold boot reconstructs and
	// sends the recorded workdir, so nothing is withheld there and the zero value is
	// correct — which matters, because both paths reach the live-upgrade gate.
	envdWorkdirWithheld bool

	// checks is the live health checker; guarded by rwmu because an in-place
	// snapshot replaces it while a pause probe may be reading it.
	checks *Checks

	// Kept here, not on Checks, so it survives checkpoints.
	OOMKills OOMWatermark
	// CPUWriteStuck tracks the last reported state, so each stuck episode is logged once.
	CPUWriteStuck atomic.Bool

	hostStatsCollector *HostStatsCollector

	// Deprecated: to be removed in the future
	// It was used to store the config to allow API restarts
	//
	// An update can replace it, so read it with StoredAPIConfig once the sandbox runs.
	APIStoredConfig *orchestrator.SandboxConfig
	// apiConfigMu guards the pointer. What it points to is never written.
	apiConfigMu sync.RWMutex

	// egressProxy chooses the CA bundle each /init sends (newEnvdInitRequest).
	egressProxy network.EgressProxy
	// networkHook hears of each envd that answers /init (OnEnvdReady).
	networkHook NetworkAssignHook

	exit *utils.ErrorOnce

	stop utils.Lazy[error]

	// slotRelease and rootfsRelease return the network slot and close the
	// rootfs overlay from the cleanup chain, unless a reboot in place took
	// them for the next Firecracker process.
	slotRelease *handover
	// networkRelease is the release callback the slot's return carries; a
	// reboot in place calls the same one, so a failed subscriber is retried.
	networkRelease network.ReleaseNotify
	rootfsRelease  *handover
	// planeRelease closes the sandbox's data plane from the cleanup chain,
	// after the rootfs it serves; a reboot in place takes it with the rootfs.
	planeRelease *handover

	// executionSpan is this lifecycle's "execute sandbox" span, for linking.
	executionSpan trace.SpanContext

	// inPlaceExportedDirty accumulates every page exported by this FC
	// lifetime's in-place memory checkpoints. In-place diffs always parent on
	// the ORIGINAL template header (the sandbox's Template does not advance
	// across in-place checkpoints), so each export must be cumulative — a
	// page captured by a previous checkpoint stays write-protect-armed under
	// the deferred (CoW) export and reads as pagemap-clean at the next
	// pause, yet the base template does not hold its content. Guarded by
	// memSealMu.
	inPlaceExportedDirty *roaring.Bitmap
	// localParentPages are the memory pages of the node-local parent,
	// installed by FoldNodeLocalParent: every
	// memory export carries them unless the guest freed them. Guarded by
	// memSealMu.
	localParentPages *roaring.Bitmap
	// localParent is the layer the sandbox was restored from when only this
	// node holds it, if any (SetNodeLocalParent).
	localParent atomic.Pointer[nodeLocalParent]

	// fprPauseGen counts free-page-reporting pauses on this sandbox. A
	// detached FPR-resume retry loop captures the generation it belongs to
	// and stops the moment a newer window pauses reporting again, so a stray
	// late resume cannot undo the newer window's pause.
	fprPauseGen atomic.Uint64

	// memSealMu guards memSealDone, inPlaceExportedDirty and localParentPages.
	memSealMu sync.Mutex
	// memSealDone is resolved when the most recent in-place background CoW
	// memory capture of this sandbox has completed (see waitForMemorySeal).
	memSealDone *utils.SetOnce[struct{}]

	// rootfsSealMu guards rootfsSealDone.
	rootfsSealMu sync.Mutex
	// rootfsSealDone is resolved when the most recent in-place background rootfs
	// seal (swap + reflink + fold) finishes. A subsequent in-place checkpoint
	// waits on it so the writable COW cache is a complete diff before it swaps
	// again. nil until the first in-place seal runs.
	rootfsSealDone *utils.SetOnce[struct{}]

	// startupRecorded limits startup metrics to the first WaitForEnvd attempt,
	// including failures. Readiness retries and post-upgrade checks do not recount it.
	startupRecorded atomic.Bool
	// startedAtOnce records the first successful readiness, which may follow a failed attempt.
	startedAtOnce sync.Once

	// skipStartupMetrics suppresses the per-start KPI histograms (envd-init
	// duration, uffd startup pages/source-pages/bytes) and the envd init
	// instruments for a throwaway resume, so the warm harvest never pollutes the
	// customer resume distributions. Set
	// from the WithoutLiveRegistration resume option.
	skipStartupMetrics bool

	// skipThaw comes from the resume option WithSkippedThaw. inheritedEnvdVersion is the
	// envd version the resumed snapshot was taken from (resumeGateEnvdVersion).
	skipThaw             bool
	inheritedEnvdVersion string
}

// StoredAPIConfig is the configuration the API started the sandbox with, at the
// sizes it has now; nil for a sandbox that is not the API's. It is not to be
// written: a change of the sandbox replaces it.
func (s *Sandbox) StoredAPIConfig() *orchestrator.SandboxConfig {
	s.apiConfigMu.RLock()
	defer s.apiConfigMu.RUnlock()

	return s.APIStoredConfig
}

// editStoredConfig replaces the stored configuration with an edited copy.
func (s *Sandbox) editStoredConfig(edit func(stored *orchestrator.SandboxConfig)) {
	s.apiConfigMu.Lock()
	defer s.apiConfigMu.Unlock()
	if s.APIStoredConfig == nil {
		return
	}
	stored := proto.CloneOf(s.APIStoredConfig)
	edit(stored)
	s.APIStoredConfig = stored
}

// BeginCheckpoint marks a checkpoint of this sandbox in flight, in place or
// resume-fresh; false means one is already running and the caller must
// refuse. Pair with EndCheckpoint.
func (s *Sandbox) BeginCheckpoint() bool {
	return s.checkpointInFlight.CompareAndSwap(false, true)
}

// CheckpointInFlight reports a checkpoint between BeginCheckpoint and
// EndCheckpoint; an in-place one keeps the sandbox live with the guest frozen.
func (s *Sandbox) CheckpointInFlight() bool {
	return s.checkpointInFlight.Load()
}

// EndCheckpoint clears the in-flight marker set by BeginCheckpoint.
func (s *Sandbox) EndCheckpoint() {
	s.lastCheckpointEndedAt.Store(time.Now().UnixNano())
	s.checkpointInFlight.Store(false)
}

// WentLive reports whether the lifecycle was ever registered live. One that
// never was, a restore not promoted or a start that failed before its
// registration, is not the API's to end.
func (s *Sandbox) WentLive() bool {
	return s.wentLive.Load()
}

// MigrationInFlight reports a migration between Map.BeginMigration and
// EndMigration.
func (s *Sandbox) MigrationInFlight() bool {
	return s.migrationInFlight.Load()
}

// EndMigration ends the migration Map.BeginMigration began, and the
// checkpoint marker it took. Repeated calls do nothing.
func (s *Sandbox) EndMigration() {
	if s.migrationInFlight.CompareAndSwap(true, false) {
		s.EndCheckpoint()
	}
}

//
//nolint:contextcheck // waits as long as it takes, as with a sync.Mutex
func (s *Sandbox) RunUpdate(update func() error) error {
	return s.runUpdate(context.Background(), update)
}

// runUpdate is RunUpdate, and gives up waiting for its turn when ctx ends.
func (s *Sandbox) runUpdate(ctx context.Context, update func() error) error {
	if err := s.updateMu.LockWithContext(ctx); err != nil {
		return fmt.Errorf("wait for another update: %w", err)
	}
	defer s.updateMu.Unlock()

	activeDone, err := s.updateAdmission.admit(&s.migrationInFlight)
	if err != nil {
		return err
	}
	// Registered after Unlock's defer so LIFO closes the active event before
	// updateMu is released. Close can then start cleanup only after the callback
	// and its admission have both ended.
	defer s.updateAdmission.complete(activeDone)

	if err := update(); err != nil {
		return err
	}
	s.committedUpdates++

	return nil
}

// ReadCommitted calls read with the number of updates committed in this
// lifecycle, holding the lock RunUpdate holds across its callback. What read
// observes of the state updates change, the end time and the network egress,
// is one committed state: never a step of an update in progress, nor one it
// rolled back. read must not call RunUpdate or ReadCommitted.
func (s *Sandbox) ReadCommitted(read func(committedUpdates uint64)) {
	s.updateMu.Lock()
	defer s.updateMu.Unlock()

	read(s.committedUpdates)
}

// UseSyncWP reports whether this sandbox was resumed with synchronous
// userfault write-protect delivery (use_sync_wp on snapshot load). Set once
// during resume before the sandbox is published, so it needs no locking.
func (s *Sandbox) UseSyncWP() bool {
	return s.useSyncWP
}

// NetworkMode is the mode of the network this execution started on.
func (s *Sandbox) NetworkMode() catalog.NetworkMode {
	return networkModeOf(s.NetworkPlacement)
}

func networkModeOf(placement *orchestrator.SandboxNetworkPlacement) catalog.NetworkMode {
	if placement == nil {
		return catalog.NetworkModeLegacy
	}

	return catalog.NetworkMode(placement.GetNetworkMode())
}

// MachineVcpus is how many vCPUs the Firecracker VM has, online or not. Pause records it
// as the snapshot's vcpu_count. 0 when unknown (a legacy snapshot that never recorded it).
func (s *Sandbox) MachineVcpus() int64 {
	return s.resolvedVmVcpus
}

// MemoryHotplugMB is the virtio-mem hotplug region the Firecracker VM has above its boot RAM,
// in MiB; 0 is none. Pause records it as the snapshot's memory_hotplug_mb.
func (s *Sandbox) MemoryHotplugMB() int64 {
	return s.memoryHotplugMB
}

// MemoryMB is the memory this sandbox runs with, in MiB: boot RAM plus what it asked Firecracker
// to plug, including a size kept from its snapshot. The node's accounting counts this, not boot RAM.
func (s *Sandbox) MemoryMB() int64 {
	return s.Config.RamMB + s.memoryHotplugRequestedMB.Load()
}

// MemoryHotplugRequestedMB is how much of the hotplug region this VM asked Firecracker to plug, in
// MiB; the guest never plugs more. Pause records it as the snapshot's memory_hotplug_requested_mb.
func (s *Sandbox) MemoryHotplugRequestedMB() int64 {
	return s.memoryHotplugRequestedMB.Load()
}

// LastPluggedMB is the memory Firecracker last reported plugged while a start confirmed its size,
// in MiB; 0 before any such read.
func (s *Sandbox) LastPluggedMB() int64 {
	return s.lastPluggedMB.Load()
}

func (s *Sandbox) LoggerMetadata() sbxlogger.SandboxMetadata {
	return s.Runtime.LoggerMetadata()
}

// log returns the internal orchestrator logger tagged with this sandbox's
// identity. Not to be confused with LoggerMetadata, which feeds the separate,
// customer-visible sandbox log stream.
// Checks returns the sandbox's current health checker.
func (s *Sandbox) Checks() *Checks {
	s.rwmu.RLock()
	defer s.rwmu.RUnlock()

	return s.checks
}

// SetChecks installs a new health checker; the caller starts it.
func (s *Sandbox) SetChecks(checks *Checks) {
	s.rwmu.Lock()
	defer s.rwmu.Unlock()

	s.checks = checks
}

func (s *Sandbox) log() logger.Logger {
	return s.Runtime.Logger()
}

// GetStartedAt returns the sandbox start time in a thread-safe manner.
func (m *Metadata) GetStartedAt() time.Time {
	m.rwmu.RLock()
	defer m.rwmu.RUnlock()

	return m.startedAt
}

func (m *Metadata) GetExecutionStartedAt() time.Time {
	m.rwmu.RLock()
	defer m.rwmu.RUnlock()

	return m.executionStartedAt
}

func (m *Metadata) SetExecutionStartedAt(t time.Time) {
	m.rwmu.Lock()
	defer m.rwmu.Unlock()

	if m.executionStartedAt.IsZero() {
		m.executionStartedAt = t
	}
}

// SetStartedAt sets the sandbox start time in a thread-safe manner.
func (m *Metadata) SetStartedAt(t time.Time) {
	m.rwmu.Lock()
	defer m.rwmu.Unlock()

	m.startedAt = t
}

// SetStoppedAt records when the guest stopped executing. The first call wins:
// a pause suspends the VM before it snapshots and uploads, and that tail is
// not time the sandbox was running.
func (m *Metadata) SetStoppedAt(t time.Time) {
	m.rwmu.Lock()
	defer m.rwmu.Unlock()

	if !m.stoppedAt.IsZero() {
		return
	}

	m.stoppedAt = t
}

// SetStopReason records why this execution is being torn down. Call it before
// triggering the stop, or the stop wins the race and the execution reads as a
// crash. The first call wins, so a teardown landing on an already-ending
// sandbox does not relabel it.
func (m *Metadata) SetStopReason(reason StopReason) {
	m.rwmu.Lock()
	defer m.rwmu.Unlock()

	if m.stopReason != "" {
		return
	}

	m.stopReason = reason
}

// MarkKilledDuringCheckpoint replaces a checkpointing stop reason with killed:
// a Delete that ended the checkpoint is why the execution ended, not the
// checkpoint it interrupted. Any other recorded reason stays. The lifecycle
// goroutine may have sampled the reason already, as the snapshot closes the
// VM; that sample then reflects the checkpoint's intent, as for Pause.
func (m *Metadata) MarkKilledDuringCheckpoint() {
	m.rwmu.Lock()
	defer m.rwmu.Unlock()

	if m.stopReason == "" || m.stopReason == StopReasonCheckpointing {
		m.stopReason = StopReasonKilled
	}
}

// MarkLostDuringCapture replaces the stop reason a pause or a checkpoint sets
// before its capture with killed: the capture lost the sandbox. Any other
// recorded reason stays.
func (m *Metadata) MarkLostDuringCapture() {
	m.rwmu.Lock()
	defer m.rwmu.Unlock()

	if m.stopReason == "" || m.stopReason == StopReasonPaused || m.stopReason == StopReasonCheckpointing {
		m.stopReason = StopReasonKilled
	}
}

// ClearCheckpointingStopReason drops a checkpointing stop reason whose
// checkpoint gave the sandbox back untouched; any other reason stays.
func (m *Metadata) ClearCheckpointingStopReason() { m.clearStopReason(StopReasonCheckpointing) }

// ClearPausedStopReason is ClearCheckpointingStopReason for a pause.
func (m *Metadata) ClearPausedStopReason() { m.clearStopReason(StopReasonPaused) }

func (m *Metadata) clearStopReason(reason StopReason) {
	m.rwmu.Lock()
	defer m.rwmu.Unlock()

	if m.stopReason == reason {
		m.stopReason = ""
	}
}

// GetStopReason returns the recorded teardown reason. An execution that ended
// with none was never asked to stop, so it crashed. Only meaningful once the
// execution has ended.
func (m *Metadata) GetStopReason() StopReason {
	m.rwmu.RLock()
	defer m.rwmu.RUnlock()

	if m.stopReason == "" {
		return StopReasonCrashed
	}

	return m.stopReason
}

// ExecutionDuration returns how long the guest ran, from being ready to serve
// until it stopped executing. It reports false when that span is unknown: no
// start time (a failed envd init records none), no stop time yet, or the two
// out of order.
func (m *Metadata) ExecutionDuration() (time.Duration, bool) {
	m.rwmu.RLock()
	defer m.rwmu.RUnlock()

	if m.startedAt.IsZero() || m.stoppedAt.IsZero() || m.stoppedAt.Before(m.startedAt) {
		return 0, false
	}

	return m.stoppedAt.Sub(m.startedAt), true
}

type Factory struct {
	Sandboxes         *Map
	config            cfg.BuilderConfig
	networkPool       network.PoolInterface
	devicePool        *nbd.DevicePool
	featureFlags      *featureflags.Client
	hostStatsDelivery hoststats.Delivery
	cgroupManager     cgroup.Manager
	egressProxy       network.EgressProxy
	networkAssignHook NetworkAssignHook
	envdBinCache      *envdbin.Cache
	// envdTargets are the envd versions this node's upgrade targets resolved to, shared
	// with every sandbox it creates for the running-version label.
	envdTargets *envdTargetVersions

	// dataPlane chooses what serves each sandbox's memory and disk: the
	// in-process handler and NBD unless an edition set another.
	dataPlane DataPlane

	// diskBudget admits larger disks on this node, offlineGrows bounds how many
	// of them grow before a boot at once.
	diskBudget   *diskBudget
	offlineGrows *growTurns

	// swapEnvdBinary is the offline envd upgrade's one call into the host. Nil
	// means rootfs.SwapEnvdBinary; a test substitutes it to drive the decision
	// flow around the call -- which refusal defers, which failure still boots the
	// original, which one fails the boot -- without debugfs, NBD, systemd or
	// privileges. It mirrors the seam rootfs.swapIO provides one layer down, and
	// for the same reason: every one of those outcomes returns the same nil to the
	// resume, so nothing else can tell them apart.
	swapEnvdBinary func(ctx context.Context, rootfsPath, srcPath string) (rootfs.SwapResult, error)

	// bootNext is the boot step of a reboot in place. Nil means bootInPlace;
	// a test substitutes it to drive the hand-over, the reset loop and the
	// failure handling around the boot without Firecracker.
	bootNext bootNextFunc
}

// offlineSwap is the offline swap implementation this Factory should use.
func (f *Factory) offlineSwap() func(ctx context.Context, rootfsPath, srcPath string) (rootfs.SwapResult, error) {
	if f.swapEnvdBinary != nil {
		return f.swapEnvdBinary
	}

	return func(ctx context.Context, rootfsPath, srcPath string) (rootfs.SwapResult, error) {
		return rootfs.SwapEnvdBinary(ctx, rootfsPath, srcPath, f.config.OrchestratorBaseDir)
	}
}

// WithDataPlane makes the factory serve new sandboxes through dp instead of
// the in-process handler and NBD; nil keeps the current one. Sandboxes
// already running keep theirs.
func (f *Factory) WithDataPlane(dp DataPlane) *Factory {
	if dp != nil {
		f.dataPlane = dp
	}

	return f
}

// NewFactory builds the sandbox factory. It takes a context because it does
// context-carrying work of its own: it resolves the envd-binary-cache flag and,
// when that is on, starts the background warm of the promoted envd binary.
func NewFactory(
	ctx context.Context,
	config cfg.BuilderConfig,
	networkPool network.PoolInterface,
	devicePool *nbd.DevicePool,
	featureFlags *featureflags.Client,
	hostStatsDelivery hoststats.Delivery,
	cgroupManager cgroup.Manager,
	egressProxy network.EgressProxy,
	networkAssignHook NetworkAssignHook,
	sandboxes *Map,
) *Factory {
	if networkAssignHook == nil {
		networkAssignHook = NoopNetworkAssignHook{}
	}

	f := &Factory{
		Sandboxes:         sandboxes,
		config:            config,
		networkPool:       networkPool,
		devicePool:        devicePool,
		featureFlags:      featureFlags,
		hostStatsDelivery: hostStatsDelivery,
		cgroupManager:     cgroupManager,
		egressProxy:       egressProxy,
		networkAssignHook: networkAssignHook,
		// Constructed from config rather than injected: its only inputs are the
		// cache directory and the version probe, so every caller would pass the
		// same thing. It touches no filesystem until first used.
		//
		// nil when there is no directory to put copies in, so the call sites'
		// existing `cache != nil` guard disengages the resolver. A cache built on an
		// empty dir would instead pass that guard and then miss forever while
		// WarmAsync returned before it could even count the attempt -- both upgrade
		// paths silently off, with warms{} flat at zero, which is the one state the
		// warm counter exists to make distinguishable from a working node.
		envdBinCache: newEnvdBinCache(config.OrchestratorBaseDir),
		envdTargets:  &envdTargetVersions{},
		dataPlane:    NewInProcessDataPlane(),
		diskBudget:   newDiskBudget(),
		offlineGrows: newGrowTurns(maxOfflineGrows),
	}

	// Warm the promoted binary now rather than leaving it to the first resume that
	// wants it. A node boots long before it resumes anything, so this is where the
	// 13 MB read belongs: nothing waits on it here, and by the time an upgrade
	// needs the version the copy is already local.
	//
	// Gated, because with the flag off this would still read 13 MB and create a
	// directory on every node at boot -- small, but an observable difference where
	// there should be none. The cost of gating it is one DEFERRED upgrade per node
	// when the flag is first enabled: that first resume misses, skips the upgrade,
	// and the warm it kicks off makes the next one a hit.
	//
	// WarmAsync strips ctx's cancellation and gives the work its own deadline, so
	// the warm outlives whatever built the factory.
	//
	// Deciding WHAT to warm is on the same side of that boundary as the copy
	// itself, and deliberately so: resolving a version-pinned target stats the
	// artifact mount, which is the one thing here that can block for as long as
	// the mount wants to. This constructor runs on the orchestrator's startup
	// path, so doing it inline would let a wedged mount hold startup open with no
	// deadline -- the same read this cache exists to keep off the paths that wait.
	// Nothing consumes the result, so nothing needs it before the node starts.
	if featureFlags != nil {
		go func() {
			ctx := context.WithoutCancel(ctx)
			if !featureFlags.BoolFlag(ctx, featureflags.EnvdBinaryCacheFlag) {
				return
			}
			for _, p := range envdWarmTargets(ctx, featureFlags, config.HostEnvdPath) {
				f.envdBinCache.WarmAsync(ctx, p)
			}
		}()
	}

	return f
}

// envdBinCacheDir is where the host envd binary's node-local copies live. It is
// derived rather than configured: the directory is bounded and disposable, so
// nothing needs to relocate it independently of the orchestrator's base path.
//
// An unset base yields no directory rather than a relative one — filepath.Join
// would return "envdbin", a path under whatever the process's working
// directory happens to be, and a Factory built from a zero-value config (as
// tests do) would then create it.
func envdBinCacheDir(base string) string {
	if base == "" {
		return ""
	}

	return filepath.Join(base, "envdbin")
}

// envdWarmTargets is what the boot warm should prime: the binaries the two
// upgrade paths will actually ask for, deduplicated.
//
// Not simply HostEnvdPath. Either flag may name a concrete version, which resolves
// to a staged sibling (envd.<id>, or <id>/envd) rather than to the promoted path --
// and pinning a version is the normal way to canary a build. Warming only the
// promoted path on such a ramp gives it no pre-warm at all, while still paying a
// warm's cost and holding one of the cache's four slots for bytes nobody asks for.
//
// Resolved through the same helper the resolver uses, so the two cannot disagree
// about what a target names, and deliberately WITHOUT probing: the version does
// not matter here, only which file to copy.
//
// The promoted path is always included, even when both targets are off. It is what
// a target flag turning on will most often name, so warming it is what makes that
// first upgrade a hit instead of a deferral -- and the flags can ramp long after
// this node booted, when nothing re-runs this.
func envdWarmTargets(ctx context.Context, ff *featureflags.Client, hostEnvdPath string) []string {
	seen := map[string]struct{}{hostEnvdPath: {}}
	targets := []string{hostEnvdPath}
	for _, flag := range []featureflags.StringFlag{
		featureflags.EnvdUpgradeTargetFlag,
		featureflags.EnvdOfflineUpgradeTargetFlag,
	} {
		target := ff.StringFlag(ctx, flag)
		// Only a version-pinned target can name a file this list does not already
		// hold: "" and "off" name nothing, and "promoted" resolves to hostEnvdPath.
		// Skipped rather than resolved, because resolving stats the mount to
		// establish what these three values already tell us.
		switch target {
		case "", "off", "promoted":
			continue
		}

		candidate, _ := featureflags.EnvdUpgradeCandidate(ctx, target, hostEnvdPath)
		if candidate == "" {
			continue
		}
		if _, dup := seen[candidate]; dup {
			continue
		}
		seen[candidate] = struct{}{}
		targets = append(targets, candidate)
	}

	return targets
}

// newEnvdBinCache returns the node-local envd binary cache, or nil when there is
// no base path to derive a directory from -- a Config built as a struct literal,
// or ORCHESTRATOR_BASE_PATH set to the empty string, which env parsing treats as
// a value rather than as absent and so does not replace with the default.
func newEnvdBinCache(base string) *envdbin.Cache {
	dir := envdBinCacheDir(base)
	if dir == "" {
		return nil
	}

	return envdbin.NewCache(dir, buildenvd.GetEnvdVersion)
}

// EnvdBinCache is the node-local cache of the host envd binary, shared by the
// live-upgrade path (which delivers the binary to a running envd) and the
// offline swap path (which stages it into a rootfs before boot).
func (f *Factory) EnvdBinCache() *envdbin.Cache {
	return f.envdBinCache
}

// RecordingEnvdTargetVersion wraps a live upgrade's target version probe so that the
// running-version label of this node's sandboxes holds every version it reads.
func (f *Factory) RecordingEnvdTargetVersion(get func(context.Context, string) (string, error)) func(context.Context, string) (string, error) {
	return f.envdTargets.recording(get)
}

// runNetworkAssignHook calls the configured NetworkAssignHook.OnNetworkAssign
// synchronously and imposes no timeout; the implementation constrains its
// own duration. An error fails the start, unless the hook marked it
// optional: then it is logged and the start goes on. A panic is recovered,
// since nothing else between here and the process's main goroutine would,
// and fails the start like an error: the network may be half complete.
func (f *Factory) runNetworkAssignHook(ctx context.Context, sbx *Sandbox, reason NetworkAssignReason) (placement *orchestrator.SandboxNetworkPlacement, err error) {
	defer func() {
		if r := recover(); r != nil {
			sbx.log().Error(ctx, "sandbox network-assign hook panicked",
				logger.WithLifecycleID(sbx.LifecycleID),
				zap.Any("panic", r))
			placement, err = nil, fmt.Errorf("sandbox network-assign hook panicked: %v", r)
		}
	}()

	placement, err = f.networkAssignHook.OnNetworkAssign(ctx, sbx, reason)
	if _, optional := errors.AsType[optionalNetworkAssignError](err); optional {
		sbx.log().Warn(ctx, "sandbox network-assign hook failed, continuing",
			logger.WithLifecycleID(sbx.LifecycleID),
			zap.Error(err))
		err = nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to complete the sandbox network: %w", err)
	}
	// Set on the start span so failures later in the start keep the mode.
	telemetry.SetAttributes(ctx, attribute.String("sandbox.network_mode", string(networkModeOf(placement))))

	return placement, nil
}

// ErrEgressProxyUnsupported refuses an egress proxy to a sandbox whose
// network the network-assign hook placed while BYOPProxyRouterEnabledFlag
// is off: until then only the worker's own network carries one.
var ErrEgressProxyUnsupported = errors.New(sandbox_network.EgressProxyUnsupported)

// RunUpdate runs update as one update of sbx, as Sandbox.RunUpdate does.
// For a sandbox the network-assign hook gave a placement, it refuses an
// egress proxy in egress before anything commits while
// BYOPProxyRouterEnabledFlag is off under ctx, and tells the hook once an
// update committed and released the sandbox.
func (f *Factory) RunUpdate(ctx context.Context, sbx *Sandbox, egress *orchestrator.SandboxNetworkEgressConfig, update func() error) error {
	if sbx.NetworkPlacement != nil && egress.GetEgressProxyAddress() != "" &&
		!f.featureFlags.BoolFlag(ctx, featureflags.BYOPProxyRouterEnabledFlag) {
		return ErrEgressProxyUnsupported
	}
	if err := sbx.RunUpdate(update); err != nil {
		return err
	}
	if sbx.NetworkPlacement != nil {
		f.networkAssignHook.OnNetworkUpdate(ctx, sbx)
	}

	return nil
}

func (f *Factory) EgressProxy() network.EgressProxy {
	return f.egressProxy
}

// NewDirectPathMount opens host-side NBD access without a Firecracker VM.
func (f *Factory) NewDirectPathMount(backend block.Device, lg logger.Logger) *nbd.DirectPathMount {
	return nbd.NewDirectPathMount(backend, f.devicePool, f.featureFlags, lg)
}

// PreBootFn edits or inspects the rootfs at rootfsPath after it is ready and before Firecracker boots.
// rootfsPath is a file for DirectProvider or /dev/nbdX for NBDProvider.
// It returns the envd version it put on the rootfs, "" when it left the binary alone.
type PreBootFn func(ctx context.Context, rootfsPath string) (envdVersion string, err error)

type createOptions struct {
	deferMarkRunning    bool
	networkAssignReason NetworkAssignReason
	// endAt, when set, is the sandbox's end time instead of the timeout
	// counted from the create.
	endAt      time.Time
	preBoot    []PreBootFn
	handedOver *handedOver
	// rootDiskBytes, when set, is the size the root disk and its filesystem
	// grow to before the boot. It is an input of this one create, so that no
	// later boot of the sandbox, on an overlay with writes no snapshot has,
	// repeats it from a stored configuration.
	rootDiskBytes int64
}

// handedOver is the network slot and the started rootfs overlay a reboot in
// place moves from one Firecracker process to the next, with their releases.
type handedOver struct {
	diskID        string
	slot          *network.Slot
	rootfs        rootfs.Provider
	releaseSlot   func(ctx context.Context) error
	releaseRootfs func(ctx context.Context) error
	// releasePlane closes the data plane that serves the overlay; nil when
	// the previous lifecycle had nothing to hand over.
	releasePlane func(ctx context.Context) error
	// envdVersion is the envd an offline upgrade installed on the overlay, "" when
	// the template's own is on it; the next lifecycle's network admission reads it.
	envdVersion string
	// executionStartedAt is when the execution the next lifecycle continues
	// started; the network admission treats a started execution as one it
	// already placed.
	executionStartedAt time.Time
	// localParent is the node-local parent under the overlay, which the
	// next lifecycle's snapshots must still fold; nil when there is none.
	localParent *nodeLocalParent
}

type CreateOption func(*createOptions)

// WithDeferredMarkRunning skips marking the sandbox running inside CreateSandbox
// so the caller can mark it only after envd is ready, matching ResumeSandbox.
// Used by the reboot path, where the guest is cold-booting and must not be
// routable until envd answers.
func WithDeferredMarkRunning() CreateOption {
	return func(o *createOptions) { o.deferMarkRunning = true }
}

func withNetworkAssignReason(reason NetworkAssignReason) CreateOption {
	return func(o *createOptions) { o.networkAssignReason = reason }
}

// withHandedOver starts the sandbox on a slot and a started rootfs overlay
// taken from the previous process, instead of new ones. The new cleanup
// chain releases them, the error rollback included.
func withHandedOver(h *handedOver) CreateOption {
	return func(o *createOptions) { o.handedOver = h }
}

// withRootDiskBytes grows the root disk before the boot. Only a cold boot on a
// new overlay over a filesystem-only snapshot may ask for it: a failure throws
// the overlay away.
func withRootDiskBytes(size int64) CreateOption {
	return func(o *createOptions) { o.rootDiskBytes = size }
}

// withEndAt ends the sandbox at the caller's absolute end time instead of
// the timeout counted from the create, so the network-assign hook publishes
// the end the guest will have, and queue delay before the create cannot
// extend it.
func withEndAt(endAt time.Time) CreateOption {
	return func(o *createOptions) { o.endAt = endAt }
}

// WithPreBoot appends pre-boot steps. CreateSandbox runs them in the order given inside the pre-boot span,
// skipping nil steps and stopping at the first error.
func WithPreBoot(steps ...PreBootFn) CreateOption {
	return func(o *createOptions) {
		for _, step := range steps {
			if step != nil {
				o.preBoot = append(o.preBoot, step)
			}
		}
	}
}

type rootfsLifecycle interface {
	Start(ctx context.Context) error
	Close(ctx context.Context) error
}

// startRootfsProviderVia starts the provider and registers its Close through
// the handover, so a reboot in place can take the overlay over to the next
// process. Add runs late callbacks inline, so Start needs its own goroutine
// first: the NBD close path waits for Start to publish readiness.
func startRootfsProviderVia(ctx, execCtx context.Context, cleanup *Cleanup, provider rootfsLifecycle, release *handover, lg logger.Logger) {
	go func() {
		if err := provider.Start(execCtx); err != nil {
			lg.Error(ctx, "rootfs overlay error", zap.Error(err))
		}
	}()

	release.set(provider.Close)
	cleanup.Add(ctx, release.run)
}

// CreateSandbox creates the sandbox.
// IMPORTANT: You must Close() the sandbox after you are done with it.
func (f *Factory) CreateSandbox(
	ctx context.Context,
	config *Config,
	runtime sandboxtypes.RuntimeMetadata,
	template template.Template,
	sandboxTimeout time.Duration,
	rootfsCachePath string,
	processOptions fc.ProcessOptions,
	apiConfigToStore *orchestrator.SandboxConfig,
	opts ...CreateOption,
) (s *Sandbox, e error) {
	ctx, span := tracer.Start(ctx, "create sandbox")
	defer span.End()
	defer handleSpanError(span, &e)
	runtime.Workload = sandboxtypes.ResolveWorkload(runtime.SandboxType, runtime.SandboxID, runtime.BuildID, runtime.Workload)

	// A cold boot creates its own devices; a memory image's recorded ids do not apply.
	config.FirecrackerConfig = config.FirecrackerConfig.ForColdBoot()
	if err := refuseColdBootVcpus(config); err != nil {
		return nil, err
	}
	processOptions, err := coldBootMemoryHotplug(config, processOptions)
	if err != nil {
		return nil, err
	}
	memoryRequestMB, err := requestedMemoryHotplug(config.MemoryMB, config.RamMB, config.MemoryHotplugMB, 0, false)
	if err != nil {
		return nil, err
	}

	createOpts := createOptions{networkAssignReason: NetworkAssignReasonCreate}
	for _, opt := range opts {
		opt(&createOpts)
	}
	if createOpts.rootDiskBytes != 0 && (createOpts.handedOver != nil || rootfsCachePath != "") {
		return nil, errGrowNeedsNewOverlay
	}
	// Before this start opens a device, which a stuck node would keep as well.
	// The grow asks again, together with the space.
	if createOpts.rootDiskBytes != 0 {
		if err := f.diskBudget.checkDevices(); err != nil {
			return nil, err
		}
	}

	execCtx, execSpan := startExecutionSpan(ctx, runtime)

	exit := utils.NewErrorOnce()

	cleanup := NewCleanup()
	defer func() {
		if e != nil {
			cleanupErr := cleanup.Run(ctx)
			e = errors.Join(preserveConstructionCause(ctx, e), cleanupErr)
			handleSpanError(execSpan, &e)
			execSpan.End()
		}
	}()

	lifecycleID := uuid.NewString()

	// A handed-over slot and overlay belong to this lifecycle from here on:
	// their releases join the cleanup chain before anything that can fail, so
	// a boot that fails on its cgroup still returns them.
	var slotRelease, rootfsRelease, planeRelease *handover
	var networkRelease network.ReleaseNotify
	diskID := lifecycleID
	if h := createOpts.handedOver; h != nil {
		diskID = h.diskID
		// The slot's release carries this lifecycle's identity: the network
		// entry and its subscribers are per lifecycle, and the previous one
		// released its own when it handed the slot over.
		networkRelease = f.Sandboxes.NetworkRelease(runtime.SandboxID, lifecycleID)
		slotRelease = newHandover(returnNetworkSlot(f.networkPool, h.slot, networkRelease))
		cleanup.Add(ctx, slotRelease.run)
		// The data plane serving the overlay moves with it and keeps its
		// place in the chain: after the overlay's close, as before.
		planeRelease = newHandover(h.releasePlane)
		cleanup.Add(ctx, planeRelease.run)
		rootfsRelease = newHandover(h.releaseRootfs)
		cleanup.Add(ctx, rootfsRelease.run)
	}

	sandboxFiles := template.Files().NewSandboxFiles(runtime.SandboxID)
	cleanup.Add(ctx, cleanupFiles(f.config, sandboxFiles))

	// Fail before network or rootfs setup if a required CPU limit is unavailable.
	cgroupHandle, err := createCgroup(ctx, f.cgroupManager, sandboxFiles.SandboxCgroupName(), config.ConfiguredVmVcpus > config.Vcpu)
	if err != nil {
		return nil, err
	}
	defer releaseCgroupFD(ctx, cgroupHandle, runtime.SandboxID)
	cgroupRemovalRegistered := false
	defer cleanupIfNotRegistered(ctx, &e, &cgroupRemovalRegistered, cgroupHandle.Remove)

	var ipsPromise *utils.Promise[*network.Slot]
	if h := createOpts.handedOver; h != nil {
		ipsPromise = utils.NewPromise(func() (*network.Slot, error) { return h.slot, nil })
	} else {
		ipsPromise, slotRelease, networkRelease = f.getNetworkSlot(ctx, cleanup, config, runtime, lifecycleID)
	}

	sbxLogger := runtime.Logger()

	var rootfsProvider rootfs.Provider
	if h := createOpts.handedOver; h != nil {
		// Already started, under the first lifecycle's execution context; its
		// release joined the cleanup chain above.
		rootfsProvider = h.rootfs
	} else {
		rootfsProvider, rootfsRelease, planeRelease, err = f.startRootfs(ctx, execCtx, template, rootfsCachePath, processOptions.DiskWriteback, sandboxFiles, cleanup, runtime, config, sbxLogger)
		if err != nil {
			return nil, err
		}
		f.retireDisk(diskID, rootfsProvider, rootfsRelease, planeRelease)
		if disk, ok := rootfsProvider.(interface{ LeaveStuckOpen() }); ok && createOpts.rootDiskBytes != 0 {
			disk.LeaveStuckOpen()
		}
	}

	memfile, err := template.Memfile(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get memfile: %w", err)
	}

	memfileSize, err := memfile.Size(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get memfile size: %w", err)
	}

	// / ==== END of resources initialization ====
	ips, err := ipsPromise.Wait(ctx)
	if err != nil {
		return nil, err
	}

	if createOpts.rootDiskBytes != 0 {
		if err := f.growOffline(ctx, rootfsProvider, diskID, createOpts.rootDiskBytes); err != nil {
			return nil, fmt.Errorf("grow the root disk before the boot: %w", err)
		}
	}

	// Host-side filesystem changes run before the guest kernel takes charge. A
	// handed-over overlay arrives with the envd already installed on it.
	var offlineEnvdVersion string
	if h := createOpts.handedOver; h != nil {
		offlineEnvdVersion = h.envdVersion
	}
	if len(createOpts.preBoot) > 0 {
		rootfsPath, pathErr := rootfsProvider.Path()
		if pathErr != nil {
			return nil, fmt.Errorf("failed to get rootfs path for pre-boot hook: %w", pathErr)
		}

		if hookErr := telemetry.Observe0(ctx, tracer, "pre-boot hook", func(ctx context.Context) error {
			for _, step := range createOpts.preBoot {
				envdVersion, err := step(ctx, rootfsPath)
				if err != nil {
					return err
				}
				if envdVersion != "" {
					offlineEnvdVersion = envdVersion
				}
			}

			return nil
		}); hookErr != nil {
			return nil, fmt.Errorf("pre-boot hook failed: %w", hookErr)
		}
	}

	// Normal cleanup runs after final host stats and before rootfs close.
	cleanup.Add(ctx, cgroupHandle.Remove)
	cgroupRemovalRegistered = true

	fcHandle, err := fc.NewProcess(
		ctx,
		execCtx,
		f.config,
		ips,
		sandboxFiles,
		runtime.TeamID,
		config.FirecrackerConfig,
		rootfsProvider,
		fc.ConstantRootfsPaths,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to init FC: %w", err)
	}
	fcHandle.SetExitDrain(f.exitDrain(ctx, runtime, config))

	throttleConfig := featureflags.GetTCPFirewallEgressThrottleConfig(ctx, f.featureFlags)
	driveThrottleConfig := featureflags.GetBlockDriveThrottleConfig(ctx, f.featureFlags)

	telemetry.ReportEvent(ctx, "created fc client")

	fcPageSize := int64(header.PageSize)
	if config.HugePages {
		fcPageSize = int64(header.HugepageSize)
	}
	resources := &Resources{
		Slot:   ips,
		rootfs: rootfsProvider,
		memory: uffd.NewNoopMemory(memfileSize, fcPageSize),
	}

	endAt := createOpts.endAt
	if endAt.IsZero() {
		endAt = time.Now().Add(sandboxTimeout)
	}
	metadata := &Metadata{
		internalConfig: internalConfig{
			EnvdInitRequestTimeout: f.envdInitRequestTimeoutFor(ctx, config),
		},

		Config:  config,
		Runtime: runtime,

		startedAt: time.Now(),
		endAt:     endAt,
	}

	sbx := &Sandbox{
		LifecycleID:        lifecycleID,
		LifecycleStartedAt: time.Now().UTC(),
		envdTargets:        f.envdTargets,
		diskBudget:         f.diskBudget,
		diskID:             diskID,

		Resources:    resources,
		Metadata:     metadata,
		cgroupHandle: cgroupHandle,

		Template:  template,
		config:    f.config,
		files:     sandboxFiles,
		process:   fcHandle,
		sandboxes: f.Sandboxes,

		cleanup:      cleanup,
		featureFlags: f.featureFlags,

		APIStoredConfig: apiConfigToStore,

		egressProxy: f.egressProxy,
		networkHook: f.networkAssignHook,

		exit: exit,

		slotRelease:    slotRelease,
		networkRelease: networkRelease,
		rootfsRelease:  rootfsRelease,
		planeRelease:   planeRelease,
		executionSpan:  trace.SpanContextFromContext(execCtx),

		deviceDiskWriteback: processOptions.DiskWriteback,
	}
	// A cold boot starts with nothing plugged; the request is sent once the guest is up.
	sbx.memoryHotplugRequestedMB.Store(memoryRequestMB)

	// The network-assign hook reads the envd version the guest will boot and
	// whether the execution it continues has started.
	if offlineEnvdVersion != "" {
		sbx.offlineEnvdVersion.Store(&offlineEnvdVersion)
	}
	if h := createOpts.handedOver; h != nil && !h.executionStartedAt.IsZero() {
		sbx.SetExecutionStartedAt(h.executionStartedAt)
	}
	if h := createOpts.handedOver; h != nil && h.localParent != nil {
		sbx.localParent.Store(h.localParent)
	}

	sbx.updateAdmission.initialize()
	sbx.recordInitialDiskSize(ctx)
	f.Sandboxes.AssignNetwork(ctx, sbx)
	f.Sandboxes.reclaimLiveEntryOnCleanup(ctx, cleanup, runtime, sbx.LifecycleID)

	// Do not move this call: it must run after AssignNetwork above and
	// before fcHandle.Create below, so OnNetworkAssign always runs before
	// the guest can execute. A failure fails the start.
	if sbx.NetworkPlacement, err = f.runNetworkAssignHook(ctx, sbx, createOpts.networkAssignReason); err != nil {
		return nil, err
	}

	initializeHostStatsCollector(execCtx, sbx, runtime, config, f.hostStatsDelivery)

	// Collect a final stats sample on cleanup while the cgroup is still alive.
	cleanup.Add(ctx, func(ctx context.Context) error {
		if sbx.hostStatsCollector != nil {
			sbx.hostStatsCollector.Stop(ctx)
		}

		return nil
	})

	freePageHinting := fc.FCSupportsFreePageHinting(config.FirecrackerConfig.FirecrackerVersion) && config.FreePageHinting
	// A boot's balloon is whatever it is configured with here; a cold-booted
	// resume configures none.
	sbx.StampBalloonMode(balloonModeOf(bootBalloonCaps(config, freePageHinting)))
	sbx.resolvedVmVcpus = max(config.Vcpu, config.ConfiguredVmVcpus)
	sbx.memoryHotplugMB = processOptions.MemoryHotplugMB
	if memoryRequestMB > 0 {
		sbx.memoryResize.Store(&memoryResize{requestedMB: memoryRequestMB, coldBoot: true})
	}

	processOptions.ACPIPowerOff = acpiPowerOffFor(ctx, f.featureFlags, runtime, config)
	processOptions.Vsock = envdVsockDeviceFor(ctx, f.featureFlags, runtime, config, template.Metadata)
	if processOptions.Vsock {
		processOptions.VsockTxRateLimit = envdVsockTxRateLimit(ctx, f.featureFlags, runtime, config)
	}
	err = fcHandle.Create(
		ctx,
		runtime.LoggerMetadata(),
		config.RamMB,
		config.HugePages,
		config.FreePageReporting,
		freePageHinting,
		processOptions,
		fc.RateLimiterConfig{
			Ops:       fc.TokenBucketConfig(throttleConfig.Ops),
			Bandwidth: fc.TokenBucketConfig(throttleConfig.Bandwidth),
		},
		fc.RateLimiterConfig{
			Ops:       fc.TokenBucketConfig(driveThrottleConfig.Ops),
			Bandwidth: fc.TokenBucketConfig(driveThrottleConfig.Bandwidth),
		},
		cgroupHandle,
		config.Vcpu,
		config.ConfiguredVmVcpus,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create FC: %w", err)
	}
	telemetry.ReportEvent(ctx, "created fc process")

	sbx.SetChecks(NewChecks(sbx))

	// Stop the sandbox first if it is still running, otherwise do nothing
	cleanup.AddPriority(ctx, sbx.Stop)

	go func() {
		defer execSpan.End()

		ctx, span := tracer.Start(execCtx, "sandbox-exit-wait")
		defer span.End()

		// If the process exists, stop the sandbox properly
		fcErr := fcHandle.Exit.Wait()
		err := sbx.Stop(ctx)

		exit.SetError(errors.Join(err, fcErr))
	}()

	if !createOpts.deferMarkRunning {
		if err := f.Sandboxes.MarkRunning(ctx, sbx); err != nil {
			return nil, err
		}
	}

	return sbx, nil
}

// startRootfs builds and starts the root disk of a fresh start: the data
// plane's provider when it serves the disk, else NBD, or the Direct provider
// over a prepared rootfs file. The plane's Close joins the cleanup as soon as
// ForSandbox returns, so it runs on every failure after that point; the two
// handovers returned are the provider's close and the plane's close, in the
// order a reboot in place takes them.
func (f *Factory) startRootfs(
	ctx, execCtx context.Context,
	template template.Template,
	rootfsCachePath string,
	diskWriteback bool,
	sandboxFiles *storage.SandboxFiles,
	cleanup *Cleanup,
	runtime sandboxtypes.RuntimeMetadata,
	config *Config,
	sbxLogger logger.Logger,
) (rootfs.Provider, *handover, *handover, error) {
	sandboxPlane, err := f.dataPlane.ForSandbox(ctx, SandboxDataPlaneRequest{
		SandboxID:          runtime.SandboxID,
		UffdSocketPath:     sandboxFiles.SandboxUffdSocketPath(),
		RootfsCachePath:    sandboxFiles.SandboxCacheRootfsPath(f.config.StorageConfig),
		PreparedRootfsPath: rootfsCachePath,
		CacheDir:           f.config.DefaultCacheDir,
		Logger:             sbxLogger,
		Files:              sandboxFiles,
		FlagContext:        sandboxLDContext(runtime, config),
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("data plane for sandbox: %w", err)
	}
	// Registered before the disk is asked for, so it runs after the
	// provider's own close; a reboot in place takes it with the provider.
	planeRelease := newHandover(sandboxPlane.Close)
	cleanup.Add(ctx, planeRelease.run)

	rootFS, err := template.Rootfs(ctx)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to get rootfs: %w", err)
	}

	if provider, ok, err := sandboxPlane.Rootfs(ctx, rootFS); err != nil {
		return nil, nil, nil, fmt.Errorf("data plane rootfs provider: %w", err)
	} else if ok {
		if provider == nil {
			return nil, nil, nil, errors.New("data plane returned no rootfs provider")
		}

		telemetry.ReportEvent(ctx, "root disk served by the data plane")
		rootfsRelease := newHandover(nil)
		startRootfsProviderVia(ctx, execCtx, cleanup, provider, rootfsRelease, sbxLogger)

		return provider, rootfsRelease, planeRelease, nil
	}

	var rootfsProvider rootfs.Provider
	if rootfsCachePath == "" {
		rootfsProvider, err = rootfs.NewNBDProvider(
			ctx,
			rootFS,
			sandboxFiles.SandboxCacheRootfsPath(f.config.StorageConfig),
			f.devicePool,
			f.featureFlags,
			sbxLogger,
			nbd.WithGuestFlush(diskWriteback),
		)
	} else {
		rootfsProvider, err = rootfs.NewDirectProvider(
			ctx,
			rootFS,
			// Populate direct cache directly from the source file
			// This is needed for marking all blocks as dirty and being able to read them directly
			rootfsCachePath,
			sbxLogger,
		)
	}
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to create rootfs overlay: %w", err)
	}
	rootfsRelease := newHandover(nil)
	startRootfsProviderVia(ctx, execCtx, cleanup, rootfsProvider, rootfsRelease, sbxLogger)

	return rootfsProvider, rootfsRelease, planeRelease, nil
}

// Usage: defer handleSpanError(span, &err)
func handleSpanError(span trace.Span, err *error) {
	defer span.End()
	if err != nil && *err != nil {
		span.RecordError(*err)
		span.SetStatus(codes.Error, (*err).Error())
	}
}

// resumeOptions carries the optional knobs of ResumeSandbox.
type resumeOptions struct {
	executionStartedAt time.Time

	// denyEgress isolates the resumed sandbox from the network (except the
	// orchestrator control path) before it is resumed.
	denyEgress bool
	// skipLiveRegistration keeps the resumed sandbox out of the live registry
	// (not addressable, not counted, no health checks) for throwaways the caller
	// reaps itself.
	skipLiveRegistration bool
	// skipThaw makes a held /init ask envd to leave the workload frozen.
	skipThaw bool
	// inheritedEnvdVersion is the source handle's envd version for the held-init gate.
	inheritedEnvdVersion string
	// deferMarkRunning skips only MarkRunning and health-check startup inside
	// ResumeSandbox, leaving everything else (metrics, host stats, network
	// assignment) intact, so the caller can promote the sandbox to live itself
	// once a post-resume step has completed. Used by the resume-time envd
	// live-upgrade path so the sandbox is not routable during the sub-second
	// pre-/init auth window after the upgrade re-exec. Unlike skipLiveRegistration
	// the sandbox IS meant to go live — just later.
	deferMarkRunning bool
	// vmPaused returns the sandbox with its VM paused. See WithVMPaused.
	vmPaused   bool
	checkpoint *peerclient.CheckpointProvider
	// rebootOnReset boots the sandbox again on its disk when its guest resets
	// before envd first answers. Nil fails the resume.
	rebootOnReset StartRebootReport
	// lifecycleID, when set, is the lifecycle the resume starts. See
	// WithLifecycleID.
	lifecycleID string
	// guestMemoryReserved runs once the guest memory file is mapped. See
	// WithGuestMemoryReserved.
	guestMemoryReserved func()
}

// describesCustomerStart reports whether this resume's start-path telemetry describes a
// customer start, and so belongs in the fleet's startup numbers.
//
// One definition for every such counter, because they are read against each other: the
// prefetch harvest resumes EVERY memory pause with a copy of the original config, so a
// counter that includes throwaways and a counter that does not cannot be divided. It loses
// no signal — the sandbox's own resume reports the same thing moments later.
//
// The counters that follow it, exhaustively: the per-start KPI histograms (via
// skipStartupMetrics), the two envd-defaults volume counters recordEnvdDefaults emits,
// builtin_fallback in compareEnvdDefaults, the resume wp_mode counter, and the envd init
// instruments initEnvd records on a handle's first customer start: the call counter, the
// timestamp age, clock-correction and memory-protection histograms and the
// unobserved-handler and slow-dial counters. Deliberately NOT the mismatch counter, which reports a
// defect rather than sizing a population — a defect on a throwaway resume is still a defect.
func (o *resumeOptions) describesCustomerStart() bool {
	return !o.skipLiveRegistration
}

// ResumeOption customizes a ResumeSandbox call.
type ResumeOption func(*resumeOptions)

func WithExecutionStartedAt(startedAt time.Time) ResumeOption {
	return func(o *resumeOptions) { o.executionStartedAt = startedAt }
}

// WithDenyEgress denies all network egress for the resumed sandbox — except the
// orchestrator control path — before Firecracker is resumed, so neither envd
// init nor any briefly unfrozen workload can reach the network. It is used for
// the throwaway pause-resume prefetch harvest sandbox, which is reaped as soon
// as its resume working set has been recorded.
func WithDenyEgress() ResumeOption {
	return func(o *resumeOptions) { o.denyEgress = true }
}

// WithoutLiveRegistration resumes the sandbox without adding it to the live
// registry and without starting health checks. The sandbox is not addressable
// via the sandbox map, is not counted in the node's reported allocation, and
// emits no per-sandbox metrics — for throwaways (e.g. the pause-resume prefetch
// harvest) that the caller reaps itself rather than promoting to a live
// sandbox. The network IP mapping is still assigned so the resume's own
// teardown stays symmetric.
func WithoutLiveRegistration() ResumeOption {
	return func(o *resumeOptions) { o.skipLiveRegistration = true }
}

// WithDeferredLiveRegistration resumes the sandbox but defers MarkRunning and
// health-check startup to the caller, so the sandbox is not addressable via the
// sandbox map until the caller promotes it with Sandboxes.MarkRunning +
// Checks.Start. Used by the resume-time envd live-upgrade path to keep the
// sandbox out of routing during the sub-second pre-/init window after the
// upgrade re-exec. Everything else (metrics, host stats, network assignment)
// runs as normal, so — unlike WithoutLiveRegistration — the sandbox is a real,
// soon-to-be-live sandbox, not a throwaway.
func WithDeferredLiveRegistration() ResumeOption {
	return func(o *resumeOptions) { o.deferMarkRunning = true }
}

// WithVMPaused returns the sandbox once its snapshot is loaded into a paused
// Firecracker VM, so the guest has executed nothing. It skips the envd wait,
// live registration and health checks, and keeps every resource and the exit
// watch of an ordinary resume. The network assignment hook still runs before
// the load. The caller owns the sandbox: it runs it with Factory.ResumeVM or
// closes it.
func WithVMPaused() ResumeOption {
	return func(o *resumeOptions) { o.vmPaused = true }
}

// WithPostCopyRestore selects the migration checkpoint prefetch policy.
// Retained restores also start paused, so vmPaused alone cannot distinguish the two.
func WithPostCopyRestore(checkpoint *peerclient.CheckpointProvider) ResumeOption {
	return func(o *resumeOptions) { o.checkpoint = checkpoint }
}

// WithRebootOnGuestReset boots the sandbox again on its own disk when its
// guest resets before envd first answers (it was paused while shutting down
// or restarting), instead of failing the resume. report receives what the
// reboot did before ResumeSandbox returns.
func WithRebootOnGuestReset(report StartRebootReport) ResumeOption {
	return func(o *resumeOptions) { o.rebootOnReset = report }
}

// WithLifecycleID resumes the sandbox under lifecycleID instead of a fresh
// one, for a caller that named the lifecycle before the VM existed. The ID
// must be unique to this Firecracker process, as a fresh one is.
func WithLifecycleID(lifecycleID string) ResumeOption {
	return func(o *resumeOptions) { o.lifecycleID = lifecycleID }
}

// ThrowawayResumeOptions are the resume options for a caller-reaped throwaway
// (e.g. the pause-resume prefetch harvest): network-isolated and kept out of the
// live registry. It is the single source of truth for that option set so callers
// can't drift, and so the set can be asserted in one place.
func ThrowawayResumeOptions() []ResumeOption {
	return []ResumeOption{WithDenyEgress(), WithoutLiveRegistration(), WithSkippedThaw()}
}

// WithSkippedThaw makes a resume whose /init takes the held request send thaw: "skip", so
// envd leaves the workload frozen and the workload never runs. For the prefetch harvest's
// throwaway, whose trace then holds no workload fault past the /init response, and which
// is reaped once that trace is read. No other resume may carry it: nothing would thaw that
// workload. On a resume that runs the legacy loop it changes nothing, and envd thaws inline
// as it does today.
func WithSkippedThaw() ResumeOption {
	return func(o *resumeOptions) { o.skipThaw = true }
}

// WithInheritedEnvdVersion gives the held-init gate the envd version of the handle a
// throwaway is resumed from, read ahead of the template-baked one: the snapshot was taken
// from that envd process, so its version describes the envd that will answer, even when a
// live upgrade left the build record's version behind. It outranks the version the snapshot
// recorded at pause (metadata.Template.RunningEnvdVersion). An empty v is ignored.
func WithInheritedEnvdVersion(v string) ResumeOption {
	return func(o *resumeOptions) { o.inheritedEnvdVersion = v }
}

// WithGuestMemoryReserved runs f once the resume has mapped the guest memory
// file: the mapping reserves a hugepage guest's pages, so the pool shows them
// from then on. f does not run for a restore that maps no guest memory file,
// nor for a resume that may boot its guest again (WithRebootOnGuestReset):
// that boot takes its memory without reserving it.
func WithGuestMemoryReserved(f func()) ResumeOption {
	return func(o *resumeOptions) { o.guestMemoryReserved = f }
}

// reportGuestMemoryReserved runs the WithGuestMemoryReserved callback if
// memory holds the mapped guest memory file and no boot can follow.
func (o *resumeOptions) reportGuestMemoryReserved(ctx context.Context, memory uffd.MemoryBackend) {
	if o.guestMemoryReserved != nil && o.rebootOnReset == nil && memory.PeekMemfd(ctx) != nil {
		o.guestMemoryReserved()
	}
}

// ErrVcpuExceedsSnapshot is fc.ErrVcpuExceedsSnapshot, so a refusal before and after the snapshot loads match.
var ErrVcpuExceedsSnapshot = fc.ErrVcpuExceedsSnapshot

// GuestMemoryError is block.GuestMemoryError: the hugepage pool could not back
// the guest memory at the handshake mmap.
type GuestMemoryError = block.GuestMemoryError

// resumeVmVcpus uses recorded VM capacity, or infers it from the request for
// legacy snapshots. It never trusts guest reports or scans host cgroups. A VM
// smaller than the target is refused only when a VM size was given (the request's
// max_vcpus, or the size a reboot booted, which is never below vcpu); otherwise it
// resumes as before and is reported later.
func resumeVmVcpus(targetOnlineVcpus, configuredVmVcpus, recordedVmVcpus int64) (int64, error) {
	resolvedVmVcpus := recordedVmVcpus
	if resolvedVmVcpus == 0 {
		resolvedVmVcpus = max(targetOnlineVcpus, configuredVmVcpus)
	}
	if targetOnlineVcpus > resolvedVmVcpus && configuredVmVcpus > 0 {
		return 0, fmt.Errorf("%w: snapshot has %d vcpus, request asks for %d", ErrVcpuExceedsSnapshot, resolvedVmVcpus, targetOnlineVcpus)
	}

	return resolvedVmVcpus, nil
}

// ResumeSandbox resumes the sandbox from already saved template or snapshot.
// IMPORTANT: You must Close() the sandbox after you are done with it.
func (f *Factory) ResumeSandbox(
	ctx context.Context,
	t template.Template,
	config *Config,
	runtime sandboxtypes.RuntimeMetadata,
	startedAt time.Time,
	endAt time.Time,
	apiConfigToStore *orchestrator.SandboxConfig,
	opts ...ResumeOption,
) (s *Sandbox, e error) {
	ctx, span := tracer.Start(ctx, "resume sandbox")
	defer span.End()
	defer handleSpanError(span, &e)
	runtime.Workload = sandboxtypes.ResolveWorkload(runtime.SandboxType, runtime.SandboxID, runtime.BuildID, runtime.Workload)

	// The neighbours this resume competes with, sampled before it adds its own
	// work; the host's CPU share over the resume is read when it ends.
	otherResumes := resumesInFlight.Add(1) - 1
	defer resumesInFlight.Add(-1)
	span.SetAttributes(resumeNodeAttrs(otherResumes, prefetch.SampleActivity())...)
	span.SetAttributes(attribute.Bool("sandbox.hugepages", config.HugePages))
	hostCPU, hostCPUOK := sampleHostCPU()
	defer func() {
		span.SetAttributes(resumeHostAttrs(hostCPU, hostCPUOK)...)
	}()

	var ropts resumeOptions
	for _, opt := range opts {
		opt(&ropts)
	}

	execCtx, execSpan := startExecutionSpan(ctx, runtime)

	exit := utils.NewErrorOnce()

	cleanup := NewCleanup()
	defer func() {
		if e != nil {
			cleanupErr := cleanup.Run(ctx)
			e = errors.Join(preserveConstructionCause(ctx, e), cleanupErr)
			handleSpanError(execSpan, &e)
			execSpan.End()
		}
	}()

	meta, err := t.Metadata()
	if err != nil {
		return nil, fmt.Errorf("failed to get metadata: %w", err)
	}
	telemetry.ReportEvent(ctx, "got metadata")

	// Validate the requested CPU count before starting UFFD, prefetch, network,
	// rootfs, or memory initialization. The snapshot metadata is authoritative
	// for new snapshots; legacy callers carry the original capacity in max_vcpus.
	resolvedVmVcpus, err := resumeVmVcpus(config.Vcpu, config.ConfiguredVmVcpus, meta.VcpuCount)
	if err != nil {
		return nil, err
	}
	if err := refuseEnvdTokenReplacement(meta, config.Envd.AccessToken, !config.SkipEnvdWait); err != nil {
		return nil, err
	}
	if err := config.FirecrackerConfig.RefuseMemoryHotplugRestore(meta.MemoryHotplugMB); err != nil {
		return nil, err
	}
	memoryRequestMB, err := requestedMemoryHotplug(config.MemoryMB, config.RamMB, meta.MemoryHotplugMB, meta.MemoryHotplugRequestedMB, true)
	if err != nil {
		return nil, err
	}

	lifecycleID := ropts.lifecycleID
	if lifecycleID == "" {
		lifecycleID = uuid.NewString()
	}

	sandboxFiles := t.Files().NewSandboxFiles(runtime.SandboxID)
	cleanup.Add(ctx, cleanupFiles(f.config, sandboxFiles))

	// Before any other resource: a sandbox that needs a limit and cannot get one fails here, cheaply.
	cgroupHandle, cgroupErr := createCgroup(ctx, f.cgroupManager, sandboxFiles.SandboxCgroupName(), resolvedVmVcpus > config.Vcpu)
	if cgroupErr != nil {
		return nil, cgroupErr
	}
	defer releaseCgroupFD(ctx, cgroupHandle, runtime.SandboxID)
	cgroupRemovalRegistered := false
	defer cleanupIfNotRegistered(ctx, &e, &cgroupRemovalRegistered, cgroupHandle.Remove)

	telemetry.ReportEvent(ctx, "created sandbox files")

	// Identity shared by everything this resume logs on the sandbox's behalf:
	// the uffd backend (and its serve loop) and the prefetcher.
	sbxLogger := runtime.Logger()

	// Uffd initialization
	fcUffdPath := sandboxFiles.SandboxUffdSocketPath()
	// The data plane decides what serves this sandbox's memory and disk: the
	// in-process handler and NBD unless the edition supplies its own. The
	// template rootfs is handed over as a getter so a data plane that does
	// not serve the disk never waits for it here, ahead of the memory and
	// network work below.
	// A profile can restore through the userfaultfd backend alone: the version
	// gate would switch memfd and synchronous write-protect on for any current
	// Firecracker. Decided before the data plane is asked, which may need to
	// know whether its memory handler gets a memfd.
	restore := config.GuestProfile().Restore()
	useMemfd := !restore.NoMemfd && fc.FCSupportsMemfd(config.FirecrackerConfig.FirecrackerVersion) &&
		f.featureFlags.BoolFlag(ctx, featureflags.UseMemFdFlag, sandboxLDContext(runtime, config))
	sandboxPlane, err := f.dataPlane.ForSandbox(ctx, SandboxDataPlaneRequest{
		SandboxID:       runtime.SandboxID,
		UffdSocketPath:  fcUffdPath,
		RootfsCachePath: sandboxFiles.SandboxCacheRootfsPath(f.config.StorageConfig),
		CacheDir:        f.config.DefaultCacheDir,
		Logger:          sbxLogger,
		Files:           sandboxFiles,
		FlagContext:     sandboxLDContext(runtime, config),
		GuestMemfd:      useMemfd,
	})
	if err != nil {
		return nil, fmt.Errorf("data plane for sandbox: %w", err)
	}
	// Registered before either device is asked for, so it runs after the
	// handler's and the provider's own teardown, on every path from here; a
	// reboot in place takes it with the disk. Once the device constructors
	// exist below, the entry waits for them first, unless the plane is the
	// in-process one, whose Close releases nothing.
	planeRelease := newHandover(sandboxPlane.Close)
	cleanup.Add(ctx, planeRelease.run)
	// The device constructors run under a context a failed resume cancels
	// before its cleanup runs, so they unwind instead of holding the failed
	// request until a cold fetch or a device acquisition completes. It is
	// cancelled on the way out of a success too, once every constructor has
	// returned, like the request context it derives from.
	constructCtx, cancelConstruct := context.WithCancelCause(ctx)
	defer func() {
		if e != nil {
			cancelConstruct(fmt.Errorf("the resume failed before its devices were built: %w", e))

			return
		}
		cancelConstruct(nil)
	}()

	// Choose once before the devices can read the checkpoint. A restore with
	// no prefetch mapping still belongs to the selected group.
	postCopy := ropts.checkpoint != nil
	var postCopySource string
	var postCopyMaxMiB int
	if postCopy {
		postCopyMaxMiB = f.featureFlags.IntFlag(ctx, featureflags.MigrationCheckpointPrefetchMaxMiBFlag, sandboxLDContext(runtime, config))
		postCopySource = resumePrefetchInit
		if postCopyMaxMiB > 0 {
			postCopySource = resumePrefetchBoth
		}
		ropts.checkpoint.BeginRestore(ctx, postCopySource)
	}

	uffdPromise := utils.NewPromise(func() (uffd.Handler, error) {
		memfile, err := t.Memfile(constructCtx)
		if err != nil {
			return nil, fmt.Errorf("failed to get memfile: %w", err)
		}

		telemetry.ReportEvent(ctx, "got template memfile")

		// A resume that failed meanwhile has cancelled construction: do not
		// ask the plane for a handler that would only be started and stopped.
		if err := constructCtx.Err(); err != nil {
			return nil, fmt.Errorf("memory handler not built: %w", context.Cause(constructCtx))
		}

		u, err := sandboxPlane.Memory(constructCtx, memfile)
		if err != nil {
			return nil, fmt.Errorf("data plane memory handler: %w", err)
		}
		if u == nil {
			return nil, errors.New("data plane returned no memory handler")
		}
		u.SetMemfdUnusedTail(memoryHotplugUnusedBytes(meta.MemoryHotplugMB, 0, memoryRequestMB))

		return u, nil
	})

	prefetchCtx, cancelPrefetch := context.WithCancel(execCtx)
	if ropts.vmPaused {
		// Keep prefetch in the paused restore trace while the sandbox owns cancellation.
		prefetchCtx = trace.ContextWithSpanContext(prefetchCtx, trace.SpanContextFromContext(ctx))
	}

	prefetchSetupCtx := ctx
	var prefetchRunDone chan struct{}
	if postCopy {
		// Teardown must also unblock prefetch if it is still setting up.
		prefetchSetupCtx = prefetchCtx
		prefetchRunDone = make(chan struct{})
	}
	stopPrefetch := func() {
		cancelPrefetch()
		if prefetchRunDone != nil {
			// The template owner can unmap the checkpoint cache as soon as cleanup returns.
			<-prefetchRunDone
		}
	}
	cleanup.AddPriority(ctx, func(context.Context) error {
		stopPrefetch()

		return nil
	})

	// Closed once the prefaulting prefetcher finished, or will not run: a shrink's release of
	// unplugged slots waits for it, so no prefetched page lands in a slot after its release.
	prefetchDone := make(chan struct{})
	go func() {
		if prefetchRunDone != nil {
			defer close(prefetchRunDone)
		}
		prefaultFinished := false
		defer func() {
			if !prefaultFinished {
				close(prefetchDone)
			}
		}()
		memfile, err := t.Memfile(prefetchSetupCtx)
		if err != nil || (postCopy && prefetchSetupCtx.Err() != nil) {
			return
		}

		// Start background prefetchers as early as possible. Fetching from
		// source starts immediately; copying (when prefaulting) waits for uffd.
		//
		// Up to two independent mappings are replayed on a resume. Ordinary
		// resumes use the resume-prefetch-source flag. Post-copy restores use
		// the init trace and fetch the last-cycle diff when the migration cap is positive.
		//  - The init trace (meta.Prefetch.Memory): the build-time
		//    create-from-template / checkpoint read-hot startup working set.
		//    Prefaulted, exactly as today.
		//  - The last-cycle diff: the pages this sandbox's last resume→pause
		//    cycle wrote — its own pause diff, derived from the memfile header
		//    (see buildDiffMemoryPrefetchMapping) — a good predictor of the
		//    next cycle's working set. Replayed FETCH-ONLY: it warms the cache
		//    and lets the guest fault, because prefaulting a multi-GiB diff
		//    would load UFFDIO_COPY onto the resume-critical path for no
		//    workload gain and would regress warm resumes.
		// The default ordinary source "init" selects only the init trace.
		// Pause/resume normally has no init trace
		// (SameVersionTemplate drops it), so with source=last-cycle/both the
		// last-cycle diff usually runs alone. When both exist, the small init
		// trace runs first and last-cycle follows it (a barrier), keeping the
		// large last-cycle fetch off the resume-critical path. A memfile still
		// copied from a migration source is prefetched the same way, as
		// background reads (see resumePrefetchContext).
		source, maxMiB := postCopySource, postCopyMaxMiB
		var ldCtx ldcontext.Context
		if !postCopy {
			ldCtx = sandboxLDContext(runtime, config)
			source = f.featureFlags.StringFlag(ctx, featureflags.ResumePrefetchSourceFlag, ldCtx)
		}
		useInit, useLastCycle := selectResumePrefetch(source)

		var initMapping *metadata.MemoryPrefetchMapping
		if useInit && meta.Prefetch != nil {
			initMapping = meta.Prefetch.Memory
		}
		initOrigin := meta.Prefetch.InitOrigin()

		var lastCycleMapping *metadata.MemoryPrefetchMapping
		if useLastCycle {
			lastCycleMapping = buildDiffMemoryPrefetchMapping(memfile.Header())
			if !postCopy {
				maxMiB = f.featureFlags.IntFlag(ctx, featureflags.ResumeLastCyclePrefetchMaxMiBFlag, ldCtx)
			}
			lastCycleMapping = capResumePrefetch(lastCycleMapping, maxMiB)
		}

		// Record the chosen source, the init mapping's origin and the sizes they
		// resolved to, so a resume can be cohorted by prefetch source and by who
		// produced its mapping (guards against flag misconfiguration) and the
		// last-cycle set size is visible per resume.
		_, prefetchSpan := tracer.Start(ctx, "resume-prefetch-context")
		prefetchAttrs := []attribute.KeyValue{
			attribute.String("resume.prefetch.source", source),
			attribute.String("resume.prefetch.init_origin", initOrigin),
			attribute.Int("resume.prefetch.init_blocks", initMapping.Count()),
			attribute.Int("resume.prefetch.last_cycle_blocks", lastCycleMapping.Count()),
		}
		if prefetchSpan.IsRecording() || execSpan.IsRecording() {
			prefetchAttrs = append(prefetchAttrs,
				attribute.Float64("resume.prefetch.init_cached_pct", cachedPercent(prefetchSetupCtx, memfile, initMapping)),
				attribute.Float64("resume.prefetch.last_cycle_cached_pct", cachedPercent(prefetchSetupCtx, memfile, lastCycleMapping)),
			)
		}
		execSpan.SetAttributes(prefetchAttrs...)
		// The execution span ends when the sandbox exits; this short span makes
		// the prefetch context available as soon as the resume is complete.
		prefetchSpan.SetAttributes(prefetchAttrs...)
		prefetchSpan.End()

		if initMapping == nil && lastCycleMapping == nil {
			return
		}

		fcUffd, err := uffdPromise.Wait(prefetchSetupCtx)
		if err != nil {
			return
		}

		telemetry.ReportEvent(ctx, "starting prefetcher")

		readCtx := resumePrefetchContext(prefetchCtx, memfile)
		// A backend that installs the mapping itself takes the list once
		// and keeps its own guard against released ranges, so nothing
		// here writes guest memory and the init pass below, when the
		// backend wants it at all, only fetches, to warm the cache the
		// backend reads from.
		var handedOver, warmCache bool
		if initMapping != nil {
			handedOver, warmCache = handOverInitPrefault(prefetchCtx, sbxLogger, fcUffd, initMapping)
		}
		if handedOver {
			close(prefetchDone)
			prefaultFinished = true
		}
		// Init trace first, prefaulted. Start waits for fetch and copy before
		// the last-cycle fetch begins.
		if initMapping != nil && initPrefetchPassWanted(handedOver, warmCache) {
			p := prefetch.New(sbxLogger, memfile, fcUffd, initMapping, f.featureFlags)
			p.RestorePaused = ropts.vmPaused
			p.PostCopySource = postCopySource
			p.Prefault = !handedOver
			if err := p.Start(readCtx); err != nil {
				sbxLogger.Error(ctx, "failed to start init prefetcher", zap.Error(err))
			}
		}
		// The last-cycle prefetch below only fetches; nothing after this point writes guest memory.
		if !handedOver {
			close(prefetchDone)
			prefaultFinished = true
		}

		// Last-cycle diff, fetch-only.
		if lastCycleMapping != nil {
			p := prefetch.New(sbxLogger, memfile, fcUffd, lastCycleMapping, f.featureFlags)
			p.RestorePaused = ropts.vmPaused
			p.PostCopySource = postCopySource
			p.Prefault = false
			if err := p.Start(readCtx); err != nil {
				sbxLogger.Error(ctx, "failed to start last-cycle prefetcher", zap.Error(err))
			}
		}
	}()

	// Slot initialization
	ipsPromise, slotRelease, networkRelease := f.getNetworkSlot(ctx, cleanup, config, runtime, lifecycleID)

	// Rootfs initialization
	rootfsRelease := newHandover(nil)
	overlayPromise := utils.NewPromise(func() (rootfs.Provider, error) {
		readonlyRootfs, err := t.Rootfs(constructCtx)
		if err != nil {
			return nil, fmt.Errorf("failed to get rootfs: %w", err)
		}

		telemetry.ReportEvent(ctx, "got template rootfs")

		// A resume that failed meanwhile has cancelled construction: do not
		// ask the plane for a disk, and do not build the NBD overlay, since
		// starting either only to close it would hold the failed resume on
		// a device attach.
		if err := constructCtx.Err(); err != nil {
			return nil, fmt.Errorf("rootfs not built: %w", context.Cause(constructCtx))
		}

		if provider, ok, err := sandboxPlane.Rootfs(constructCtx, readonlyRootfs); err != nil {
			return nil, fmt.Errorf("data plane rootfs provider: %w", err)
		} else if ok {
			if provider == nil {
				return nil, errors.New("data plane returned no rootfs provider")
			}

			telemetry.ReportEvent(ctx, "root disk served by the data plane")
			startRootfsProviderVia(ctx, execCtx, cleanup, provider, rootfsRelease, sbxLogger)

			return provider, nil
		}

		if err := constructCtx.Err(); err != nil {
			return nil, fmt.Errorf("rootfs overlay not built: %w", context.Cause(constructCtx))
		}

		overlay, err := rootfs.NewNBDProvider(
			constructCtx,
			readonlyRootfs,
			sandboxFiles.SandboxCacheRootfsPath(f.config.StorageConfig),
			f.devicePool,
			f.featureFlags,
			sbxLogger,
			nbd.WithGuestFlush(meta.DiskWriteback),
		)
		if err != nil {
			return nil, fmt.Errorf("failed to create rootfs overlay: %w", err)
		}

		telemetry.ReportEvent(ctx, "created rootfs overlay")

		startRootfsProviderVia(ctx, execCtx, cleanup, overlay, rootfsRelease, sbxLogger)

		return overlay, nil
	})

	// Memory initialization
	memoryPromise := utils.NewPromise(func() (struct{}, error) {
		fcUffd, err := uffdPromise.Wait(ctx)
		if err != nil {
			return struct{}{}, err
		}

		err = serveMemory(
			execCtx,
			cleanup,
			fcUffd,
		)
		if err != nil {
			return struct{}{}, fmt.Errorf("failed to serve memory: %w", err)
		}

		telemetry.ReportEvent(ctx, "started serving memory")

		return struct{}{}, nil
	})

	// A resume that fails here returns while a device constructor may still
	// be running: the plane closes once all of them have finished, so neither
	// device is asked for after Close and their late teardown comes first.
	// The in-process plane has nothing to close, so a failed resume on the
	// default path does not wait for its constructors to unwind.
	if _, inProcess := sandboxPlane.(inProcessPlane); !inProcess {
		planeRelease.set(closeDataPlaneAfter(sandboxPlane, uffdPromise.Done(), overlayPromise.Done(), memoryPromise.Done()))
	}

	// Wait for all resources to be initialized
	ips, err := ipsPromise.Wait(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get network slot: %w", err)
	}

	telemetry.ReportEvent(ctx, "got network slot")

	// Isolate the sandbox from the network before it is resumed, so that neither
	// envd init nor any briefly unfrozen workload can egress while it runs. This
	// must happen before fcHandle.Resume below — denying on the returned handle
	// would be too late, as ResumeSandbox blocks until envd init has completed.
	if ropts.denyEgress {
		if err := ips.DenyEgress(ctx); err != nil {
			return nil, fmt.Errorf("failed to deny egress for resumed sandbox: %w", err)
		}

		telemetry.ReportEvent(ctx, "denied egress for resumed sandbox")
	}

	overlay, err := overlayPromise.Wait(ctx)
	if err != nil {
		return nil, err
	}
	f.retireDisk(lifecycleID, overlay, rootfsRelease, planeRelease)

	_, err = memoryPromise.Wait(ctx)
	if err != nil {
		return nil, err
	}

	// Both devices exist and the VM has not resumed: a plane whose disk
	// writes guest memory outside the handler binds the two here, and the
	// backend it returns is what pause, export and metrics see from now on.
	boundMemory, err := bindDataPlaneMemory(ctx, sandboxPlane, uffdPromise, overlay)
	if err != nil {
		return nil, err
	}
	// ==== END of resources initialization ====

	rootfs, err := t.Rootfs(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get rootfs overlay: %w", err)
	}

	// The snapshot was taken from a guest booted with this template, so it labels the build
	// cohort a resume belongs to.
	cpuTemplate := cputemplate.AppliedDigest(meta.CPUTemplate)
	span.SetAttributes(attribute.String("sandbox.cpu_template", cpuTemplate))

	// The default user lives only in the restored envd's memory, so a resume that sends it
	// empty is correct only for as long as that process survives. Replace it — a live
	// upgrade re-execs into a new image with no such state — and every request that omits a
	// user resolves to the built-in fallback instead of the template's user, silently, for
	// the rest of the sandbox's life. Re-send it, so the identity is delivered rather than
	// inherited.
	//
	// Only when the metadata establishes what the build sent (see EnvdDefaultUser). When it
	// cannot, the restored process still holds the right value and sending nothing preserves
	// it; sending a guess would overwrite it permanently and without a signal.
	//
	// The workdir is never re-sent, for the same reason and deliberately: it is unprovable
	// from the metadata. That leaves a resumed sandbox's cwd falling back to the resolved
	// user's home, which is what it already did — identical to sending nothing, as today.
	//
	// A config arriving with a user already set does not skip the counter, it changes its
	// source label. No external caller supplies one (finalize, the one build phase that
	// does, goes through CreateSandbox), but this function MUTATES the config it is given
	// and the checkpoint path hands that same config back for the sandbox's next life, so
	// the second resume finds the first one's value in place. Counting only the derived
	// starts would drop those resumes from applied and workdir_withheld while the
	// live-upgrade gate still reads the withheld term off the sandbox — letting
	// gated{unprovable_workdir} exceed its own denominator, which is the divergence the
	// single derivation below exists to prevent.
	//
	// Whether a recorded workdir is being left in the running process rather than re-sent:
	// replacing the process drops a workdir that only this metadata remembers and that
	// nothing afterwards can restore. Computed ONCE, and taken by both readers — the counter
	// below and the live-upgrade gate, which reads it back off the sandbox. Two derivations
	// would let gated{unprovable_workdir} exceed workdir_withheld, and that ratio is how the
	// gate's cost is meant to be read.
	workdirWithheld := envdWorkdirWithheld(meta, config.Envd.DefaultWorkdir)

	defaultUser, defaultsSource := resolveEnvdDefaultUser(meta, config.Envd.DefaultUser)
	config.Envd.DefaultUser = defaultUser

	if ropts.describesCustomerStart() {
		recordEnvdDefaults(ctx, defaultsSource, runtime.SandboxType, workdirWithheld)
	}

	// Normal cleanup runs after final host stats and before rootfs close.
	cleanup.Add(ctx, cgroupHandle.Remove)
	cgroupRemovalRegistered = true

	fcHandle, fcErr := fc.NewProcess(
		ctx,
		execCtx,
		f.config,
		ips,
		sandboxFiles,
		runtime.TeamID,
		// The versions need to base exactly the same as the paused sandbox template because of the FC compatibility.
		config.FirecrackerConfig,
		overlay,
		fc.RootfsPaths{
			TemplateVersion: meta.Version,
			TemplateID:      config.BaseTemplateID,
			BuildID:         rootfs.Header().Metadata.BaseBuildId.String(),
		},
	)
	if fcErr != nil {
		return nil, fmt.Errorf("failed to create FC: %w", fcErr)
	}
	fcHandle.SetExitDrain(f.exitDrain(ctx, runtime, config))

	resumeThrottleConfig := featureflags.GetTCPFirewallEgressThrottleConfig(ctx, f.featureFlags)
	resumeDriveThrottleConfig := featureflags.GetBlockDriveThrottleConfig(ctx, f.featureFlags)

	telemetry.ReportEvent(ctx, "created FC process")

	// todo: check if kernel, firecracker, and envd versions exist
	snapfile, err := t.Snapfile()
	if err != nil {
		return nil, fmt.Errorf("failed to get snapfile: %w", err)
	}

	telemetry.ReportEvent(ctx, "got snapfile")

	fcUffd, err := uffdPromise.Wait(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get uffd: %w", err)
	}

	resources := &Resources{
		Slot:   ips,
		rootfs: overlay,
		memory: boundMemory,
	}

	metadata := &Metadata{
		internalConfig: internalConfig{
			EnvdInitRequestTimeout: f.envdInitRequestTimeoutFor(ctx, config),
		},

		Config:  config,
		Runtime: runtime,

		startedAt:          startedAt,
		endAt:              endAt,
		executionStartedAt: ropts.executionStartedAt,
	}

	sbx := &Sandbox{
		LifecycleID:        lifecycleID,
		LifecycleStartedAt: time.Now().UTC(),
		envdTargets:        f.envdTargets,
		diskBudget:         f.diskBudget,
		diskID:             lifecycleID,

		Resources:    resources,
		Metadata:     metadata,
		cgroupHandle: cgroupHandle,

		Template:  t,
		config:    f.config,
		files:     sandboxFiles,
		process:   fcHandle,
		sandboxes: f.Sandboxes,

		cleanup:      cleanup,
		featureFlags: f.featureFlags,

		APIStoredConfig: apiConfigToStore,
		egressProxy:     f.egressProxy,
		networkHook:     f.networkAssignHook,

		exit: exit,

		slotRelease:    slotRelease,
		networkRelease: networkRelease,
		rootfsRelease:  rootfsRelease,
		planeRelease:   planeRelease,
		executionSpan:  trace.SpanContextFromContext(execCtx),

		// A throwaway resume keeps its warm, customer-indistinguishable start out
		// of the per-resume KPI histograms (see WaitForEnvd).
		skipStartupMetrics: !ropts.describesCustomerStart(),
		resolvedVmVcpus:    resolvedVmVcpus,
		memoryHotplugMB:    meta.MemoryHotplugMB,
		prefetchDone:       prefetchDone,

		skipThaw:             ropts.skipThaw,
		inheritedEnvdVersion: resumeGateEnvdVersion(ropts.inheritedEnvdVersion, meta.RunningEnvdVersion),

		deviceDiskWriteback: meta.DiskWriteback,
	}
	if postCopy {
		sbx.stopPostCopyPrefetch = stopPrefetch
	}
	sbx.memoryHotplugRequestedMB.Store(memoryRequestMB)
	if sh := newMemoryShrink(config, memoryRequestMB); sh != nil {
		sbx.memoryShrink.Store(sh)
	}
	// Known before the VM starts for templates built with the field, so the
	// resume working set is labelled; older templates are labelled by
	// labelBalloonMode once the process is up.
	if meta.Balloon != nil {
		mode := balloonModeOf(fc.BalloonCaps{Reporting: meta.Balloon.Reporting, Hinting: meta.Balloon.Hinting})
		sbx.StampBalloonMode(mode)
	}
	span.SetAttributes(attribute.String("sandbox.balloon_mode", sbx.BalloonMode()))

	// Synchronous WP fault delivery (vs the kernel's in-place WP_ASYNC clears).
	// The serve loop resolves WP faults in both modes (inert under WP_ASYNC).
	// The operator must only enable the flag where the deployed FC accepts
	// use_sync_wp: FC's MemBackendConfig is deny_unknown_fields, so a mismatch
	// fails the snapshot load loudly instead of silently downgrading.
	useSyncWP := !restore.NoSyncWriteProtect && f.featureFlags.BoolFlag(ctx, featureflags.UseSyncWPFlag, sandboxLDContext(runtime, config))
	// Throwaway resumes (e.g. the pause-resume prefetch harvest) promise "no
	// per-sandbox metrics" and never pause, so counting them would inflate the
	// wp_mode denominator with resumes that can never contribute wp_resolve or
	// divergence samples — the same rule, and now the same predicate, as the
	// other start-population counters.
	if ropts.describesCustomerStart() {
		wpMode := "async"
		if useSyncWP {
			wpMode = "sync"
		}
		resumeWPModeCounter.Add(ctx, 1, metric.WithAttributes(attribute.String("mode", wpMode)))
	}
	// Remembered for pause: only a sync-WP sandbox may use the page tracker
	// as its dirty source (see processMemorySnapshot).
	sbx.useSyncWP = useSyncWP
	sbx.envdWorkdirWithheld = workdirWithheld
	// The backend records its own mode so DiffMetadata can refuse the
	// tracker dirty source for a WP_ASYNC sandbox (fail closed).
	fcUffd.SetSyncWP(useSyncWP)
	fcUffd.SetInstallDedup(f.featureFlags.BoolFlag(ctx, featureflags.UffdInstallDedupFlag, sandboxLDContext(runtime, config)))

	// Part of the sandbox as we need to stop Checks before pausing the sandbox
	// This is to prevent race condition of reporting unhealthy sandbox
	sbx.SetChecks(NewChecks(sbx))

	// Register the sandbox IP before Resume so it is findable by source address
	// during the resume (e.g. for TCP firewall lookups). On failure the deferred cleanup
	// will remove it.
	sbx.updateAdmission.initialize()
	sbx.recordInitialDiskSize(ctx)
	f.Sandboxes.AssignNetwork(ctx, sbx)
	f.Sandboxes.reclaimLiveEntryOnCleanup(ctx, cleanup, runtime, sbx.LifecycleID)

	reason := NetworkAssignReasonResume
	if ropts.skipLiveRegistration {
		reason = NetworkAssignReasonThrowawayResume
	}
	// Do not move this call: it must run after AssignNetwork above and
	// before fcHandle.Resume below, so OnNetworkAssign always runs before
	// the guest can resume (and, with it, resume any live connection). A
	// failure fails the resume.
	if sbx.NetworkPlacement, err = f.runNetworkAssignHook(ctx, sbx, reason); err != nil {
		return nil, err
	}

	// Registered after the hook, whose failure leaves no Firecracker process
	// for the stop to wait for.
	cleanup.AddPriority(ctx, func(ctx context.Context) error {
		// Stop the sandbox first if it is still running, otherwise do nothing
		return sbx.Stop(ctx)
	})

	// A throwaway also skips host-stats collection, so it emits no per-sandbox
	// host stats under its (unregistered) identity — consistent with not being in
	// the live registry. The cleanup below is nil-safe when the collector is unset.
	if !ropts.skipLiveRegistration {
		initializeHostStatsCollector(execCtx, sbx, runtime, config, f.hostStatsDelivery)
	}

	// Collect a final stats sample on cleanup while the cgroup is still alive.
	cleanup.Add(ctx, func(ctx context.Context) error {
		if sbx.hostStatsCollector != nil {
			stopHostStatsAfterMemory(ctx, sbx.hostStatsCollector, memoryFrozenWait(fcUffd))
		}

		return nil
	})

	uffdStartCtx, cancelUffdStartCtx := context.WithCancelCause(ctx)
	defer cancelUffdStartCtx(errors.New("uffd finished starting"))
	go func() {
		uffdWaitErr := fcUffd.Exit().Wait()

		cancelUffdStartCtx(fc.UffdExitError{Err: errors.Join(uffdWaitErr, context.Cause(uffdStartCtx))})
	}()
	fcMetadata := runtime.LoggerMetadata()
	txRateLimit := fc.RateLimiterConfig{
		Ops:       fc.TokenBucketConfig(resumeThrottleConfig.Ops),
		Bandwidth: fc.TokenBucketConfig(resumeThrottleConfig.Bandwidth),
	}
	driveRateLimit := fc.RateLimiterConfig{
		Ops:       fc.TokenBucketConfig(resumeDriveThrottleConfig.Ops),
		Bandwidth: fc.TokenBucketConfig(resumeDriveThrottleConfig.Bandwidth),
	}
	resumeVcpus := fc.ResumeVcpus{
		Target:          config.Vcpu,
		Snapshot:        resolvedVmVcpus,
		Recorded:        meta.VcpuCount > 0,
		RefuseSmallerVM: config.ConfiguredVmVcpus > 0,
	}
	// Not behind the device flag: a snapshot keeps its device after the flag goes off.
	fcHandle.SetVsockTxRateLimit(envdVsockTxRateLimit(ctx, f.featureFlags, runtime, config))
	guestRestore := fc.GuestOptions{ACPIPowerOff: acpiPowerOffOnRestoreFor(ctx, f.featureFlags, runtime, config)}
	if target, explicit, ok := restoreMemoryHotplugTarget(meta.MemoryHotplugMB, config.MemoryMB, memoryRequestMB); ok {
		fcHandle.SetMemoryHotplugTarget(target, explicit)
	}
	if meta.MemoryHotplugMB > 0 {
		// The restored device is the truth for the region and its slots; metadata only sized the
		// handshake's first mapping.
		fcHandle.OnMemoryHotplugRestored(func(status fc.MemoryHotplugStatus) error {
			regionMB := status.TotalMB
			if regionMB == 0 {
				regionMB = meta.MemoryHotplugMB
			}

			return resizeMemfdWindow(ctx, fcUffd, memoryHotplugUnusedBytes(regionMB, status.SlotMB, status.RequestedMB))
		})
	}
	var fcStartErr error
	if ropts.vmPaused {
		// ResumeVM sets the MMDS metadata after it runs the vCPUs.
		fcStartErr = fcHandle.RestorePaused(uffdStartCtx, fcMetadata, fcUffdPath, snapfile, fcUffd.Ready(),
			cgroupHandle, useMemfd, useSyncWP, guestRestore, cpuTemplate, txRateLimit, driveRateLimit, resumeVcpus)
	} else {
		fcStartErr = fcHandle.Resume(uffdStartCtx, fcMetadata, fcUffdPath, snapfile, fcUffd.Ready(), config.Envd.AccessToken,
			cgroupHandle, useMemfd, useSyncWP, guestRestore, cpuTemplate, txRateLimit, driveRateLimit, resumeVcpus)
	}

	if fcStartErr != nil {
		return nil, fmt.Errorf("failed to start FC: %w", fcStartErr)
	}
	// The handshake mapped the guest memory file, if Firecracker passed one,
	// before the restore returned, and the restore extended it to the guest's
	// hotplug size; nothing may replace the mapping from here on. A backend
	// that follows the guest's size keeps its own window open.
	sealMemfdAfterRestore(ctx, fcUffd)
	ropts.reportGuestMemoryReserved(ctx, fcUffd)
	if memfd := fcUffd.PeekMemfd(ctx); memfd != nil {
		telemetry.SetAttributes(ctx,
			attribute.Int64("sandbox.memfd.mapped_bytes", memfd.MappedBytes()),
			attribute.Int64("sandbox.memfd.file_bytes", memfd.FileBytes()))
	}
	if fcHandle.MemoryHotplugResized() {
		sbx.memoryResize.Store(&memoryResize{requestedMB: memoryRequestMB})
	}
	// For a snapshot that never recorded its size, the loaded VM's count is what the next pause records.
	if n := fcHandle.VmVcpus(); n > 0 {
		sbx.resolvedVmVcpus = n
		if n < config.Vcpu {
			telemetry.ReportError(ctx, "resumed with fewer vcpus than requested", fmt.Errorf("%w: snapshot has %d vcpus, request asks for %d", ErrVcpuExceedsSnapshot, n, config.Vcpu),
				telemetry.WithSandboxID(runtime.SandboxID))
		}
	}

	telemetry.ReportEvent(ctx, "initialized FC")

	watchExit := func() {
		defer execSpan.End()

		ctx, span := tracer.Start(execCtx, "sandbox-exit-wait")
		defer span.End()

		// Wait for either uffd or fc process to exit
		select {
		case <-fcUffd.Exit().Done():
		case <-fcHandle.Exit.Done():
		}

		err := sbx.Stop(ctx)

		uffdWaitErr := fcUffd.Exit().Wait()
		fcErr := fcHandle.Exit.Wait()
		exit.SetError(errors.Join(err, fcErr, uffdWaitErr))
	}

	if ropts.vmPaused {
		// Readiness, live registration and health checks follow ResumeVM.
		go watchExit()

		return sbx, nil
	}

	if config.SkipEnvdWait {
		// gdb debugging: the guest is frozen at the entry breakpoint and never
		// boots envd, so skip the readiness wait (it would time out and tear the
		// sandbox down). The caller drives the VM via the gdb stub instead.
		telemetry.ReportEvent(execCtx, "skipping envd wait (gdb mode)")
	} else {
		telemetry.ReportEvent(execCtx, "waiting for envd")

		err = sbx.WaitForEnvd(
			ctx,
			StartTypeResume,
			envdWaitForVolumes(ctx, restoreEnvdTimeoutFor(config, f.GetEnvdTimeout(ctx)), len(config.VolumeMounts)),
		)
		if err == nil {
			sbx.completeMemoryResize(ctx, StartTypeResume)
			sbx.completeMemoryShrink(ctx)
			if !ropts.skipLiveRegistration {
				sbx.finishDiskGrow(ctx)
			}
		}
		if err != nil {
			err = fmt.Errorf("failed to wait for sandbox start: %w", err)
			if !resetDuringBoot(ctx, sbx, err) {
				return nil, err
			}

			next, rebootErr := f.rebootOnStart(ctx, sbx, ropts.rebootOnReset)
			if rebootErr != nil {
				return nil, errors.Join(err, rebootErr)
			}

			return f.finishStartReboot(ctx, next, cleanup, execSpan, ropts)
		}
	}

	// A throwaway (e.g. the pause-resume prefetch harvest) is never promoted to a
	// live sandbox: keep it out of the live registry so it is not addressable and
	// does not inflate the node's reported allocation or emit per-sandbox metrics,
	// and skip health checks it would never need.
	if !ropts.skipLiveRegistration && !ropts.deferMarkRunning {
		if err := f.Sandboxes.MarkRunning(ctx, sbx); err != nil {
			return nil, err
		}
	}

	telemetry.ReportEvent(execCtx, "envd initialized")

	if !ropts.skipLiveRegistration && !ropts.deferMarkRunning {
		go sbx.Checks().Start(execCtx)
	}

	go watchExit()

	return sbx, nil
}

// resumeInPlace runs the vCPUs of the paused VM again. A memory backend
// that keeps a conclusion from the pause, such as its memory being frozen
// after the dirty readout, is told first: the guest is about to fault and
// free again.
//
// Every resume in place goes through here: it is the only caller of the
// process's ResumeInPlace in this package, which a test holds it to.
func (s *Sandbox) resumeInPlace(ctx context.Context) error {
	return resumeInPlaceAfterNotice(ctx, s.Resources.memory, s.process.ResumeInPlace)
}

// resumeInPlaceAfterNotice tells the backend, if it asks to be told, and
// then resumes: in that order, so the backend never holds its conclusion
// while the guest already runs.
func resumeInPlaceAfterNotice(ctx context.Context, backend uffd.MemoryBackend, resume func(context.Context) error) error {
	if observer, ok := backend.(uffd.GuestResumeObserver); ok {
		observer.GuestResuming()
	}

	return resume(ctx)
}

// ResumeVM runs the vCPUs of a sandbox restored with WithVMPaused, sets its
// MMDS metadata and waits for its envd, as an ordinary resume does. The caller
// then registers it live and starts its health checks, as after
// WithDeferredLiveRegistration.
//
// On any error the sandbox is left as it is, possibly running, and nothing
// tears it down: the caller retries on the same VM, which a running VM answers
// as resumed without loading the snapshot again, or closes it.
//
// The flip is sent only while ctx has not ended, and runs detached from its
// cancellation but not past its deadline: a caller whose authority ends at
// that deadline never has the flip sent, or waited for, after it. A call that
// ended before sending it fails with ErrResumeNotStarted.
func (f *Factory) ResumeVM(ctx context.Context, sbx *Sandbox) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", ErrResumeNotStarted, err)
	}
	// WithoutCancel: a caller disconnect must not abandon an ambiguous state
	// flip, nor leave a running guest without its metadata.
	until := time.Now().Add(inPlaceStateFlipTimeout)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(until) {
		until = deadline
	}
	resumeCtx, cancel := context.WithDeadline(context.WithoutCancel(ctx), until)
	defer cancel()
	err := sbx.resumeInPlace(resumeCtx)
	if err != nil {
		return fmt.Errorf("failed to resume the restored VM: %w", err)
	}
	err = sbx.process.SetMmds(resumeCtx, sbx.LoggerMetadata(), sbx.Config.Envd.AccessToken)
	if err != nil {
		return fmt.Errorf("failed to set the restored VM's MMDS metadata: %w", err)
	}
	sbx.restartMemoryRelease(ctx)
	if sbx.Config.SkipEnvdWait {
		return nil
	}

	err = sbx.WaitForEnvd(ctx, StartTypeResume, envdWaitForVolumes(ctx, f.GetEnvdTimeout(ctx), len(sbx.Config.VolumeMounts)))
	if err != nil {
		return fmt.Errorf("failed to wait for sandbox start: %w", err)
	}
	sbx.completeMemoryResize(ctx, StartTypeResume)
	sbx.completeMemoryShrink(ctx)
	sbx.finishDiskGrow(ctx)

	return nil
}

// finishStartReboot ends the resume whose guest reset before envd answered
// with the lifecycle booted in its place. The failed lifecycle releases what
// the boot did not take: its cgroup, its sandbox files and its memory
// handler.
func (f *Factory) finishStartReboot(ctx context.Context, next *Sandbox, cleanup *Cleanup, execSpan trace.Span, ropts resumeOptions) (*Sandbox, error) {
	if err := cleanup.Run(ctx); err != nil {
		next.log().Warn(ctx, "closing the lifecycle whose guest reset during the resume", zap.Error(err))
	}
	execSpan.End()

	if ropts.skipLiveRegistration || ropts.deferMarkRunning {
		return next, nil
	}

	if err := f.Sandboxes.MarkRunning(ctx, next); err != nil {
		next.SetStopReason(StopReasonRegistrationFailed)

		return nil, errors.Join(err, stopAndClose(ctx, next))
	}
	go next.Checks().Start(context.WithoutCancel(ctx))

	return next, nil
}

func startExecutionSpan(ctx context.Context, runtime sandboxtypes.RuntimeMetadata) (context.Context, trace.Span) {
	parentSpan := trace.SpanFromContext(ctx)

	ctx = context.WithoutCancel(ctx)
	// The span is a new root, so it carries the sandbox's identity itself:
	// its attributes (resume prefetch source and sizes) are otherwise
	// unlinkable to the create or resume that produced them.
	ctx, span := tracer.Start(ctx, "execute sandbox", //nolint:spancheck // this is still just a helper method
		trace.WithNewRoot(),
		trace.WithAttributes(
			telemetry.WithSandboxID(runtime.SandboxID),
			telemetry.WithTemplateID(runtime.TemplateID),
			telemetry.WithBuildID(runtime.BuildID),
		),
	)

	parentSpan.AddLink(trace.LinkFromContext(ctx))

	return ctx, span //nolint:spancheck // this is still just a helper method
}

func (s *Sandbox) Wait(ctx context.Context) error {
	return s.exit.WaitWithContext(ctx)
}

// Exited reports whether this execution's exit has fired. It fires as soon
// as Firecracker is gone, before cleanup reclaims the live-map entry; false
// for a sandbox that never had an execution.
func (s *Sandbox) Exited() bool {
	if s.exit == nil {
		return false
	}
	select {
	case <-s.exit.Done():
		return true
	default:
		return false
	}
}

// FirecrackerExit reports how the Firecracker process ended, and nil until it
// is reaped. Only meaningful once the execution has ended.
func (s *Sandbox) FirecrackerExit() *fc.ExitInfo {
	return s.process.ExitInfo()
}

// MemoryHandlerErr reports why the memory handler exited, and nil if it has
// not exited or exited cleanly. Only meaningful once the execution has ended.
func (s *Sandbox) MemoryHandlerErr() error {
	if s.Resources == nil || s.memory == nil {
		return nil
	}

	exit := s.memory.Exit()
	select {
	case <-exit.Done():
		return exit.Error()
	default:
		return nil
	}
}

// MemoryUsage returns false when this lifecycle has no ready page tracker.
func (s *Sandbox) MemoryUsage() (block.MemoryUsage, bool) {
	if s.Resources == nil {
		return block.MemoryUsage{}, false
	}
	reporter, ok := s.memory.(uffd.MemoryUsageReporter)
	if !ok {
		return block.MemoryUsage{}, false
	}

	return reporter.MemoryUsage()
}

func (s *Sandbox) Close(ctx context.Context) error {
	// A shrink's background release works on the guest memory file the cleanup closes.
	s.stopMemoryRelease()
	// Stop admission, then join the exact live callback before any teardown.
	// No admission or update lock is held across resource cleanup.
	if activeDone := s.updateAdmission.end(); activeDone != nil {
		<-activeDone
	}
	// Canceled above. The cleanup returns the network slot, after which their
	// address is another sandbox's.
	s.updateAdmission.guestOps.stopAndJoin()

	// The live-map entry is reclaimed inside the chain, by the callback
	// Map.reclaimLiveEntryOnCleanup registers. Close must not reclaim it here:
	// a writer at this point runs after the whole chain, which would move the
	// moment the sandbox leaves Get, Items and Count to the very end of teardown,
	// past every step the registration point was chosen to precede.
	err := s.cleanup.Run(ctx)
	if s.sandboxes != nil {
		s.sandboxes.MarkStopped(context.WithoutCancel(ctx), s)
	}

	if err != nil {
		return fmt.Errorf("failed to cleanup sandbox: %w", err)
	}

	return nil
}

// Stop kills the sandbox. It is safe to call multiple times; only the first
// call will actually perform the stop operation.
//
// A call made once a stop reason is recorded, by a kill or a pause, also ends
// a power-off hold. The Firecracker exit has run the stop operation by then,
// so the hold cannot hang on it.
func (s *Sandbox) Stop(ctx context.Context) error {
	s.stopMemoryRelease()
	if s.GetStopReason() != StopReasonCrashed {
		s.endPoweredOff()
	}

	return s.stop.GetOrInit(func() error {
		return s.doStop(ctx)
	})
}

// doStop performs the actual stop operation.
func (s *Sandbox) doStop(ctx context.Context) error {
	ctx, span := tracer.Start(ctx, "sandbox-close")
	defer span.End()

	var errs []error

	// Stop the health checks before stopping the sandbox
	s.stopping.Store(true)
	s.Checks().Stop()

	fcStopErr := s.process.Stop(ctx)
	if fcStopErr != nil {
		errs = append(errs, fmt.Errorf("failed to stop FC: %w", fcStopErr))
	}

	cgroupKillErr := s.cgroupHandle.Kill(ctx)
	if cgroupKillErr != nil {
		errs = append(errs, fmt.Errorf("failed to kill sandbox cgroup: %w", cgroupKillErr))
	}

	// The process should exit before the rest of cleanup, but memory shutdown
	// must still run if the wait context is canceled so UFFD can exit.
	// FC's own exit error is reported via the exit waiters, not as a stop
	// failure, so only a canceled wait counts as an error here.
	select {
	case <-s.process.Exit.Done():
	case <-ctx.Done():
		errs = append(errs, fmt.Errorf("failed waiting for FC exit: %w", ctx.Err()))
	}

	uffdStopErr := s.Resources.memory.Stop()
	if uffdStopErr != nil {
		errs = append(errs, fmt.Errorf("failed to stop uffd: %w", uffdStopErr))
	}

	return errors.Join(errs...)
}

func (s *Sandbox) Shutdown(ctx context.Context) error {
	ctx, span := tracer.Start(ctx, "shutdown sandbox")
	defer span.End()

	// Stop the health check before pausing the VM; the barrier lets a hinting
	// run in flight stop its cycle first, as in Pause.
	s.Checks().Stop()
	_, hintBarrier := tracer.Start(ctx, "wait for hinting run")
	s.fphMu.Lock()
	s.fphMu.Unlock() //nolint:staticcheck // barrier: acquire-release is the point
	hintBarrier.End()

	if err := s.process.Pause(ctx); err != nil {
		return fmt.Errorf("failed to pause VM: %w", err)
	}

	// This is required because the FC API doesn't support passing /dev/null
	cachePaths, err := storage.Paths{
		BuildID: uuid.New().String(),
	}.Cache(s.config.StorageConfig)
	if err != nil {
		return fmt.Errorf("failed to create cache paths: %w", err)
	}
	defer cachePaths.Close()

	// The snapfile is required only because the FC API doesn't support passing /dev/null
	snapfile := template.NewLocalFileLink(cachePaths.CacheSnapfile())
	defer snapfile.Close()

	err = s.process.CreateSnapshot(ctx, snapfile.Path())
	if err != nil {
		return fmt.Errorf("error creating snapshot: %w", err)
	}

	// This should properly flush rootfs to the underlying device.
	err = s.Close(ctx)
	if err != nil {
		return fmt.Errorf("error stopping sandbox: %w", err)
	}

	return nil
}

type pauseOptions struct {
	filesystemSnapshot bool
	deferRootfsExport  bool
	maintainSandbox    bool
	retainPaused       bool
	postCopy           bool
	frozenAdmitted     bool
	frozen             *frozenCheckpoint
	envdUnresponsive   bool
	memoryRequired     bool
	reserveFoldDisk    func(ctx context.Context, bytes int64) (release func(), err error)
}

type PauseOption func(*pauseOptions)

// newPauseOptions applies opts and resolves the combinations a retained pause
// changes or rejects.
func newPauseOptions(opts ...PauseOption) (pauseOptions, error) {
	var o pauseOptions
	for _, opt := range opts {
		opt(&o)
	}
	// A filesystem-only snapshot has no memory to restore, and the retained
	// guest would be left with a frozen rootfs.
	if o.retainPaused && o.filesystemSnapshot {
		return pauseOptions{}, errors.New("a retained pause needs a memory snapshot")
	}
	// A retained pause shortens no freeze by deferring, and a deferred export
	// could still fail after the snapshot is offered to readers.
	if o.retainPaused {
		o.deferRootfsExport = false
	}
	if o.deferRootfsExport && o.reserveFoldDisk == nil {
		return pauseOptions{}, errors.New("a deferred rootfs export needs a reservation for its fold")
	}

	return o, nil
}

// mayDeferMemoryExport reports whether the memory copy may run through a CoW
// window after the guest resumes. A retained guest never resumes to drain it.
func (o pauseOptions) mayDeferMemoryExport() bool {
	return !o.retainPaused
}

// WithMaintainSandbox keeps the sandbox process and all its resources alive
// through the snapshot and resumes it in place afterwards (an in-place
// checkpoint), instead of stopping it. Combined with WithDeferredRootfsExport it
// swaps a fresh COW cache onto the live overlay and seals the old one in the
// background; without it the in-place export is synchronous.
func WithMaintainSandbox() PauseOption {
	return func(o *pauseOptions) { o.maintainSandbox = true }
}

// WithRetainedPause keeps the sandbox process and its resources alive like
// WithMaintainSandbox, but on success leaves the guest paused with health
// checks off, owned by the caller. The returned snapshot is exported
// synchronously and does not depend on the process. If Pause fails, its
// cleanup resumes the guest, as for an in-place checkpoint.
//
// To abandon the move, resume the retained guest with Factory.ResumeVM, then
// register it live and start its health checks as after
// WithDeferredLiveRegistration. Process.ResumeInPlace alone runs the vCPUs but
// does not set the MMDS metadata, wait for envd, or start health checks.
func WithRetainedPause() PauseOption {
	return func(o *pauseOptions) { o.maintainSandbox, o.retainPaused = true, true }
}

// WithPostCopyCapture retains a paused guest for a migration's target to read
// its checkpoint from this node. A guest eligible after the pause's waits
// serves the checkpoint from its own memory and disk overlay and writes
// neither payload. Any other guest writes both as packed files. With
// frozenAdmitted the caller held no disk for packed files, so a guest no
// longer eligible fails the pause before it freezes. The caller must join all
// readers before resuming or tearing down the source VM.
func WithPostCopyCapture(frozenAdmitted bool) PauseOption {
	return func(o *pauseOptions) {
		o.maintainSandbox, o.retainPaused, o.postCopy, o.frozenAdmitted = true, true, true, frozenAdmitted
	}
}

// WithMemoryRequired refuses the pause rather than capture only the disk: a
// caller that resumes the snapshot from memory (a resume-fresh checkpoint)
// cannot use a powered-off guest's disk-only capture.
func WithMemoryRequired() PauseOption {
	return func(o *pauseOptions) { o.memoryRequired = true }
}

// WithFilesystemSnapshot makes the pause produce a filesystem-only snapshot:
// guest memory is not snapshotted, only the filesystem (rootfs) is persisted.
// Resuming such a snapshot reboots the guest instead of restoring memory state.
// The default (no option) is a full memory snapshot.
func WithFilesystemSnapshot() PauseOption {
	return func(o *pauseOptions) { o.filesystemSnapshot = true }
}

// WithEnvdUnresponsive records in the snapshot's metadata that the guest agent
// did not answer the pause's health probe, for later use and debugging; the
// API keeps its own copy on the build row, which is what a resume reads. The
// pause itself runs as any memory pause.
func WithEnvdUnresponsive() PauseOption {
	return func(o *pauseOptions) { o.envdUnresponsive = true }
}

// WithDeferredRootfsExport seals the rootfs diff off the critical path: the
// sandbox is ejected/stopped and the diff is reflinked in the background, so the
// pause returns without the host->NVMe writeback stall. Only safe when nothing
// reads the diff before the background seal completes — i.e. the suspend (pause)
// path, not a resume-fresh checkpoint.
//
// An in-place checkpoint folds the sealed cache back afterwards. It asks reserve for
// the disk that takes, before it swaps the cache, and holds it until the fold has
// ended. When reserve refuses, the export runs before the guest resumes instead,
// which needs no fold.
func WithDeferredRootfsExport(reserve func(ctx context.Context, bytes int64) (release func(), err error)) PauseOption {
	return func(o *pauseOptions) {
		o.deferRootfsExport = true
		o.reserveFoldDisk = reserve
	}
}

// ErrDiskWritesLost refuses a capture of a disk that misses writes its guest
// was told had landed, as when the node's cache volume is full.
var ErrDiskWritesLost = errors.New("the sandbox's disk could not store every write")

// CheckDiskStored writes the disk's buffered writes back and reports
// ErrDiskWritesLost when the disk could not store all of them. A check that
// ended before it could tell is another error. A sandbox without a disk has
// nothing to store.
func (s *Sandbox) CheckDiskStored(ctx context.Context) error {
	if s.rootfs == nil {
		return nil
	}

	err := diskStoredError(s.rootfs.Writeback(ctx))
	if errors.Is(err, ErrDiskWritesLost) {
		s.diskErrorPending.Store(true)
	}

	return err
}

// DiskWriteback is whether Firecracker offers this guest a disk flush, which is
// what makes a guest's fsync fail for a write its disk could not store. A drive
// that cannot be read has the mode its snapshot recorded, as a restore keeps it;
// a cold boot's drive needs no read.
func (s *Sandbox) DiskWriteback(ctx context.Context) bool {
	if s.process == nil {
		return false
	}
	writeback, err := s.process.DiskWriteback(ctx)
	if err != nil {
		s.log().Warn(ctx, "disk flush mode unread; using the one its snapshot recorded",
			zap.Bool("disk_writeback", s.deviceDiskWriteback), zap.Error(err))

		return s.deviceDiskWriteback
	}

	return writeback
}

// diskReadyForSnapshot checks the disk of a paused guest. A disk that is whole
// again after it refused writes is reopened, whether or not a check saw the
// refusal: Firecracker's descriptor may still hold the error of a write that
// has been replaced since, and the flush of the snapshot would get it and end
// Firecracker.
func (s *Sandbox) diskReadyForSnapshot(ctx context.Context) error {
	if err := s.CheckDiskStored(ctx); err != nil {
		return err
	}
	refusals, stale := s.diskDescriptorStale()
	if !stale {
		return nil
	}
	if err := s.process.ReopenDisk(ctx); err != nil {
		return fmt.Errorf("%w: %w", ErrDiskWritesLost, err)
	}
	s.diskErrorPending.Store(false)
	s.diskRefusalsReopened.Store(refusals)

	return nil
}

// diskDescriptorStale reports whether the disk refused a write since
// Firecracker opened it, and how many it has refused.
func (s *Sandbox) diskDescriptorStale() (refusals uint64, stale bool) {
	refusals = s.diskWriteRefusals()

	return refusals, s.diskErrorPending.Load() || refusals != s.diskRefusalsReopened.Load()
}

func (s *Sandbox) diskWriteRefusals() uint64 {
	if s.rootfs == nil {
		return 0
	}

	return s.rootfs.WriteRefusals()
}

// recoverFailedQuiesce tells a quiesce that failed because the disk refused a
// write from any other failure, which it returns as it is. The guest of the
// first runs on: whatever the freeze left is thawed, and a guest that cannot be
// is lost. refusals is the disk's count from before the quiesce.
func (s *Sandbox) recoverFailedQuiesce(ctx context.Context, quiesceErr error, refusals uint64) error {
	diskErr := s.CheckDiskStored(ctx)
	if !errors.Is(diskErr, ErrDiskWritesLost) {
		if s.diskWriteRefusals() == refusals {
			return quiesceErr
		}
		// Refused during the quiesce and stored since.
		diskErr = ErrDiskWritesLost
	}

	err := errors.Join(diskErr, quiesceErr)
	if errors.Is(quiesceErr, errFsfreeze) {
		err = errors.Join(err, s.thawAfterFailedFreeze(ctx))
	}

	return err
}

func diskStoredError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, nbd.ErrDeviceNotOpen), errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("checking that the disk stored every write: %w", err)
	default:
		return fmt.Errorf("%w: %w", ErrDiskWritesLost, err)
	}
}

// ErrSandboxLost reports that an operation destroyed the sandbox in the
// process of failing (e.g. the final in-place resume failed and the frozen VM
// was torn down). Callers translating errors into API status codes must map
// this to a fatal code: the "sandbox still healthy, restore to Running"
// treatment that fits every other in-place checkpoint failure would leave a
// phantom row routed, billed and holding a concurrency slot until expiry.
var ErrSandboxLost = errors.New("sandbox lost")

// Pause creates a snapshot of the sandbox.
//
// Currently the memory snapshotting works like this:
//  1. We pause FC VM
//  2. We call FC snapshot endpoint without specifying memfile path. With our custom FC,
//     this only creates the snapfile and drains and flushes the disk.
//  3. We call custom FC endpoint that returns memory addresses of the sandbox memory, that we will process after.
//  4. In case of NoopMemory (the sandbox was not a resume) we also call the custom FC endpoint,
//     that returns info about resident memory pages and about empty memory pages.
//  5. Base on the info from the custom FC endpoint or from Uffd we copy the pages directly from the FC process to a local cache.
//  6. We then can either close the sandbox or resume it.
//
// With WithFilesystemSnapshot(), steps 3-5 are skipped: a guest sync flushes
// the page cache to disk before pause, CreateSnapshot is still called for its
// disk drain+flush side effect (the snapfile is not uploaded), and the memfile
// diff is empty (NoDiff).
func (s *Sandbox) Pause(
	ctx context.Context,
	m metadata.Template,
	useCase SnapshotUseCase,
	opts ...PauseOption,
) (st *Snapshot, e error) {
	pauseOpts, err := newPauseOptions(opts...)
	if err != nil {
		return nil, err
	}
	// The capture reads the guest memory file, which a shrink's background release must have left.
	s.stopMemoryRelease()

	if s.GuestPoweredOff() {
		// The disk-only capture ends the lifecycle, which a capture that
		// keeps the sandbox running (an in-place checkpoint) cannot take.
		if pauseOpts.maintainSandbox {
			return nil, ErrPoweredOffKeepsNothingRunning
		}
		// Nor can a capture whose caller resumes it from memory.
		if pauseOpts.memoryRequired {
			return nil, ErrPoweredOffHasNoMemory
		}

		return s.pausePoweredOff(ctx, m)
	}

	var pauseLanded bool
	// A guest that runs on after the capture finishes the release it cut; for a retained pause,
	// ResumeVM does once its caller resumes it.
	defer func() {
		runsOn := pauseOpts.maintainSandbox && !pauseOpts.retainPaused
		if e != nil {
			runsOn = pauseOpts.maintainSandbox || !pauseLanded || errors.Is(e, ErrDiskWritesLost)
		}
		if runsOn {
			s.restartMemoryRelease(ctx)
		}
	}()

	ctx, span := tracer.Start(ctx, "sandbox-snapshot", trace.WithAttributes(
		attribute.Bool("fs_only_snapshot", pauseOpts.filesystemSnapshot),
		attribute.String("balloon_mode", s.BalloonMode()),
	))
	defer span.End()

	cleanup := NewCleanup()
	defer func() {
		// Cleanup the snapshot if an error occurs
		if e != nil {
			err := cleanup.Run(ctx)
			e = errors.Join(e, err)
		}
	}()

	cachePaths, err := storage.Paths{BuildID: m.Template.BuildID}.Cache(s.config.StorageConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create cache paths: %w", err)
	}
	cleanup.AddNoContext(ctx, cachePaths.Close)

	buildID, err := uuid.Parse(cachePaths.BuildID)
	if err != nil {
		return nil, fmt.Errorf("failed to parse build id: %w", err)
	}
	span.SetAttributes(telemetry.WithBuildID(buildID.String()))

	// Serialize against a still-running background seal from a PRIOR in-place
	// snapshot of this sandbox: its fold makes the writable COW cache a complete
	// diff again, which this snapshot's export relies on. UNCONDITIONAL (the
	// seal state lives on the long-lived Sandbox, so a plain autopause can race
	// a seal too — the destroy-path export never consults the sealing layer),
	// and FIRST: waiting here, before checks stop and before the FC pause,
	// keeps an overrunning reflink+fold out of the guest-frozen window, and a
	// latched seal error aborts while the sandbox is still fully intact.
	// Server.Pause additionally checks this BEFORE arming its teardown, so a
	// latched error fails a plain pause cleanly instead of destroying the
	// sandbox with nothing persisted.
	if err := s.waitForRootfsSeal(ctx); err != nil {
		return nil, fmt.Errorf("previous rootfs seal did not complete: %w", err)
	}

	// Serialize against a still-running CoW memory capture from a PRIOR
	// in-place snapshot, for the same two reasons and at the same spot as the
	// rootfs wait above: waiting HERE keeps an overrunning sweep out of the
	// guest-frozen window (the sandbox is still running and serving while it
	// waits), and a release failure aborts while the sandbox is fully intact.
	// UNCONDITIONAL, not just for maintainSandbox: the window state lives on
	// the long-lived Sandbox, so a normal pause (e.g. autopause) can also
	// race a window left running by a prior in-place checkpoint — its dirty
	// readout would race the tracker rebaseline the capture owns. Nothing
	// between here and the dirty readout can install a new window (windows
	// are only installed further down this same function).
	if err := s.waitForMemorySeal(ctx); err != nil {
		return nil, fmt.Errorf("previous memory capture did not complete: %w", err)
	}

	// Before anything freezes, for the same reason: the guest keeps running on
	// what its disk does hold.
	if err := s.CheckDiskStored(ctx); err != nil {
		return nil, err
	}

	// Wait out the host's half of a grow, which is bounded, and let none start
	// until the snapshot has its header.
	if err := s.diskSizeMu.LockWithContext(ctx); err != nil {
		return nil, fmt.Errorf("wait for the disk's grow: %w", err)
	}
	defer s.diskSizeMu.Unlock()

	// Fold a node-local parent before anything freezes, so a failure
	// leaves the sandbox running. The server's pause and checkpoint handlers
	// fold earlier, before they commit and with their disk check, which makes
	// this a no-op for them.
	if _, err := s.FoldNodeLocalParent(ctx, !pauseOpts.filesystemSnapshot, nil); err != nil {
		return nil, err
	}

	if pauseOpts.postCopy {
		if pauseOpts.frozen, err = s.choosePostCopyCapture(ctx, span, pauseOpts.frozenAdmitted); err != nil {
			return nil, err
		}
	}

	// Stop a post-checkpoint envd re-init before anything freezes the guest, so a held one
	// writes nothing after the pre-pause freeze. Here, after the waits above and before
	// anything is torn down, so a Pause that fails on the waits has not cancelled it.
	// pauseLanded is set once the VM pause is known to have landed; see its use below.
	// Setting it also releases the cut's hold on fresh re-inits, which the cut's cleanup
	// releases instead for a Pause that fails before it.
	landed := func() {
		pauseLanded = true
		s.releaseEnvdReinit()
	}
	if err := s.cutEnvdReinitForPause(ctx, cleanup, &pauseLanded); err != nil {
		return nil, err
	}

	// Stop the health check before pausing the VM
	s.Checks().Stop()
	// Restart it on any failed exit that leaves the sandbox live. Registered
	// before the resume in place below, so it runs after it (the chain runs in
	// reverse), and ahead of the filesystem quiesce, whose error return would
	// otherwise skip it.
	restartChecksOnError := pauseOpts.maintainSandbox
	// The in-place error path resumes the VM, so its registered thaw escalates;
	// cleared with the flags above once the success path owns the thaw.
	thawOrLose := pauseOpts.maintainSandbox
	cleanup.Add(ctx, func(ctx context.Context) error {
		if !restartChecksOnError || s.GetStopReason() == StopReasonKilled {
			return nil
		}
		checks := NewChecks(s)
		s.SetChecks(checks)
		go checks.Start(context.WithoutCancel(ctx))

		return nil
	})
	// Wait out a periodic hinting run that already held the mutex: it stops the
	// guest cycle before releasing, so nothing hints past this point.
	_, hintBarrier := tracer.Start(ctx, "wait for hinting run")
	s.fphMu.Lock()
	s.fphMu.Unlock() //nolint:staticcheck // barrier: acquire-release is the point
	hintBarrier.End()

	// Best-effort pre-pause guest reclaim (fstrim, sync, drop_caches,
	// compact_memory) on the live VM via envd. Per-step caps are LD-flag-driven;
	// all default to 0 which disables the chain entirely. Non-fatal.
	s.bestEffortReclaim(ctx, pauseOpts.filesystemSnapshot)
	// reclaim freezes user cgroups; if pause/snapshot fails the sandbox stays
	// live, so unfreeze on error to avoid a permanently frozen live VM.
	// Only runs via cleanup.Run on the error path; success leaves the frozen
	// state intact so it persists into the snapshot.
	cleanup.Add(ctx, func(ctx context.Context) error {
		s.bestEffortUnfreeze(ctx)

		return nil
	})

	// frozen records whether the fs-only pause quiesced the rootfs with a real
	// FIFREEZE (vs a plain sync fallback); false for a memory pause.
	frozen := false
	// Count the eligible-snapshot population only for pauses that actually mint a
	// snapshot: record on the success path (deferred, e == nil) so a pause that
	// aborts after the freeze — process pause, snapshot creation, rootfs export,
	// metadata write — doesn't inflate quiesced/total. The span attribute is set
	// inline (the span already carries the outcome), the counter is not.
	defer func() {
		if e == nil && pauseOpts.filesystemSnapshot {
			fsQuiescedPauseCounter.Add(ctx, 1, metric.WithAttributes(attribute.Bool("quiesced", frozen)))
		}
	}()
	if pauseOpts.filesystemSnapshot {
		// FC never flushes the guest page cache and no memory snapshot will
		// preserve it, so the rootfs must be quiesced before pause or it would
		// persist missing acknowledged writes. This is mandatory, unlike the
		// best-effort reclaim above.
		refusals := s.diskWriteRefusals()
		frozen, err = s.guestPrepareFsForPause(ctx, cleanup, &thawOrLose)
		if err != nil {
			err = s.recoverFailedQuiesce(ctx, err, refusals)
			if errors.Is(err, ErrDiskWritesLost) {
				restartChecksOnError = true
			}

			return nil, err
		}

		// Memory prefetch refers to the memfile, which is not persisted.
		m.Prefetch = nil

		span.SetAttributes(attribute.Bool("fs_quiesced", frozen))
	}

	// Record the snapshot kind in metadata so the resume path picks reboot vs
	// memory-resume from the snapshot's own metadata (see metadata.IsFilesystemOnly).
	// Set unconditionally so a memory pause of a previously-rebooted (fs-only)
	// sandbox correctly clears the flag. MarkFilesystemOnly also upgrades the
	// metadata version when needed so the flag survives deserialize for snapshots
	// taken from a V1 template.
	m = m.MarkFilesystemOnly(pauseOpts.filesystemSnapshot)
	// Persist whether the rootfs was frozen so a later feature can safely decide
	// this snapshot is one it may cold-boot / rewrite without journal repair.
	m = m.MarkFsQuiesced(pauseOpts.filesystemSnapshot && frozen)
	// Set unconditionally like the kind: a pause whose agent answered clears a
	// mark an earlier pause of the same lineage left.
	m = m.MarkEnvdUnresponsive(pauseOpts.envdUnresponsive)
	// The envd version the next life's first /init gates on, before its envd reports one.
	m = m.WithRunningEnvdVersion(s.snapshotEnvdVersion(pauseOpts.filesystemSnapshot))
	// Device truth over lineage: a cold-booted sandbox has no balloon whatever
	// its template was built with, and its snapshots must say so.
	if mode := userfaultfd.BalloonMode(s.balloonMode.Load()); mode != userfaultfd.BalloonModeUnknown {
		m = m.WithBalloon(mode == userfaultfd.BalloonModeReporting, mode == userfaultfd.BalloonModeHinting)
	}
	// Persist the resolved VM capacity so later resumes validate without
	// consulting the guest or scanning the cgroup hierarchy.
	if s.resolvedVmVcpus > 0 {
		m = m.WithVcpuCount(s.resolvedVmVcpus)
	}
	// Device truth over lineage, like the balloon: a cold boot that configured no region
	// records none, whatever its template was built with.
	m = m.WithMemoryHotplugMB(s.memoryHotplugMB)
	m = m.WithMemoryHotplugRequestedMB(s.memoryHotplugRequestedMB.Load())
	// The device names the memory image bakes are the ones this VM was loaded with;
	// a snapshot this runtime made has none and stays as it was.
	m = m.WithDeviceNames(s.Config.FirecrackerConfig.RootfsDriveID, s.Config.FirecrackerConfig.NetIfaceID, s.Config.FirecrackerConfig.RootfsFile)
	m = m.WithDiskWriteback(s.DiskWriteback(ctx))
	// Without an MMDS store the envd keeps its token, so the snapshot records which one.
	m = m.WithEnvdToken(envdTokenAtPause(!pauseOpts.filesystemSnapshot && s.process.MmdsStoreMissing(), !s.Config.SkipEnvdWait, s.Config.Envd.AccessToken, m.EnvdAccessTokenHash))

	// Drain free-page-hinting before pause so the snapshot doesn't capture
	// pages the guest already considers free. Budget per use case; 0 disables.
	// It shapes the memfile, so a filesystem-only snapshot skips it: the guest
	// would sit with its rootfs frozen through a drain that buys nothing.
	if cfg := featureflags.GetPrePauseHintConfig(ctx, s.featureFlags, string(useCase), sandboxLDContext(s.Runtime, s.Config)); !pauseOpts.filesystemSnapshot && cfg.Timeout > 0 {
		s.prePauseHintDrain(ctx, cfg, s.process)
	}

	// For an in-place checkpoint the VM must come back up even if the snapshot
	// fails, and health checks — stopped at the top of Pause — must restart, or
	// the still-live sandbox is left with checks permanently off. Registered
	// BEFORE the FC pause, and the resume runs on EVERY outcome — the pre-arm
	// rule: a pause whose round-trip failed may still have landed in FC, and
	// resuming a never-paused VM is an idempotent no-op (a running vCPU
	// answers Resumed), so skipping the resume on any "failed" pause is what
	// would hand the API a frozen VM labeled healthy. Here pauseLanded gates
	// the freeze metric and the clock re-sync: a pause KNOWN to have failed
	// before reaching the guest froze nothing and drifted nothing. It also gates,
	// the other way round, the restart of a re-init this Pause stopped
	// (cutEnvdReinitForPause's cleanup), a failed round-trip included.
	// resumeOnError is cleared just before the real ResumeInPlace on the
	// success path.
	// memExportDeferred records whether the memory export took the deferred
	// (CoW window) path — the treated arm of the ramp. Set after
	// processMemorySnapshot; read by the guest_freeze records below (the
	// cleanup closure captures the variable, and it runs strictly after the
	// assignment).
	memExportDeferred := false
	var freezeStart time.Time
	resumeOnError := pauseOpts.maintainSandbox
	cleanup.Add(ctx, func(ctx context.Context) error {
		if !resumeOnError {
			return nil
		}

		// WithoutCancel: this runs when the pause is already failing —
		// often BECAUSE the request context died (client disconnect).
		// The resume must not inherit that cancellation or the VM is
		// left frozen forever. The fresh timeout is the call's ONLY
		// bound (nothing in the FC client stack sets one): without it
		// a wedged FC API socket would hang this cleanup forever.
		resumeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), inPlaceStateFlipTimeout)
		err := s.resumeInPlace(resumeCtx)
		cancel()
		if err != nil {
			restartChecksOnError = false
			// Same failure mode and same handling as the success-path
			// resume below: the VM is stuck paused and unrecoverable,
			// so tear it down and tag ErrSandboxLost. Returning a
			// plain error instead would surface as FailedPrecondition,
			// which the API answers by restoring a permanently frozen
			// VM to Running — routed, billed, checks off, unreapable.
			// The stop reason must land BEFORE the Close or the
			// lifecycle goroutine reads this orchestrator-chosen
			// teardown as a guest crash.
			s.MarkLostDuringCapture()

			return fmt.Errorf(
				"resume in place failed during pause cleanup, sandbox torn down: %w",
				errors.Join(ErrSandboxLost, err, s.Close(context.WithoutCancel(ctx))))
		}

		if pauseLanded {
			// The freeze window ended on the failure path; success=false
			// keeps these samples separable from clean checkpoints.
			guestFreezeDurationHistogram.Record(ctx, time.Since(freezeStart).Milliseconds(),
				metric.WithAttributes(
					attribute.Bool("deferred", memExportDeferred),
					attribute.Bool("fs_only", pauseOpts.filesystemSnapshot),
					attribute.String("balloon_mode", s.BalloonMode()),
					attribute.Bool("success", false),
					s.teamAttr(),
				))

			// The failed checkpoint restores a live sandbox, so it needs
			// the same clock re-sync as the success path — the guest was
			// paused just as long.
			s.startEnvdReinit(ctx)
		}

		return nil
	})

	freezeStart = time.Now()
	if pauseOpts.maintainSandbox {
		// The pause PATCH is the one state flip whose failure is AMBIGUOUS: a
		// request-ctx cancellation (client disconnect) can kill the round-trip
		// after FC already applied it. So it runs immune to request
		// cancellation under the same state-flip bound as the resume, and the
		// cleanup above resumes on EVERY outcome (see the pre-arm rule at its
		// registration). pauseLanded — the metric/clock gate — is set only on
		// a successful return, the one case the guest is KNOWN to have frozen.
		pauseCtx, cancelPause := context.WithTimeout(context.WithoutCancel(ctx), inPlaceStateFlipTimeout)
		err := s.process.Pause(pauseCtx)
		cancelPause()
		if err != nil {
			return nil, fmt.Errorf("failed to pause VM: %w", err)
		}
		landed()
	} else {
		// Destroy path: a failure here resumes nothing (resumeOnError is
		// false), so the ambiguity above has no resume to drive; keep the plain
		// request-scoped call. pauseLanded still tells the re-init restart that
		// the guest stopped.
		if err := s.process.Pause(ctx); err != nil {
			return nil, fmt.Errorf("failed to pause VM: %w", err)
		}
		landed()
	}

	stoppedAt := time.Now()

	// Best-effort flush before the rootfs export goroutine closes the FC API
	// socket. Non-blocking on the reader; trades precision for pause latency.
	_ = s.process.FlushMetrics(ctx)

	// The guest wrote on until the pause above. Firecracker exits when its own
	// flush of the disk fails, so a write the disk refused has to be found
	// before it is asked for a snapshot. Nothing is torn down yet: the only copy
	// of what the disk did store is this sandbox, so it runs on whatever the
	// pause was for. After a call to Firecracker, whose one event loop has by
	// then taken up the disk requests the guest queued before it was paused.
	// Those a rate limit holds back it leaves to the resumed guest.
	if err := s.diskReadyForSnapshot(ctx); err != nil {
		if errors.Is(err, ErrDiskWritesLost) {
			resumeOnError, restartChecksOnError, thawOrLose = true, true, true
		}

		return nil, err
	}

	// The guest stops executing here; the snapshot, rootfs export and upload
	// that follow run against a paused VM. Not recorded for an in-place
	// checkpoint: the sandbox resumes and keeps running, and SetStoppedAt is
	// first-call-wins — recording now would freeze the stop time at the
	// checkpoint and undercount the execution.
	if !pauseOpts.maintainSandbox {
		s.SetStoppedAt(stoppedAt)
	}

	// Snapfile is not closed as it's returned and cached for later use (like resume)
	snapfile := template.NewLocalFileLink(cachePaths.CacheSnapfile())
	cleanup.AddNoContext(ctx, snapfile.Close)

	// CreateSnapshot also drains and flushes the virtio disk in our custom FC, so
	// it runs even for a filesystem-only pause (which needs the disk flush); the
	// resulting snapfile is just not uploaded in that case.
	err = s.process.CreateSnapshot(ctx, snapfile.Path())
	if err != nil {
		return nil, fmt.Errorf("error creating snapshot: %w", err)
	}

	// Gather data for postprocessing
	originalRootfs, err := s.Template.Rootfs(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to get original rootfs: %w", err)
	}

	// Start POSTPROCESSING
	//
	// For a filesystem-only pause the memory snapshot is skipped entirely: the
	// memfile diff stays NoDiff with no header, and the memfile-derived fields
	// stay zero so the snapshot and scheduling metadata carry rootfs only.
	mem := MemorySnapshot{
		Diff:       build.Diff(&build.NoDiff{}),
		DiffHeader: NewResolvedDiffHeader(nil),
	}
	// startMemSeal, when non-nil, starts the background CoW memory capture;
	// invoked after the guest has resumed in place (next to startSeal).
	var startMemSeal func(context.Context)
	if !pauseOpts.filesystemSnapshot {
		mem, startMemSeal, err = s.processMemorySnapshot(ctx, buildID, useCase, pauseOpts, cleanup)
		if err != nil {
			return nil, err
		}
		// On every exit from here: a failed rootfs step aborts the export,
		// which settles its diff before cleanup closes it; success sends
		// it. The export holds a lease on the handler that only its end
		// ends.
		if mem.startExport != nil {
			defer func() {
				if e != nil && mem.abortExport != nil {
					mem.abortExport(e)

					return
				}
				mem.startExport()
			}()
		}
		// Deferred means promise-backed: the CoW window and the direct export
		// both can still fail after Pause has returned, and both set
		// waitSealed; the synchronous copy sets neither.
		memExportDeferred = mem.waitSealed != nil
	}
	var (
		rootfsDiff   build.Diff
		rootfsHeader *header.Header
		// startSeal, when non-nil, reflinks the frozen cache into the diff in the
		// background; the caller invokes it after the metadata is written (and,
		// for an in-place checkpoint, after the guest has resumed).
		startSeal func(context.Context)
	)

	rootfsDiff, rootfsHeader, startSeal, err = s.processRootfsSnapshot(
		ctx,
		buildID,
		originalRootfs.Header(),
		&pauseOpts,
		cleanup,
	)
	if err != nil {
		return nil, fmt.Errorf("error while post processing: %w", err)
	}

	if pauseOpts.postCopy {
		recordPostCopyCapture(ctx, span, mem.Diff, rootfsDiff)
	}

	rootfsDiffHeader := NewResolvedDiffHeader(rootfsHeader)
	// Derive scheduling metadata synchronously so Pause never blocks on the
	// async memfile-dedup header: the memfile chain comes from the resolved
	// parent header plus the new build, whose exact bytes aren't known yet, so
	// we pass the pre-dedup dirty size as an upper bound. It is block-granular
	// (dirty blocks * diff block size) and counts pages before dedup drops the
	// base-identical ones, so it over-estimates. The rootfs header is known
	// synchronously even with deferred export — the diff metadata (chain + exact
	// bytes) is read up front at pause time and only the reflink seal is deferred —
	// so the rootfs half of the scheduling metadata is exact.
	// mem.header is nil for a filesystem-only pause → rootfs-only metadata.
	schedulingMetadata := scheduling.FromHeaders(buildID, mem.header, rootfsHeader, mem.newBytes)

	metadataFileLink := template.NewLocalFileLink(cachePaths.CacheMetadata())
	cleanup.AddNoContext(ctx, metadataFileLink.Close)

	err = m.ToFile(metadataFileLink.Path())
	if err != nil {
		return nil, err
	}

	// The snapshot is complete: the resume below, or a retained pause's
	// caller, owns the sandbox from here, not the error cleanup.
	if pauseOpts.maintainSandbox {
		resumeOnError = false
		restartChecksOnError = false
		thawOrLose = false
	}
	// A retained pause leaves the VM paused for its caller to run or close.
	if pauseOpts.maintainSandbox && !pauseOpts.retainPaused {
		// Resume the same VM before a possibly deferred rootfs seal runs, so
		// the reflink stays off the critical path. A failed resume tears it down.

		// WithoutCancel: a client disconnect that cancels the request context
		// must not fail this resume — the VM is paused and a failure here tears
		// down a sandbox whose snapshot already succeeded. The fresh timeout is
		// the call's ONLY bound (the FC client stack sets none): request-ctx
		// cancellation used to be the one thing that could end a wedged FC API
		// call, and dropping it without a deadline would hang the Checkpoint
		// handler forever — leaking the start permit and the in-flight
		// checkpoint guard, with a frozen VM nothing reaps. On timeout the
		// ErrSandboxLost branch below tears the sandbox down instead.
		resumeCtx, cancelResume := context.WithTimeout(context.WithoutCancel(ctx), inPlaceStateFlipTimeout)
		err := s.resumeInPlace(resumeCtx)
		cancelResume()
		if err != nil {
			// Final resume failed -> VM stuck paused and unrecoverable. Tear it
			// down so we don't leak a frozen VM, and fail the checkpoint —
			// tagged ErrSandboxLost so the RPC layer reports a FATAL code
			// instead of the healthy-sandbox FailedPrecondition. Stop reason
			// BEFORE the Close, or this orchestrator-chosen teardown reads as
			// a guest crash (ERROR log + stop_reason="crashed" sample).
			s.SetStopReason(StopReasonKilled)

			return nil, fmt.Errorf(
				"resume in place failed, sandbox torn down: %w",
				errors.Join(ErrSandboxLost, err, s.Close(context.WithoutCancel(ctx))))
		}

		// The guest-visible freeze window: from the FC pause call to the in-place
		// resume. This is the number the in-place feature exists to move —
		// process_memory/process_rootfs cover their exports but also run against
		// a paused VM only partially, so no other series isolates the freeze.
		guestFreezeDurationHistogram.Record(ctx, time.Since(freezeStart).Milliseconds(),
			metric.WithAttributes(
				// deferred marks the treated arm of the memory-export ramp on
				// the series the feature exists to move.
				attribute.Bool("deferred", memExportDeferred),
				attribute.Bool("fs_only", pauseOpts.filesystemSnapshot),
				attribute.String("balloon_mode", s.BalloonMode()),
				attribute.Bool("success", true),
				s.teamAttr(),
			))

		// The live VM keeps running, so undo anything the pause froze. Unlike the
		// destroy path (VM discarded with its frozen state), an in-place resume
		// must actually thaw, matching how guestPrepareFsForPause froze the rootfs:
		// native /fsthaw when envd supports it, otherwise the exec fsfreeze -u path
		// (a no-op if the guest was only sync'd). A native-only thaw would leave an
		// exec-frozen guest's filesystem frozen after resume.
		s.bestEffortUnfreeze(ctx)
		// Only a rootfs that was frozen needs thawing: a guest that was merely
		// synced (old envd, exec freeze off) has nothing to undo, and fsfreeze -u
		// on an unfrozen filesystem fails. A guest that runs but cannot write is
		// not a running sandbox: same exit as a failed resume.
		if pauseOpts.filesystemSnapshot && frozen {
			if err := s.thawRootfsOrLose(ctx); err != nil {
				return nil, err
			}
		}

		s.startEnvdReinit(ctx)

		checks := NewChecks(s)
		s.SetChecks(checks)
		go checks.Start(context.WithoutCancel(ctx))
	}

	// Seal the rootfs diff in the background: for the destroy path the cache is
	// ejected and the sandbox stopped; for the in-place path the guest has already
	// resumed onto a fresh cache. Either way the pause returns without paying the
	// reflink/writeback stall.
	if startSeal != nil {
		startSeal(context.WithoutCancel(ctx))
	}
	// Start the CoW memory capture now that the guest is running again: from
	// here on its writes to armed pages are pre-image-copied by the fault
	// path while the sweep drains the rest.
	if startMemSeal != nil {
		startMemSeal(context.WithoutCancel(ctx))
	}

	localParent, _ := s.NodeLocalParent()

	return &Snapshot{
		MemoryExportDeferred: memExportDeferred,
		Snapfile:             snapfile,
		Metafile:             metadataFileLink,
		CacheDir:             cachePaths,
		Metadata:             m,
		MemorySnapshot:       mem,
		RootfsDiff:           rootfsDiff,
		RootfsDiffHeader:     rootfsDiffHeader,
		SchedulingMetadata:   schedulingMetadata,
		FilesystemSnapshot:   pauseOpts.filesystemSnapshot,
		RootfsBlockSize:      originalRootfs.Header().Metadata.BlockSize,
		DiskSizeBytes:        s.diskSize.Load(), // still while diskSizeMu is held

		BuildID: buildID,

		nodeLocalParent: localParent,

		cleanup: cleanup,
	}, nil
}

// MemorySnapshot bundles the products of memory postprocessing during a Pause:
// the memfile diff, its (async-resolved) header, and the block size. It is
// embedded in Snapshot. For a filesystem-only pause it is zero-valued except for
// an empty NoDiff and a resolved-nil header (see Snapshot.FilesystemSnapshot).
type MemorySnapshot struct {
	Diff       build.Diff
	DiffHeader *DiffHeader
	// ProvisionalDiffHeader + ProvisionalDiff, when non-nil, let the local
	// template serve immediately from the still-mapped memfd via a distinct
	// provisional build id while dedup runs, instead of blocking a concurrent
	// resume in storage-template-memfile on the deduped header. They feed only
	// the local AddSnapshot path; the upload still uses DiffHeader (deduped),
	// and NewUpload may clear ProvisionalDiffHeader once AddSnapshot has run.
	ProvisionalDiffHeader *header.Header
	ProvisionalDiff       build.Diff
	// ProvisionalSwapDone, when non-nil, is invoked by the AddSnapshot swap
	// goroutine once it has swapped the deduped header in; it lets the dedup
	// goroutine release the memfd the provisional source was serving from.
	ProvisionalSwapDone func()
	// ProvisionalCreatedAt, when non-zero, is the provisional header's birth at
	// pause; the AddSnapshot swap goroutine records the dedup-duration metric
	// from it.
	ProvisionalCreatedAt time.Time
	// BlockSize is captured synchronously at Pause time because NewUpload's
	// compression validation needs it before the async dedup header resolves;
	// the dedup memfile path produces a page-granular Diff.BlockSize() that
	// doesn't match the chunker-read granularity on restore.
	BlockSize uint64

	// header (base memfile) and newBytes (pre-dedup dirty-byte upper bound) are
	// scheduling inputs consumed only at Pause time, so they stay unexported.
	header   *header.Header
	newBytes uint64

	// waitSealed, when non-nil (deferred CoW export), blocks until the
	// background seal settles and returns its outcome — the earliest point
	// the artifact bytes are known to exist in the local cache. Consumed via
	// Snapshot.WaitMemorySealed.
	waitSealed func(ctx context.Context) error

	// startExport, when non-nil, sends the direct memory export to the handler.
	// Pause calls it once the rootfs export has been queued, so the smaller
	// rootfs copy goes first on the one control channel; the export's lease
	// on the process is already held, so the stop waits for it either way.
	startExport func()
	// abortExport, when non-nil, settles the export as failed without sending
	// it: a pause that fails after the export was set up must not pay for an
	// export it discards, nor wait on it in cleanup.
	abortExport func(error)
}

// processMemorySnapshot copies the dirty guest memory to a local diff. When
// keepMemfdOpen is set (an in-place snapshot that keeps the VM) it borrows the
// memfd without consuming it and skips dedup/provisional serving, since the
// guest can still fault on that fd.
//
// On the in-place path with mayDefer and defer-memory-export enabled, the copy
// is deferred through a CoW window instead: the returned startMemSeal (nil
// otherwise) is invoked after ResumeInPlace and drives the background capture.
func (s *Sandbox) processMemorySnapshot(ctx context.Context, buildID uuid.UUID, useCase SnapshotUseCase, opts pauseOptions, cleanup *Cleanup) (MemorySnapshot, func(context.Context), error) {
	keepMemfdOpen := opts.maintainSandbox
	originalMemfile, err := s.Template.Memfile(ctx)
	if err != nil {
		return MemorySnapshot{}, nil, fmt.Errorf("failed to get original memfile: %w", err)
	}
	// Parent off the durable (deduped) header, never a provisional (local-only)
	// one: a provisional header maps dirty pages to a synthetic build id with no
	// storage object, so an uploaded header inheriting those mappings would be
	// unreadable on a cold or cross-node resume. DurableHeader waits for the
	// deduped header if a provisional swap is still pending; devices without one
	// return their current header immediately.
	memfileHeader, err := DurableHeader(ctx, originalMemfile)
	if err != nil {
		return MemorySnapshot{}, nil, fmt.Errorf("failed to resolve durable memfile header: %w", err)
	}

	// Dirty-source selection: a sandbox resumed with use_sync_wp can derive
	// the dirty set from the page tracker and skip FC's pagemap RPC. The kill
	// switch is evaluated fresh at each pause, so flipping it off reverts
	// running sandboxes to the pagemap source without a redeploy.
	useTrackerDirty := s.useSyncWP &&
		s.featureFlags.BoolFlag(ctx, featureflags.SyncWPTrackerDirtyFlag, sandboxLDContext(s.Runtime, s.Config))

	// Deferred (CoW) memory export preflight — BEFORE the dirty readout.
	// When the VM's balloon runs continuous free-page REPORTING, reporting is
	// PAUSED for the window's lifetime: a REMOVE zapping an uncaptured page
	// would export zeros where pause-time content is owed, and the UFFD
	// handler cannot intercept it (reading the REMOVE event is what releases
	// the madvising thread). The pause must land before the readout because
	// pausing the VM stops vCPUs, not FC's balloon worker — a report already
	// in flight could otherwise zap a page the readout just listed as dirty,
	// leaving the arm covering a hole. The pause is then POSITIVELY
	// CONFIRMED via GET /balloon/reporting/status rather than inferred from
	// the config field: that also gates on FC capability for free — an FC
	// build without /balloon/reporting fails the query/pause/confirm and the
	// export falls back to the synchronous copy. (The pre-pause
	// free-page-hinting drain is synchronous and its REMOVEs settle before
	// this point, so hinting needs no pause. The guest is unaffected beyond
	// a deferred RSS reduction: its driver holds reported pages isolated
	// until the ACK.)
	deferOK := keepMemfdOpen && opts.mayDeferMemoryExport() && s.DeferredMemoryExport(ctx)
	fprPaused := false
	if deferOK {
		caps, fprErr := s.process.BalloonCaps(ctx)
		reporting := caps.Reporting
		switch {
		case fprErr != nil:
			sbxlogger.I(s).Warn(ctx, "defer-memory-export: balloon query failed; using sync copy", zap.Error(fprErr))
			deferOK = false
		case reporting:
			// Reached only when in-place-checkpoint-reporting admitted a reporting
			// balloon: Server.Checkpoint decides on this same cached read.
			if pauseErr := s.process.PauseFreePageReporting(ctx); pauseErr != nil {
				sbxlogger.I(s).Warn(ctx, "defer-memory-export: pausing free-page reporting failed; using sync copy",
					zap.Error(pauseErr))
				deferOK = false
			} else if paused, stErr := s.process.FreePageReportingPaused(ctx); stErr != nil || !paused {
				sbxlogger.I(s).Warn(ctx, "defer-memory-export: free-page reporting pause not confirmed; using sync copy",
					zap.Bool("paused", paused), zap.Error(stErr))
				s.resumeFreePageReportingBestEffort(ctx)
				deferOK = false
			} else {
				fprPaused = true
				// Fence out any detached resume-retry loop a PREVIOUS
				// window's exit left running: from this generation on, the
				// resume belongs to this window's exit paths.
				s.fprPauseGen.Add(1)
			}
		}
	}

	// Pause ownership: once window setup succeeds, the window's exit paths
	// own the resume. On EVERY other exit of this function — sync fallback,
	// any error — the pause is ours to undo, and it must happen AFTER the
	// synchronous copy, not before it: the resume immediately drains the
	// reports held while paused, so resuming first would let the balloon
	// worker zap pages the readout below just listed as dirty, and the sync
	// path has no tripwire — the checkpoint would succeed with zeros stored
	// as pause-time RAM. A function-exit defer is exactly that placement.
	windowOwnsPause := false
	defer func() {
		if fprPaused && !windowOwnsPause {
			s.resumeFreePageReportingBestEffort(ctx)
		}
	}()

	memfileDiffMetadata, err := s.Resources.memory.DiffMetadata(ctx, s.process, useTrackerDirty)
	if err != nil {
		return MemorySnapshot{}, nil, fmt.Errorf("failed to get memfile metadata: %w", err)
	}

	// In-place checkpoints parent every diff on the ORIGINAL template header,
	// so the export must be cumulative across this FC lifetime: pages a
	// previous in-place checkpoint exported may read as clean now (the CoW
	// sweep leaves them armed; the tracker rebaselines them), but the base
	// template does not hold their content. Their live content is identical
	// to the previous capture unless rewritten — and then they are dirty
	// anyway — so re-exporting from the running memfd is always correct.
	// Chaining diffs on the previous checkpoint's header (which would make
	// minimal diffs sound) is the follow-up; see the CoW window notes.
	// The union applies to EVERY memory export of this sandbox, not only the
	// in-place ones: a final destroy-path pause (e.g. autopause) after prior
	// in-place checkpoints also parents the original template, so without the
	// union it would silently drop every page those checkpoints rebaselined
	// (tracker Clean / pagemap not-dirty, content living only in checkpoint
	// artifacts the new snapshot does not parent). Only the in-place path
	// advances the baseline — a destroyed sandbox has no next interval.
	s.applyInPlaceExportUnion(memfileDiffMetadata, keepMemfdOpen)
	s.maskReleasedMemory(memfileDiffMetadata)
	recordSnapshotDiff(ctx, s.Runtime.TeamID, "memfile", memfileDiffMetadata, memfileHeader)

	if opts.frozen != nil {
		start := time.Now()
		mem, err := opts.frozen.memorySnapshot(ctx, buildID, memfileHeader, memfileDiffMetadata, cleanup)
		// Setup only, like the deferred path's sample: nothing is copied.
		processMemoryDurationHistogram.Record(ctx, time.Since(start).Milliseconds(),
			metric.WithAttributes(
				attribute.Bool("in_place", true),
				attribute.Bool("deferred", false),
				attribute.Bool("frozen", true),
				attribute.String("writer", memoryDiffWriterOrchestrator),
				attribute.String("balloon_mode", s.BalloonMode()),
				attribute.Bool("success", err == nil),
				s.teamAttr(),
			))

		return mem, nil, err
	}

	// Deferred (CoW) memory export: install the window over the dirty set
	// read above. EVERY setup failure falls back to the synchronous copy —
	// not just an unsupported backend: nothing has been consumed at this
	// point (the memfd is only borrowed, and a partially armed set degrades
	// harmlessly to tracking-only resolves), so a transient arm or
	// cache-creation error must not turn a checkpoint the sync path would
	// complete into a customer-visible failure.
	if deferOK {
		if ce, ok := s.Resources.memory.(uffd.CoWExporter); ok {
			setupStart := time.Now()
			mem, startMemSeal, err := s.setupDeferredMemoryExport(ctx, buildID, memfileHeader, memfileDiffMetadata, ce, fprPaused, cleanup)
			if err == nil {
				windowOwnsPause = true
				// The deferred path bypasses pauseProcessMemory, so emit its
				// (setup-only) process_memory.duration sample here — without
				// it the treated arm goes silent in the ramp's headline panel
				// and reads as "no change" instead of "no data". deferred
				// follows the seal: an empty dirty set installs no window
				// (nil startMemSeal) and defers nothing.
				processMemoryDurationHistogram.Record(ctx, time.Since(setupStart).Milliseconds(),
					metric.WithAttributes(
						attribute.Bool("in_place", true),
						attribute.Bool("deferred", startMemSeal != nil),
						attribute.Bool("frozen", false),
						attribute.String("writer", memoryDiffWriterOrchestrator),
						attribute.String("balloon_mode", s.BalloonMode()),
						attribute.Bool("success", true),
						s.teamAttr(),
					))

				return mem, startMemSeal, nil
			}
			if errors.Is(err, uffd.ErrCoWExportUnsupported) {
				sbxlogger.I(s).Warn(ctx, "defer-memory-export unsupported by backend; using sync copy", zap.Error(err))
			} else {
				sbxlogger.I(s).Error(ctx, "defer-memory-export setup failed; using sync copy", zap.Error(err))
			}
		}
		// Falling back to the sync copy: the window never took ownership of
		// the pause. The resume happens in the function-exit defer above —
		// AFTER the synchronous copy, which must run under the same
		// no-discard window as the readout.
	}

	var dedupBase block.ReadonlyDevice
	dedup, dedupOn := s.memfileDedup(ctx, useCase)
	if dedupOn {
		dedupBase = originalMemfile
	}

	// A backend that holds the memfd writes the diff itself, so this process
	// never copies the memfd and has no provisional diff to serve. Free-page
	// reporting is not paused for it, unlike for the deferred export above:
	// this is the destroy path, the guest never runs again, so a report the
	// balloon still acts on after the dirty readout can only remove a page
	// the guest had already freed when it was paused. Its content is not
	// owed, and the page reads as zeros, as it would have in the guest.
	if de, ok := s.memory.(uffd.DirectMemoryExporter); ok && !keepMemfdOpen && de.DirectExportEnabled() {
		snap, err := s.directMemoryExport(ctx, de, buildID, memfileHeader, memfileDiffMetadata, dedupBase != nil, cleanup)
		if err != nil {
			return MemorySnapshot{}, nil, fmt.Errorf("error while post processing: %w", err)
		}

		return snap, nil, nil
	}

	// In-place snapshot borrows the memfd via PeekMemfd (the running VM keeps
	// using it) and turns off dedup + inflight-serve, which would consume or
	// double-manage it. The destroy path consumes the memfd via Memfd. We must NOT
	// call Memfd on the in-place path: it swaps the memfd out of uffd, which both
	// leaks the fd and makes the subsequent PeekMemfd return nil.
	var memfd *block.Memfd
	dedupInflightServe := s.featureFlags.BoolFlag(ctx, featureflags.MemfdDedupInflightServeFlag, sandboxLDContext(s.Runtime, s.Config))
	if keepMemfdOpen {
		memfd = s.memory.PeekMemfd(ctx)
		dedupBase = nil
		dedupInflightServe = false
	} else {
		memfd = s.memory.Memfd(ctx)
	}
	// Read once, here: only an inflight-serve dedup builds a packed index, and
	// the release that may free it follows within the drain plus the swap grace.
	dedupFreeIndex := dedupInflightServe && s.featureFlags.BoolFlag(ctx, featureflags.MemfdDedupFreeIndexFlag, sandboxLDContext(s.Runtime, s.Config))

	memfileDiff, memfileDiffHeader, provMemfileHeader, provMemfileDiff, provMemfileSwapDone, err := pauseProcessMemory(
		ctx,
		buildID,
		memfileHeader,
		memfileDiffMetadata,
		s.config.DefaultCacheDir,
		s.process,
		memfd,
		s.featureFlags.BoolFlag(ctx, featureflags.MemfdBackgroundCopyFlag, sandboxLDContext(s.Runtime, s.Config)),
		dedupBase,
		dedup,
		dedupInflightServe,
		dedupFreeIndex,
		keepMemfdOpen,
		s.BalloonMode(),
		s.Runtime.TeamID,
	)
	if err != nil {
		return MemorySnapshot{}, nil, fmt.Errorf("error while post processing: %w", err)
	}

	// Each path owns its diff's cleanup registration (the deferred path MUST
	// interleave Close with its promise resolver — see setupDeferredMemoryExport);
	// this is the synchronous path's.
	cleanup.AddNoContext(ctx, memfileDiff.Close)

	var provCreatedAt time.Time
	if provMemfileHeader != nil {
		provCreatedAt = time.Now()
	}

	return MemorySnapshot{
		Diff:                  memfileDiff,
		DiffHeader:            memfileDiffHeader,
		ProvisionalDiffHeader: provMemfileHeader,
		ProvisionalDiff:       provMemfileDiff,
		ProvisionalSwapDone:   provMemfileSwapDone,
		ProvisionalCreatedAt:  provCreatedAt,
		BlockSize:             memfileHeader.Metadata.BlockSize,
		header:                memfileHeader,
		newBytes:              memfileDiffMetadata.Dirty.GetCardinality() * uint64(memfileDiffMetadata.BlockSize),
	}, nil, nil
}

// directMemoryExport has the memory backend write the memfile diff into a fresh diff file
// and builds the snapshot around that file. Only the file is created here:
// the pages are written after the pause returns, by the backend process that
// holds the memfd, so the pause pays for the dirty readout and nothing else,
// as with the orchestrator's own background copy. The header and the diff
// resolve when the backend replies; the upload and a resume on this node wait on
// them, and the snapshot's waitSealed is that same wait, so an async
// checkpoint is not answered with success while the backend can still fail
// the write (Snapshot.WaitMemorySealed).
func (s *Sandbox) directMemoryExport(
	ctx context.Context,
	ext uffd.DirectMemoryExporter,
	buildID uuid.UUID,
	memfileHeader *header.Header,
	diffMetadata *header.DiffMetadata,
	dedup bool,
	cleanup *Cleanup,
) (MemorySnapshot, error) {
	ctx, span := tracer.Start(ctx, "process-memory-direct")
	defer span.End()
	start := time.Now()

	diffFile, err := build.NewLocalDiffFile(s.config.DefaultCacheDir, buildID.String(), build.Memfile)
	if err != nil {
		return MemorySnapshot{}, fmt.Errorf("create memfile diff: %w", err)
	}
	// This side's handle on the memfd goes now; the backend reads through its own.
	if memfd := s.memory.Memfd(ctx); memfd != nil {
		if closeErr := memfd.Close(); closeErr != nil {
			sbxlogger.I(s).Warn(ctx, "close memfd before direct export", zap.Error(closeErr))
		}
	}

	headerOut := utils.NewSetOnce[*header.Header]()
	diffPromise := utils.NewSetOnce[build.Diff]()
	var finish func(context.Context, uffd.MemoryExportResult, error)
	cacheKey := build.GetDiffStoreKey(buildID.String(), build.Memfile)
	diff := build.NewDeferredDiff(cacheKey, uffd.ExportPageSize, diffPromise)
	cleanup.AddNoContext(ctx, diff.Close)

	// The request context ends with the pause RPC; the export must not. Its
	// bound is armed when the request goes out, not here: Pause still has
	// the rootfs step to queue, and that time is not the backend's.
	parentCtx := context.WithoutCancel(ctx)
	teamID := s.Runtime.TeamID
	balloonMode := s.BalloonMode()
	logger := sbxlogger.I(s)
	// The lease is taken now, before the sandbox closes; the request itself
	// goes out when Pause says so (after the rootfs export is queued).
	endLease := ext.BeginExport()
	var startOnce sync.Once
	startExport := func() {
		startOnce.Do(func() {
			go func() {
				defer endLease()
				exportCtx, cancelExport := context.WithTimeout(parentCtx, directMemoryExportTimeout)
				defer cancelExport()
				result, err := ext.ExportMemory(exportCtx, diffFile.Name(), diffMetadata, dedup)
				finish(exportCtx, result, err)
			}()
		})
	}
	// abortExport takes the start's place: the lease ends and the diff and
	// header settle as failed at once, so the cleanup's close of the diff
	// does not wait on an export that was never sent.
	abortExport := func(cause error) {
		startOnce.Do(func() {
			endLease()
			finish(parentCtx, uffd.MemoryExportResult{}, fmt.Errorf("pause failed before the export was sent: %w", cause))
		})
	}
	finish = func(ctx context.Context, result uffd.MemoryExportResult, err error) {
		replied := time.Now()
		fail := func(err error) {
			logger.Error(ctx, "direct memfile diff failed", zap.Error(err))
			// ErrDeferredSealFailed tells the upload retry loop this is
			// permanent: the export never re-runs, so the diff can never
			// materialize.
			sealErr := fmt.Errorf("%w: %w", build.ErrDeferredSealFailed, err)
			_ = diffPromise.SetError(sealErr)
			_ = headerOut.SetError(sealErr)
		}
		if err == nil {
			err = checkMemoryExportResult(result)
		}
		if err == nil {
			err = checkMemoryExportFile(diffFile, result)
		}
		if err != nil {
			fail(errors.Join(err, diffFile.Close()))

			return
		}
		materialized, err := diffFile.CloseToDiff(result.Meta.BlockSize)
		if err != nil {
			fail(fmt.Errorf("memfile diff file to diff: %w", err))

			return
		}
		closed := time.Now()
		h, err := result.Meta.ToDiffHeader(ctx, memfileHeader, buildID)
		if err != nil {
			fail(errors.Join(fmt.Errorf("memfile diff header: %w", err), materialized.Close()))

			return
		}
		headerBuilt := time.Now()
		_ = diffPromise.SetValue(materialized)
		_ = headerOut.SetValue(h)
		post := result.Meta
		if !dedup {
			post = nil
		}
		recordSnapshotDedup(ctx, teamID, "memfile", memoryDiffWriterBackend, diffMetadata, post, true)
		logger.Info(ctx, "memfile diff written by the data plane",
			zap.Duration("wire", result.Wire),
			zap.Duration("decode", result.Decode),
			zap.Duration("close", closed.Sub(replied)),
			zap.Duration("header", headerBuilt.Sub(closed)),
			zap.Duration("record", time.Since(headerBuilt)),
			zap.Int("mappings", h.Mapping.Len()),
			zap.Uint64("pages_stored", result.Meta.Dirty.GetCardinality()),
			zap.Uint64("pages_empty", result.Meta.Empty.GetCardinality()),
			zap.Uint64("pages_deduped", result.Deduped),
			zap.Int64("bytes", result.Bytes),
			zap.Duration("export", replied.Sub(start)),
			zap.Duration("took", time.Since(start)))
	}

	processMemoryDurationHistogram.Record(ctx, time.Since(start).Milliseconds(),
		metric.WithAttributes(
			attribute.Bool("in_place", false),
			attribute.Bool("deferred", true),
			// The copy-on-write window records deferred too; this says the
			// backend wrote the diff, not this process.
			attribute.String("writer", memoryDiffWriterBackend),
			attribute.String("balloon_mode", balloonMode),
			attribute.Bool("success", true),
			s.teamAttr(),
		))

	return MemorySnapshot{
		Diff:        diff,
		DiffHeader:  headerOut,
		BlockSize:   memfileHeader.Metadata.BlockSize,
		header:      memfileHeader,
		newBytes:    diffMetadata.Dirty.GetCardinality() * uint64(diffMetadata.BlockSize),
		startExport: startExport,
		abortExport: abortExport,
		waitSealed: func(ctx context.Context) error {
			_, waitErr := diffPromise.WaitWithContext(ctx)

			return waitErr
		},
	}, nil
}

// checkMemoryExportResult refuses a result the diff cannot be built from.
// The result is the backend's word, and what follows divides by its block
// size and walks its page sets: a backend that answers without them, or at
// another granularity than the one the export is defined at, fails the
// seal instead of the process.
func checkMemoryExportResult(result uffd.MemoryExportResult) error {
	switch {
	case result.Meta == nil, result.Meta.Dirty == nil, result.Meta.Empty == nil:
		return errors.New("the memory export answered without its page sets")
	case result.Meta.BlockSize != uffd.ExportPageSize:
		return fmt.Errorf("the memory export answered at a block size of %d, not %d", result.Meta.BlockSize, uffd.ExportPageSize)
	}

	return nil
}

// checkMemoryExportFile refuses a diff file whose size is not what the
// result says was written: one 4 KiB page for each page in its dirty set.
// The header is built from the result and the diff from the file, and
// nothing else compares the two. A file that is short would upload as a
// snapshot that looks complete and fail at its next resume, where the
// header maps pages past its end; here it fails the seal, at the pause.
func checkMemoryExportFile(f *build.LocalDiffFile, result uffd.MemoryExportResult) error {
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat the memory export's diff file: %w", err)
	}
	want := int64(result.Meta.Dirty.GetCardinality()) * uffd.ExportPageSize
	if info.Size() != want {
		return fmt.Errorf("the memory export wrote %d bytes for %d pages, not %d", info.Size(), result.Meta.Dirty.GetCardinality(), want)
	}

	return nil
}

// The writer of a memfile diff, as the process-memory and dedup samples
// label it: this process, copying the memfd, or the memory backend, writing
// the file itself (the direct export).
const (
	memoryDiffWriterOrchestrator = "orchestrator"
	memoryDiffWriterBackend      = "backend"
)

// directMemoryExportTimeout bounds the background write of a memfile diff by
// the backend. The export reads at most the guest's memory once and writes less.
const directMemoryExportTimeout = 5 * time.Minute

// applyInPlaceExportUnion folds the cumulative in-place export baseline into a
// pause-time dirty readout (see the comment at the call site for why the union
// exists), and advances the baseline when this export starts a new interval.
// Pages the baseline holds but the CURRENT readout reports empty are excluded:
// a previously-exported page the guest has since freed (FPR/balloon REMOVE →
// tracker Removed / pagemap non-present) owes ZEROS, which Empty already
// encodes with no storage — unioning it into Dirty would arm and copy a hole
// (UFFDIO_WRITEPROTECT over an unmapped range can fail the whole checkpoint,
// and a successful copy would store zero pages the mapping expresses for
// free). Dropping such a page from the advanced baseline is safe in every
// later cell: still absent → Empty again; re-touched → the serve loop
// installs zeros for a Removed page (tracker Zero → empty) or the write makes
// it tracker-dirty.
func (s *Sandbox) applyInPlaceExportUnion(meta *header.DiffMetadata, advanceBaseline bool) {
	s.memSealMu.Lock()
	defer s.memSealMu.Unlock()

	if s.inPlaceExportedDirty != nil {
		reexport := s.inPlaceExportedDirty.Clone()
		reexport.AndNot(meta.Empty)
		meta.Dirty.Or(reexport)
		// Disjoint by construction now; enforced anyway because downstream
		// MergeMappings lets EMPTY win on overlap.
		meta.Empty.AndNot(meta.Dirty)
	}
	if s.localParentPages != nil {
		parentPages := s.localParentPages.Clone()
		parentPages.AndNot(meta.Empty)
		meta.Dirty.Or(parentPages)
	}
	if advanceBaseline {
		s.inPlaceExportedDirty = meta.Dirty.Clone()
	}
}

// sharedCacheWriter routes writes through Cache.WriteAtShared. Safe only for
// writers that guarantee a single write per block — the CoW window's claim
// map does — where the exclusive lock would serialize faulting vCPUs against
// the sweep and each other. The shared lock still excludes Cache.Close, so a
// straggler write fails with ErrCacheClosed instead of hitting unmapped
// memory (a process-fatal SIGBUS).
type sharedCacheWriter struct{ c *block.Cache }

func (w sharedCacheWriter) WriteAt(p []byte, off int64) (int, error) {
	return w.c.WriteAtShared(p, off)
}

// setupDeferredMemoryExport prepares the CoW-window memory export for an
// in-place checkpoint, all while the VM is paused: the diff header is built
// synchronously (the dirty set is fixed at pause, exactly like rootfs), an
// empty export cache is created, and the dirty set is write-protect-armed
// with the window installed. It returns a startMemSeal closure the caller
// invokes AFTER the guest has resumed in place, which drives the background
// sweep. Mirrors setupDeferredRootfsExport, including the started-guard
// cleanup choreography for a pause that aborts before startMemSeal runs.
func (s *Sandbox) setupDeferredMemoryExport(
	ctx context.Context,
	buildID uuid.UUID,
	memfileHeader *header.Header,
	diffMetadata *header.DiffMetadata,
	ce uffd.CoWExporter,
	fprPaused bool,
	cleanup *Cleanup,
) (MemorySnapshot, func(context.Context), error) {
	memfileDiffHeader, err := diffMetadata.ToDiffHeader(ctx, memfileHeader, buildID)
	if err != nil {
		return MemorySnapshot{}, nil, fmt.Errorf("building memfile diff header: %w", err)
	}

	mem := MemorySnapshot{
		DiffHeader: NewResolvedDiffHeader(memfileDiffHeader),
		BlockSize:  memfileHeader.Metadata.BlockSize,
		header:     memfileHeader,
		newBytes:   diffMetadata.Dirty.GetCardinality() * uint64(diffMetadata.BlockSize),
	}

	// No dirty pages: nothing to capture — same NoDiff shape as the sync
	// path, and no window to arm (so nothing will resume FPR later; undo the
	// pause here). startMemSeal is NIL and waitSealed stays unset, not a
	// noop: nothing about this export is deferred, so it must not flip
	// Snapshot.MemoryExportDeferred (which would mislabel the
	// guest_freeze/process_memory cohorts and send a plain NoDiff through
	// the upload's seal gate).
	if diffMetadata.Dirty.IsEmpty() {
		if fprPaused {
			s.resumeFreePageReportingBestEffort(ctx)
		}
		mem.Diff = &build.NoDiff{}
		cleanup.AddNoContext(ctx, mem.Diff.Close)

		return mem, nil, nil
	}

	// The diff artifact stores the dirty pages CONCATENATED in ascending
	// page order (the packed layout header.CreateMapping addresses); the
	// window writes identity offsets, so its sink is the packing adapter.
	// The cache is sized to the packed artifact, not the memfile.
	packedBytes := int64(diffMetadata.Dirty.GetCardinality()) * diffMetadata.BlockSize
	cachePath := build.GenerateDiffCachePath(s.config.DefaultCacheDir, buildID.String(), build.Memfile)
	cache, err := block.NewCache(packedBytes, diffMetadata.BlockSize, cachePath, false)
	if err != nil {
		return MemorySnapshot{}, nil, fmt.Errorf("creating memory export cache: %w", err)
	}
	// sharedCacheWriter: the window's claim map guarantees exactly one
	// writer per page — the single-writer-per-block precondition — and the
	// exclusive Cache lock would otherwise serialize every faulting vCPU
	// against the background sweep and against each other, on the per-fault
	// path. The shared mode keeps Close excluded.
	sink := userfaultfd.NewPackedPageSink(diffMetadata.Dirty, diffMetadata.BlockSize, sharedCacheWriter{cache})

	// Arm + install. A partial arm on failure is harmless: armed pages
	// without a window take the plain tracking-only resolve.
	window, err := ce.BeginCoWExport(ctx, diffMetadata.Dirty, sink)
	if err != nil {
		return MemorySnapshot{}, nil, errors.Join(err, cache.Close())
	}

	diffPromise := utils.NewSetOnce[build.Diff]()
	// The cache file and its packed size are known now, so an external page
	// server resuming from this snapshot can be handed the file while the
	// seal runs. It is not told which chunks have landed: it asks for each
	// one, and that waits on the seal, because a seal that fails may have
	// written some of them wrong.
	mem.Diff = build.NewDeferredDiffAt(build.GetDiffStoreKey(buildID.String(), build.Memfile), diffMetadata.BlockSize, cachePath, packedBytes, diffPromise)
	mem.waitSealed = func(ctx context.Context) error {
		_, waitErr := diffPromise.WaitWithContext(ctx)

		return waitErr
	}

	// If Pause aborts before startMemSeal runs (e.g. m.ToFile or
	// ResumeInPlace fails), the capture goroutine never starts: cancel the
	// window (the fault path degrades to tracking-only), close the cache and
	// poison the promise so nothing blocks on a capture that will never run.
	// Guarded by `started` so the running capture, once it owns them, is
	// never double-closed or raced. The deferred diff's Close is registered
	// HERE, between the window cleanup and the promise resolver — exactly
	// like setupDeferredRootfsExport — so the LIFO cleanup run poisons the
	// promise BEFORE Close waits on it; Close registered by a caller (i.e.
	// after the resolver) would run first and deadlock the whole cleanup
	// stack on the never-resolved promise.
	var started atomic.Bool
	cleanup.Add(ctx, func(cleanupCtx context.Context) error {
		if started.Load() {
			return nil
		}
		window.RecordCancelReason(cleanupCtx, "pause_abort")
		window.CancelAndDrain(errors.New("pause aborted before deferred memory export ran"))
		ce.EndCoWExport(window)
		if fprPaused {
			s.resumeFreePageReportingBestEffort(cleanupCtx)
		}

		return cache.Close()
	})
	cleanup.AddNoContext(ctx, mem.Diff.Close)
	cleanup.Add(ctx, func(context.Context) error {
		if started.Load() {
			return nil
		}
		_ = diffPromise.SetError(errors.New("pause aborted before deferred memory export ran"))

		return nil
	})

	startMemSeal := func(sealCtx context.Context) {
		started.Store(true)

		sealDone := utils.NewSetOnce[struct{}]()
		s.memSealMu.Lock()
		s.memSealDone = sealDone
		s.memSealMu.Unlock()

		go s.runDeferredMemoryExport(sealCtx, window, ce, cache, buildID, diffPromise, sealDone, fprPaused)
	}

	return mem, startMemSeal, nil
}

// runDeferredMemoryExport drives the CoW window to completion in the
// background: the sweep captures every remaining page (guest writes race it
// through the fault path), then the cache is wrapped into the promised diff.
// The upload waits on the deferred diff, gating shutdown via the server's
// upload WaitGroup — exactly like the deferred rootfs seal.
func (s *Sandbox) runDeferredMemoryExport(
	ctx context.Context,
	window *userfaultfd.CoWWindow,
	ce uffd.CoWExporter,
	cache *block.Cache,
	buildID uuid.UUID,
	diffPromise *utils.SetOnce[build.Diff],
	sealDone *utils.SetOnce[struct{}],
	fprPaused bool,
) {
	ctx, span := tracer.Start(ctx, "deferred-memory-export")
	defer span.End()

	start := time.Now()
	err := window.Sweep(ctx)
	ce.EndCoWExport(window)
	// EndCoWExport serializes behind the serve loop's whole read→parse→cancel
	// section (readSerial), so after it returns, every REMOVE whose read could
	// have released a zap has also finished its tripwire pass. Re-check before
	// trusting a successful sweep: a tripwire cancel that raced the final
	// copy's completion is authoritative — that copy may have captured
	// post-punch zeros.
	if err == nil {
		err = window.CancelCause()
	}
	// Record BEFORE the FPR resume: this series is "time for the background
	// CoW-window memory capture", and the resume's inline attempt can burn a
	// full 2s on a stuck FC API — folding that in would make a resume
	// failure read as a slow sweep. The resume has its own outcome counter.
	memorySealDurationHistogram.Record(ctx, time.Since(start).Milliseconds(),
		metric.WithAttributes(attribute.Bool("success", err == nil), s.teamAttr()))
	// The window no longer owns any page: free-page reporting may discard
	// again. Resume on success AND failure — a leaked pause would block the
	// guest's reporting worker for the sandbox's lifetime.
	if fprPaused {
		s.resumeFreePageReportingBestEffort(ctx)
	}

	fail := func(err error) {
		// ErrDeferredSealFailed tells the upload retry loop this is permanent:
		// the capture never re-runs, so the diff can never materialize.
		sealErr := fmt.Errorf("%w: %w", build.ErrDeferredSealFailed, err)
		_ = diffPromise.SetError(sealErr)
		// sbxlogger, not logger.L(): this is the primary on-call diagnostic
		// when a window fails or the tripwire fires, and trace ids are
		// sampled — the sandbox/build identity must be on the line itself.
		sbxlogger.I(s).Error(ctx, "deferred memory export failed",
			zap.String("build_id", buildID.String()), zap.Error(err))
		// Drain in-flight fault-path copies before closing the cache: Sweep
		// returns on cancel WITHOUT waiting them out. sharedCacheWriter's
		// lock makes a straggler fail cleanly (ErrCacheClosed) rather than
		// SIGBUS, but the drain keeps the ordering deterministic — no copy
		// racing the artifact file's removal. Idempotent: the window is
		// already canceled on every path into fail.
		window.CancelAndDrain(err)
		if closeErr := cache.Close(); closeErr != nil {
			sbxlogger.I(s).Warn(ctx, "closing memory export cache",
				zap.String("build_id", buildID.String()), zap.Error(closeErr))
		}
		// The SANDBOX is unharmed: a failed or cancelled capture loses only
		// THIS checkpoint's artifact. Unlike the rootfs seal (whose failure
		// can leave the writable cache missing blocks), memory has nothing to
		// fold back — the source of truth is live guest RAM, every export
		// parents the ORIGINAL template header, and inPlaceExportedDirty was
		// advanced at pause time (before this capture ran), so the next pause
		// or checkpoint re-exports every page this one rebaselined. The seal
		// signal therefore resolves SUCCESS: what waitForMemorySeal guards is
		// window OCCUPANCY (one window at a time; the memfd and WP armings
		// must be released before the next pause touches memory), and by this
		// point EndCoWExport has run and reporting is resumed on every path
		// through this function. Latching an error here would let the next
		// autopause kill a fully exportable sandbox.
		_ = sealDone.SetValue(struct{}{})
	}

	if err != nil {
		fail(err)

		return
	}

	diff, err := build.NewLocalDiffFromCache(build.GetDiffStoreKey(buildID.String(), build.Memfile), cache)
	if err != nil {
		fail(fmt.Errorf("materialize memory diff: %w", err))

		return
	}

	if err := diffPromise.SetValue(diff); err != nil {
		// The promise was already settled (pause aborted); drop the diff so
		// its cache file doesn't leak. The window is fully released, so the
		// occupancy signal resolves success (see fail above).
		_ = diff.Close()
		_ = sealDone.SetValue(struct{}{})

		return
	}
	_ = sealDone.SetValue(struct{}{})
	telemetry.ReportEvent(ctx, "memfile diff captured (deferred CoW)")
}

// resumeFreePageReportingBestEffort re-enables balloon free-page reporting
// after a CoW window paused it. A resume that never lands is a permanent
// degradation — the guest's reporting worker stays blocked on its one
// in-flight request and reported pages stay isolated from host reclamation
// for the sandbox's remaining lifetime. But most call sites run while the VM
// is PAUSED (and the pause-abort cleanup runs ahead of the ResumeInPlace
// cleanup), so blocking retries here would hand their full budget to the
// guest-frozen window. Split accordingly: ONE bounded inline attempt — the
// common transient failure costs nothing more — and on failure a detached
// retry loop that is fenced by the FPR pause generation, so a stray late
// resume cannot undo a NEWER window's pause. (If a fenced-out retry's final
// PATCH still crosses a new pause on the wire, the REMOVE tripwire cancels
// that checkpoint cleanly — belt and braces.) Failures are never propagated:
// the caller has resolved or is resolving the window either way. Every
// terminal outcome lands on the fpr_resume counter — outcome="abandoned" is
// the alertable signal for a leaked pause, which would otherwise only show
// as free_page_report_freed going quiet (indistinguishable from a guest that
// stopped freeing memory).
func (s *Sandbox) resumeFreePageReportingBestEffort(ctx context.Context) {
	runFPRResume(context.WithoutCancel(ctx), fprResumeDeps{
		resume:         s.process.ResumeFreePageReporting,
		fcExited:       s.process.Exit.Done(),
		pauseGen:       s.fprPauseGen.Load,
		attemptTimeout: 2 * time.Second,
		retryDelay:     500 * time.Millisecond,
		record: func(outcome string) {
			fprResumeCounter.Add(context.WithoutCancel(ctx), 1,
				metric.WithAttributes(attribute.String("outcome", outcome)))
		},
		logInfo: func(msg string, fields ...zap.Field) {
			sbxlogger.I(s).Info(ctx, msg, fields...)
		},
		logError: func(msg string, fields ...zap.Field) {
			sbxlogger.I(s).Error(ctx, msg, fields...)
		},
	})
}

// fprResumeDeps injects the seams runFPRResume needs so the retry/fence
// choreography is unit-testable without a live FC process (the pollFphDone
// pattern).
type fprResumeDeps struct {
	resume         func(ctx context.Context) error
	fcExited       <-chan struct{}
	pauseGen       func() uint64
	attemptTimeout time.Duration
	retryDelay     time.Duration
	record         func(outcome string)
	logInfo        func(msg string, fields ...zap.Field)
	logError       func(msg string, fields ...zap.Field)
}

// runFPRResume performs one bounded inline resume attempt and, on failure,
// hands the remaining retries to a detached goroutine fenced by the FPR
// pause generation. ctx must already be detached from request cancellation.
func runFPRResume(ctx context.Context, deps fprResumeDeps) {
	attemptCtx, cancel := context.WithTimeout(ctx, deps.attemptTimeout)
	err := deps.resume(attemptCtx)
	cancel()
	if err == nil {
		deps.record("inline")

		return
	}

	gen := deps.pauseGen()
	go func() {
		const attempts = 4

		retryErr := err
		for i := range attempts {
			select {
			case <-deps.fcExited:
				// FC is gone; the pause died with it.
				deps.record("fc_exited")

				return
			case <-time.After(deps.retryDelay):
			}
			if deps.pauseGen() != gen {
				// A newer window paused reporting again; its own exit paths
				// now own the resume.
				deps.record("fenced")

				return
			}

			attemptCtx, cancel := context.WithTimeout(ctx, deps.attemptTimeout)
			retryErr = deps.resume(attemptCtx)
			cancel()
			if retryErr == nil {
				deps.record("retry")
				deps.logInfo("free-page reporting resumed after retry", zap.Int("attempt", i+2))

				return
			}
		}

		deps.record("abandoned")
		deps.logError("resuming free-page reporting failed; reporting stays paused for this sandbox's lifetime",
			zap.Int("attempts", attempts+1), zap.Error(retryErr))
	}()
}

// waitForMemorySeal blocks until the most recent in-place background CoW
// memory capture of this sandbox has finished RELEASING the window — success
// or failure. Returns immediately if none has run. This wait is about window
// occupancy, not artifact outcome: a failed capture loses only its own
// checkpoint's diff (memory exports parent the original template and union
// inPlaceExportedDirty, so later exports stay complete), and the runner
// resolves the signal SUCCESS on every path that released the window. An
// error here therefore means the window's release itself went wrong — the
// one state where snapshotting on top would race a half-owned window.
func (s *Sandbox) waitForMemorySeal(ctx context.Context) error {
	s.memSealMu.Lock()
	done := s.memSealDone
	s.memSealMu.Unlock()

	if done == nil {
		return nil
	}

	_, err := done.WaitWithContext(ctx)

	return err
}

// FlushAndReadBalloonMetrics triggers an FC metrics flush and returns the
// updated cumulative virtio-balloon counters. Used by the FPH bench.
func (s *Sandbox) FlushAndReadBalloonMetrics(ctx context.Context) (fc.BalloonMetricsSnapshot, error) {
	return s.process.FlushAndReadBalloonMetrics(ctx)
}

// MemoryPrefetchData returns the ordered page fault data for prefetch mapping.
func (s *Sandbox) MemoryPrefetchData(ctx context.Context) (block.PrefetchData, error) {
	prefetchData, err := s.Resources.memory.PrefetchData(ctx)
	if err != nil {
		return block.PrefetchData{}, fmt.Errorf("failed to get prefetch data: %w", err)
	}

	return prefetchData, nil
}

// memfileDedup is how this pause deduplicates its memfile diff against the
// parent, and false when it does not. memfile-diff-dedup decides, except for a
// build layer whose guest profile sets DedupLayerMemfiles: that one is
// deduplicated whatever the flag's "enabled" says, behind
// build-layer-memfile-dedup, and keeps its raw diff when the dedup fails.
func (s *Sandbox) memfileDedup(ctx context.Context, useCase SnapshotUseCase) (block.DedupOptions, bool) {
	// Dedup maps a page equal to the parent's back to the parent's layer,
	// which for a sandbox with a node-local parent may be that parent.
	if _, ok := s.NodeLocalParent(); ok {
		return block.DedupOptions{}, false
	}
	ld := sandboxLDContext(s.Runtime, s.Config)
	cfg := s.featureFlags.JSONFlag(ctx, featureflags.MemfileDiffDedupFlag, ld).AsValueMap()
	layer := useCase == SnapshotUseCaseBuild &&
		s.Config.GuestProfile().Template().DedupLayerMemfiles &&
		s.featureFlags.BoolFlag(ctx, featureflags.BuildLayerMemfileDedupFlag, ld)
	if !layer && !cfg.Get("enabled").BoolValue() {
		return block.DedupOptions{}, false
	}

	dedup := memfileDedupOptions(cfg)
	dedup.KeepRawOnError = layer
	dedup.Budget.ReuseBuildHandles = s.featureFlags.BoolFlag(ctx, featureflags.MemfileDedupReuseBuildHandlesFlag, ld)

	return dedup, true
}

// memfileDedupOptions reads the memfile-diff-dedup keys other than "enabled".
func memfileDedupOptions(cfg ldvalue.ValueMap) block.DedupOptions {
	return block.DedupOptions{
		BestEffort: cfg.Get("bestEffort").BoolValue(),
		DirectIO:   cfg.Get("directIO").BoolValue(),
		Budget: block.DedupBudget{
			MaxFetchWindowsPerBlock:        cfg.Get("maxFetchWindowsPerBlock").IntValue(),
			MaxPromotedParentPagesPerBlock: cfg.Get("maxPromotedParentPagesPerBlock").IntValue(),
			MaxPagesPerPromotedFrame:       cfg.Get("maxPagesPerPromotedFrame").IntValue(),
			BlockFaultPct:                  cfg.Get("blockFaultPct").IntValue(),
			FetchRunWindowPages:            cfg.Get("fetchRunWindowPages").IntValue(),
		},
	}
}

func pauseProcessMemory(
	ctx context.Context,
	buildID uuid.UUID,
	originalHeader *header.Header,
	diffMetadata *header.DiffMetadata,
	cacheDir string,
	fc *fc.Process,
	memfd *block.Memfd,
	bgCopy bool,
	originalMemfile block.ReadonlyDevice,
	dedup block.DedupOptions,
	dedupInflightServe bool,
	dedupFreeIndex bool,
	keepMemfdOpen bool,
	balloonMode string,
	teamID string,
) (d build.Diff, h *DiffHeader, provisionalHeader *header.Header, provisionalDiff build.Diff, provisionalSwapDone func(), e error) {
	ctx, span := tracer.Start(ctx, "process-memory")
	defer span.End()

	// Duration of the synchronous memory export+diff (memory pauses only; fs-only
	// pauses skip this). The async header dedup goroutine below outlives this span.
	start := time.Now()
	defer func() {
		processMemoryDurationHistogram.Record(ctx, time.Since(start).Milliseconds(),
			metric.WithAttributes(
				// in_place splits the cohorts: an in-place checkpoint (VM
				// resumes after) vs a destroy-path pause / resume-fresh flow.
				// deferred=false: this is the synchronous copy — the deferred
				// path records its own (setup-only) sample at its return, so
				// the two are separable after the fact. It reflects the path
				// actually taken, not the flag.
				attribute.Bool("in_place", keepMemfdOpen),
				attribute.Bool("deferred", false),
				attribute.Bool("frozen", false),
				attribute.String("writer", memoryDiffWriterOrchestrator),
				attribute.String("balloon_mode", balloonMode),
				attribute.Bool("success", e == nil),
				telemetry.WithTeamID(teamID),
			))
	}()

	memfileDiffPath := build.GenerateDiffCachePath(cacheDir, buildID.String(), build.Memfile)
	metaOut := utils.NewSetOnce[*header.DiffMetadata]()
	// ExportMemory owns memfd and closes it on all paths, EXCEPT when
	// keepMemfdOpen is set (in-place snapshot): then it borrows the fd and the
	// running VM keeps ownership.
	cache, err := fc.ExportMemory(
		ctx, diffMetadata.Dirty, memfileDiffPath, diffMetadata.BlockSize, memfd, bgCopy,
		originalMemfile, dedup, diffMetadata.Empty, metaOut,
		dedupInflightServe, dedupFreeIndex, keepMemfdOpen,
	)
	if err != nil {
		return nil, nil, nil, nil, nil, fmt.Errorf("failed to export memory: %w", err)
	}

	diff, err := build.NewLocalDiffFromCache(
		build.GetDiffStoreKey(buildID.String(), build.Memfile),
		cache,
	)
	if err != nil {
		return nil, nil, nil, nil, nil, fmt.Errorf("failed to create local diff from cache: %w", errors.Join(err, cache.Close()))
	}

	// Provisional local header: while the deduped header is still
	// being computed, let a same-node resume serve dirty pages from the memfd via
	// a distinct provisional build id at identity offsets. Gated on the memfd
	// dedup path + the inflight-serve flag; best-effort (fall back to the deduped
	// header on any error). The upload always uses the deduped header below.
	// Skipped entirely when keepMemfdOpen: the running in-place VM owns the memfd,
	// so a provisional source serving from (and later releasing) it would
	// double-manage the live fd.
	if !keepMemfdOpen {
		provisionalHeader, provisionalDiff, provisionalSwapDone = buildProvisionalMemfile(ctx, cache, dedupInflightServe, originalMemfile, originalHeader, diffMetadata)
	}

	// Build the diff header on a goroutine so Pause returns without waiting
	// on memfd-dedup compare. ExportMemory resolves metaOut sync for every
	// other path, so Wait there is non-blocking; the goroutine is harmless.
	headerOut := utils.NewSetOnce[*header.Header]()
	go func() {
		setHeader := func(h *header.Header, err error) {
			if setErr := headerOut.SetResult(h, err); setErr != nil {
				logger.L().Warn(ctx, "set memfile diff header", zap.Error(setErr))
			}
		}
		meta, err := metaOut.Wait()
		if err != nil {
			setHeader(nil, err)

			return
		}
		// post == nil signals "no dedup ran" to the metric so it records
		// kind="none" with zero savings.
		post := meta
		if originalMemfile == nil {
			post = nil
		}
		recordSnapshotDedup(ctx, teamID, "memfile", memoryDiffWriterOrchestrator, diffMetadata, post, dedup.BestEffort)
		setHeader(meta.ToDiffHeader(ctx, originalHeader, buildID))
	}()

	return diff, headerOut, provisionalHeader, provisionalDiff, provisionalSwapDone, nil
}

// buildProvisionalMemfile builds the provisional local header + its memfd-backed
// diff source, plus a swap-done callback the AddSnapshot swap goroutine invokes
// once it has swapped the deduped header in (it lets the dedup goroutine release
// the memfd). Returns (nil, nil, nil) — falling back to the deduped header —
// when the path doesn't apply or on any error, so it never blocks a pause. The
// provisional source is keyed by a fresh build id so a header swap to the
// deduped header (after dedup) is race-free (see MemfdIdentitySource).
func buildProvisionalMemfile(
	ctx context.Context,
	cache block.DiffSource,
	enabled bool,
	originalMemfile block.ReadonlyDevice,
	originalHeader *header.Header,
	diffMetadata *header.DiffMetadata,
) (*header.Header, build.Diff, func()) {
	dc, ok := cache.(*block.DedupedMemfdCache)
	if !ok {
		return nil, nil, nil
	}
	// From here dc != nil. On every path that declines to build a provisional
	// source, signal MarkSwapped so runDedup's inflight memfd-hold releases at
	// drain-time instead of waiting out the swap grace — nothing will serve from
	// the memfd, so there's no reason to hold it.
	if !enabled || originalMemfile == nil || originalHeader == nil || diffMetadata == nil {
		dc.MarkSwapped()

		return nil, nil, nil
	}

	provisionalBuildID := uuid.New()
	provisionalHeader, err := diffMetadata.ToProvisionalDiffHeader(ctx, originalHeader, provisionalBuildID)
	if err != nil {
		logger.L().Warn(ctx, "build provisional memfile header; using deduped header", zap.Error(err))
		dc.MarkSwapped()

		return nil, nil, nil
	}

	provisionalSource := block.NewMemfdIdentitySource(dc, int64(originalHeader.Metadata.Size))
	provisionalDiff, err := build.NewLocalDiffFromCache(build.GetDiffStoreKey(provisionalBuildID.String(), build.Memfile), provisionalSource)
	if err != nil {
		logger.L().Warn(ctx, "build provisional memfile diff; using deduped header", zap.Error(err))
		dc.MarkSwapped()

		return nil, nil, nil
	}

	return provisionalHeader, provisionalDiff, dc.MarkSwapped
}

func (s *Sandbox) processRootfsSnapshot(
	ctx context.Context,
	buildID uuid.UUID,
	originalHeader *header.Header,
	pauseOpts *pauseOptions,
	cleanup *Cleanup,
) (d build.Diff, h *header.Header, startSeal func(context.Context), e error) {
	ctx, span := tracer.Start(ctx, "process-rootfs")
	defer span.End()
	// Duration of the rootfs export+diff, split by fs_only (runs for both pause
	// kinds) so the fs-only pause latency can be decomposed into quiesce + rootfs.
	// This is the pause CRITICAL-PATH rootfs cost: the full export for the
	// synchronous path, but only the eject/setup for the deferred path — the
	// background reflink seal (runDeferredRootfsExport) is intentionally excluded.
	//
	// The `deferred` attribute records which of those two populations a sample
	// belongs to: without it the (much smaller) deferred setup-only timings would
	// be indistinguishable from full synchronous exports. It reflects the path
	// actually taken — the fall-through below flips it off when a provider can't
	// defer. `success` here is the critical-path outcome only; on the deferred
	// path the actual export success/failure is recorded by the seal metric
	// (rootfsSealDurationHistogram), so a deferred success=true is setup-only.
	start := time.Now()
	defer func() {
		processRootfsDurationHistogram.Record(ctx, time.Since(start).Milliseconds(),
			metric.WithAttributes(
				attribute.Bool("fs_only", pauseOpts.filesystemSnapshot),
				attribute.Bool("deferred", pauseOpts.deferRootfsExport),
				// frozen: a checkpoint served from the guest, which exports nothing.
				attribute.Bool("frozen", pauseOpts.frozen != nil),
				// in_place splits the cohorts: an in-place checkpoint (VM
				// resumes after) vs a destroy-path pause / resume-fresh flow.
				attribute.Bool("in_place", pauseOpts.maintainSandbox),
				attribute.Bool("success", e == nil),
				s.teamAttr(),
			))
	}()

	originalHeader, e = atCurrentDiskSize(ctx, originalHeader, s.rootfs)
	if e != nil {
		return nil, nil, nil, e
	}

	if pauseOpts.frozen != nil {
		diff, h, err := pauseOpts.frozen.rootfsSnapshot(ctx, buildID, originalHeader, s.Runtime.TeamID, cleanup)

		return diff, h, nil, err
	}

	// In-place checkpoint: the sandbox keeps running. With deferred export, swap a
	// fresh COW cache onto the live overlay and seal the frozen one in the
	// background (then fold it back); otherwise export in place synchronously.
	// Both keep the VM alive; the destroy-path branches below never run for it.
	if pauseOpts.maintainSandbox {
		var releaseFold func()
		if pauseOpts.deferRootfsExport {
			release, err := s.reserveSealFold(ctx, pauseOpts.reserveFoldDisk)
			if err != nil {
				s.log().Warn(ctx, "exporting the rootfs before the guest resumes: no disk for the fold of a deferred export", zap.Error(err))
				pauseOpts.deferRootfsExport = false
			} else {
				releaseFold = release
			}
		}
		if pauseOpts.deferRootfsExport {
			rootfsDiff, rootfsHeader, startSeal, err := s.setupInPlaceRootfsExport(ctx, buildID, originalHeader, cleanup)
			// Read here: once this seal has ended, the next checkpoint puts its own in
			// place. After a failed setup it is one that has ended, or none.
			if seal := s.currentRootfsSeal(); seal != nil {
				go func() {
					<-seal.Done
					releaseFold()
				}()
			} else {
				releaseFold()
			}
			switch {
			case errors.Is(err, rootfs.ErrDeferredExportNotSupported):
				// Provider can't swap (e.g. DirectProvider); fall through to the
				// synchronous in-place export below.
				pauseOpts.deferRootfsExport = false
			case err != nil:
				return nil, nil, nil, fmt.Errorf("in-place rootfs export setup failed: %w", err)
			default:
				return rootfsDiff, rootfsHeader, startSeal, nil
			}
		}

		// Synchronous in-place export: reflink on the critical path but keep the VM
		// alive (closeHook nil -> ExportDiffInPlace).
		rootfsDiff, rootfsHeader, err := pauseProcessRootfs(
			ctx,
			buildID,
			originalHeader,
			&RootfsDiffCreator{rootfs: s.rootfs},
			s.config.DefaultCacheDir,
			s.Runtime.TeamID,
		)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("synchronous in-place rootfs export failed: %w", err)
		}
		cleanup.AddNoContext(ctx, rootfsDiff.Close)

		return rootfsDiff, rootfsHeader, nil, nil
	}

	if pauseOpts.deferRootfsExport {
		rootfsDiff, rootfsHeader, startSeal, err := s.setupDeferredRootfsExport(ctx, buildID, originalHeader, cleanup)
		switch {
		case errors.Is(err, rootfs.ErrDeferredExportNotSupported):
			// The provider (e.g. DirectProvider) can't defer; fall through to the
			// synchronous export below. Safe because PrepareExportDiff returns this
			// sentinel before ejecting/stopping anything.
			pauseOpts.deferRootfsExport = false
		case err != nil:
			return nil, nil, nil, fmt.Errorf("deferred rootfs export setup failed: %w", err)
		default:
			return rootfsDiff, rootfsHeader, startSeal, nil
		}
	}

	rootfsDiff, rootfsHeader, err := pauseProcessRootfs(
		ctx,
		buildID,
		originalHeader,
		&RootfsDiffCreator{
			rootfs:    s.rootfs,
			closeHook: s.Close,
		},
		s.config.DefaultCacheDir,
		s.Runtime.TeamID,
	)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("synchronous rootfs export failed: %w", err)
	}
	cleanup.AddNoContext(ctx, rootfsDiff.Close)

	return rootfsDiff, rootfsHeader, nil, nil
}

func pauseProcessRootfs(
	ctx context.Context,
	buildID uuid.UUID,
	originalHeader *header.Header,
	diffCreator DiffCreator,
	cacheDir string,
	teamID string,
) (d build.Diff, h *header.Header, e error) {
	rootfsDiffFile, err := build.NewLocalDiffFile(cacheDir, buildID.String(), build.Rootfs)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create rootfs diff: %w", err)
	}

	rootfsDiffMetadata, err := diffCreator.process(ctx, rootfsDiffFile.File)
	if err != nil {
		err = errors.Join(err, rootfsDiffFile.Close())

		return nil, nil, fmt.Errorf("error creating diff: %w", err)
	}
	telemetry.ReportEvent(ctx, "exported rootfs")
	recordSnapshotDiff(ctx, teamID, "rootfs", rootfsDiffMetadata, originalHeader)

	rootfsDiff, err := rootfsDiffFile.CloseToDiff(int64(originalHeader.Metadata.BlockSize))
	if err != nil {
		return nil, nil, fmt.Errorf("failed to convert rootfs diff file to local diff: %w", err)
	}
	telemetry.ReportEvent(ctx, "converted rootfs diff file to local diff")

	rootfsHeader, err := rootfsDiffMetadata.ToDiffHeader(ctx, originalHeader, buildID)
	if err != nil {
		err = errors.Join(err, rootfsDiff.Close())

		return nil, nil, fmt.Errorf("failed to create rootfs header: %w", err)
	}

	return rootfsDiff, rootfsHeader, nil
}

// setupDeferredRootfsExport ejects the writable cache and stops the sandbox
// (destroy path), then prepares the deferred rootfs diff + header from the frozen
// ejected cache. It returns a startSeal closure that reflinks the cache into the
// diff in the background, so the pause returns without paying the reflink stall.
// Only safe on the suspend path, where nothing reads the diff before the seal
// completes.
// rootfsSealPrep carries the artifacts of the setup steps shared by both
// deferred-seal flows (destroy-path eject and in-place swap). When empty is
// set, the frozen cache has no dirty blocks and only rootfsHeader is valid.
type rootfsSealPrep struct {
	diffMetadata *header.DiffMetadata
	rootfsHeader *header.Header
	blockSize    int64
	diffPromise  *utils.SetOnce[build.Diff]
	rootfsDiff   build.Diff
	empty        bool
}

// prepareRootfsSeal runs the setup shared by setupDeferredRootfsExport and
// setupInPlaceRootfsExport: read the frozen cache's diff metadata, emit the
// same rootfs size/ratio metrics the synchronous path does, build the diff
// header, detect the empty-diff case, and construct the deferred-diff
// plumbing. Disposing of the frozen cache on error is deliberately the
// caller's job — that is exactly where the two flows differ (Close for the
// ejected cache vs fold-back for the swapped one).
func (s *Sandbox) prepareRootfsSeal(
	ctx context.Context,
	sealCache *block.Cache,
	originalHeader *header.Header,
	buildID uuid.UUID,
) (*rootfsSealPrep, error) {
	diffMetadata, err := sealCache.DiffMetadata()
	if err != nil {
		return nil, fmt.Errorf("reading frozen cache metadata: %w", err)
	}
	recordSnapshotDiff(ctx, s.Runtime.TeamID, "rootfs", diffMetadata, originalHeader)

	rootfsHeader, err := diffMetadata.ToDiffHeader(ctx, originalHeader, buildID)
	if err != nil {
		return nil, fmt.Errorf("building rootfs diff header: %w", err)
	}

	prep := &rootfsSealPrep{diffMetadata: diffMetadata, rootfsHeader: rootfsHeader}

	// No dirty filesystem blocks: the seal would produce an empty diff, i.e. the
	// same *NoDiff the synchronous path returns. The caller returns NoDiff (and
	// skips the background seal — nothing to reflink) so AddSnapshot omits it
	// from the DiffStore and peer LookupDiff keeps returning ErrNotAvailable
	// rather than an entry whose Slice/Size yield NoDiffError.
	if diffMetadata.Dirty.IsEmpty() {
		prep.empty = true

		return prep, nil
	}

	prep.blockSize = int64(originalHeader.Metadata.BlockSize)
	prep.diffPromise = utils.NewSetOnce[build.Diff]()
	prep.rootfsDiff = build.NewDeferredDiff(build.GetDiffStoreKey(buildID.String(), build.Rootfs), prep.blockSize, prep.diffPromise)

	return prep, nil
}

// runRootfsSealCore is the timed reflink shared by both background seal
// runners: seal the frozen cache into the diff, resolve the promise, and
// record the seal histogram split by flow (in_place) and outcome. What happens
// to the frozen cache afterwards — Close for the destroy path, fold-back for
// in-place — stays with the caller.
func (s *Sandbox) runRootfsSealCore(
	ctx context.Context,
	sealCache *block.Cache,
	buildID uuid.UUID,
	blockSize int64,
	meta *header.DiffMetadata,
	diffPromise *utils.SetOnce[build.Diff],
	inPlace bool,
) error {
	start := time.Now()
	err := s.sealCacheToDiff(ctx, sealCache, buildID, blockSize, meta, diffPromise)
	rootfsSealDurationHistogram.Record(ctx, time.Since(start).Milliseconds(),
		metric.WithAttributes(
			attribute.Bool("in_place", inPlace),
			attribute.Bool("success", err == nil),
			s.teamAttr(),
		))

	return err
}

func (s *Sandbox) setupDeferredRootfsExport(
	ctx context.Context,
	buildID uuid.UUID,
	originalHeader *header.Header,
	cleanup *Cleanup,
) (d build.Diff, h *header.Header, startSeal func(context.Context), e error) {
	sealCache, err := s.rootfs.PrepareExportDiff(ctx, s.Close)
	if err != nil {
		return nil, nil, nil, err
	}

	prep, err := s.prepareRootfsSeal(ctx, sealCache, originalHeader, buildID)
	if err != nil {
		return nil, nil, nil, errors.Join(err, sealCache.Close())
	}

	// Empty diff: close the ejected cache now since no seal will own it.
	if prep.empty {
		if err := sealCache.Close(); err != nil {
			return nil, nil, nil, fmt.Errorf("closing empty ejected cache: %w", err)
		}

		return &build.NoDiff{}, prep.rootfsHeader, func(context.Context) {}, nil
	}

	diffPromise := prep.diffPromise
	rootfsDiff := prep.rootfsDiff

	// The ejected cache and the deferred diff's promise are both owned by the
	// background seal once it starts. If Pause aborts before startSeal runs (e.g.
	// m.ToFile fails), the goroutine never runs, so on that path we close the
	// cache here (else its mmap + backing file leak) and poison the promise (else
	// the deferred diff's Close and any waiter block forever on a seal that will
	// never resolve). Both are guarded by `started`: once the seal owns them, this
	// cleanup is a no-op, so we never double-close the cache nor race a spurious
	// SetError against the seal's SetValue (which would drop the sealed diff).
	// atomic because startSeal writes it on the pause goroutine and these cleanups
	// read it on the cleanup goroutine.
	var started atomic.Bool
	cleanup.Add(ctx, func(context.Context) error {
		if started.Load() {
			return nil
		}

		return sealCache.Close()
	})

	// LIFO: the abort resolver (added last) runs before rootfsDiff.Close, so on the
	// error path the deferred diff's Close never blocks on a seal that won't run.
	cleanup.AddNoContext(ctx, rootfsDiff.Close)
	cleanup.Add(ctx, func(context.Context) error {
		if started.Load() {
			return nil
		}
		_ = diffPromise.SetError(errors.New("pause aborted before deferred rootfs export ran"))

		return nil
	})

	startSeal = func(sealCtx context.Context) {
		started.Store(true)
		go s.runDeferredRootfsExport(sealCtx, sealCache, buildID, prep.blockSize, prep.diffMetadata, diffPromise)
	}

	return rootfsDiff, prep.rootfsHeader, startSeal, nil
}

// runDeferredRootfsExport reflinks the ejected cache into the rootfs diff and
// closes the cache. The sandbox is already stopped, so there is nothing to fold
// or serialize; the upload waits on the deferred diff, gating shutdown via the
// server's upload WaitGroup.
func (s *Sandbox) runDeferredRootfsExport(
	ctx context.Context,
	sealCache *block.Cache,
	buildID uuid.UUID,
	blockSize int64,
	meta *header.DiffMetadata,
	diffPromise *utils.SetOnce[build.Diff],
) {
	ctx, span := tracer.Start(ctx, "deferred-rootfs-export")
	defer span.End()

	// The seal core records the background reflink latency separately from the
	// critical-path process_rootfs.duration, so the deferred export's off-path
	// cost stays visible.
	err := s.runRootfsSealCore(ctx, sealCache, buildID, blockSize, meta, diffPromise, false)
	if err != nil {
		s.log().Error(ctx, "deferred rootfs export failed", zap.Error(err))
	} else {
		telemetry.ReportEvent(ctx, "rootfs diff sealed (deferred)")
	}

	// The sandbox is torn down; the ejected cache is ours to close regardless of
	// the export outcome.
	if err := sealCache.Close(); err != nil {
		s.log().Warn(ctx, "closing ejected rootfs cache", zap.Error(err))
	}
}

// sealCacheToDiff reflinks the frozen cache into a fresh local diff file and
// resolves diffPromise with the materialized diff.
func (s *Sandbox) sealCacheToDiff(
	ctx context.Context,
	sealCache *block.Cache,
	buildID uuid.UUID,
	blockSize int64,
	meta *header.DiffMetadata,
	diffPromise *utils.SetOnce[build.Diff],
) error {
	diffFile, err := build.NewLocalDiffFile(s.config.DefaultCacheDir, buildID.String(), build.Rootfs)
	if err != nil {
		return s.failRootfsSeal(diffPromise, fmt.Errorf("create rootfs diff file: %w", err))
	}

	// Export using the metadata captured at setup so the sealed data matches the
	// header built from the same bitmap read (rather than re-reading the tracker).
	if _, err := sealCache.ExportToDiffWithMetadata(ctx, diffFile.File, meta); err != nil {
		return s.failRootfsSeal(diffPromise, errors.Join(fmt.Errorf("export rootfs diff: %w", err), diffFile.Close()))
	}
	telemetry.ReportEvent(ctx, "exported rootfs")

	diff, err := diffFile.CloseToDiff(blockSize)
	if err != nil {
		return s.failRootfsSeal(diffPromise, fmt.Errorf("materialize rootfs diff: %w", err))
	}

	if err := diffPromise.SetValue(diff); err != nil {
		// The promise was already settled (pause aborted); drop the diff so its
		// cache file doesn't leak.
		return errors.Join(err, diff.Close())
	}

	return nil
}

// failRootfsSeal settles the deferred diff with err and returns it.
func (s *Sandbox) failRootfsSeal(diffPromise *utils.SetOnce[build.Diff], err error) error {
	// Tag the failure with ErrDeferredSealFailed so the upload retry loop can tell
	// this permanent, one-shot seal failure apart from transient upload errors and
	// stop retrying (the seal never re-runs, so the diff can never materialize).
	sealErr := fmt.Errorf("%w: %w", build.ErrDeferredSealFailed, err)
	_ = diffPromise.SetError(sealErr)

	return sealErr
}

// EnsurePausable surfaces any latched in-place seal failure before the pause
// machinery spins up: a latched error means the writable COW cache is missing
// blocks and no valid snapshot can ever be produced for this sandbox again.
// The caller uses it to fail fast WITH the real cause — it cannot use it to
// spare the sandbox, because the API pause chain deletes routing and removes
// the store record regardless of this RPC's result (and the sandbox state
// machine has no Pausing→Running edge), so a "refused" pause just leaves a
// live VM for the orphan reconciler to kill ~20s later, misattributed. It
// intentionally does NOT wait for a healthy in-flight seal — Pause itself
// does that.
func (s *Sandbox) EnsurePausable() error {
	s.rootfsSealMu.Lock()
	done := s.rootfsSealDone
	s.rootfsSealMu.Unlock()

	if done != nil {
		// Result is non-blocking: NotSetError means the seal is still healthy
		// and in flight, which is Pause's job to wait out, not a reason to
		// refuse.
		if _, err := done.Result(); err != nil && !errors.Is(err, utils.NotSetError{}) {
			return fmt.Errorf("sandbox cannot be paused: %w", err)
		}
	}

	// Same check for the deferred MEMORY seal — defensively: no current path
	// latches an error here (a failed or cancelled CoW window resolves the
	// signal SUCCESS once the window is released, because the artifact loss
	// is confined to that checkpoint — see runDeferredMemoryExport). A
	// latched error would mean the window RELEASE itself failed, i.e. the
	// memfd/WP armings may still be half-owned, which is the one memory
	// state a pause must not export on top of.
	s.memSealMu.Lock()
	memDone := s.memSealDone
	s.memSealMu.Unlock()

	if memDone != nil {
		if _, err := memDone.Result(); err != nil && !errors.Is(err, utils.NotSetError{}) {
			return fmt.Errorf("sandbox cannot be paused: %w", err)
		}
	}

	return nil
}

// SnapshotAdmissionOutcome labels how a snapshot-admission pre-flight ended.
type SnapshotAdmissionOutcome string

const (
	// SnapshotAdmissionReady: admitted without waiting.
	SnapshotAdmissionReady SnapshotAdmissionOutcome = "ready"
	// SnapshotAdmissionReadyAfterWait: the parent header became durable inside
	// the grace wait.
	SnapshotAdmissionReadyAfterWait SnapshotAdmissionOutcome = "ready_after_wait"
	// SnapshotAdmissionRefused: still deduplicating when the grace elapsed.
	SnapshotAdmissionRefused SnapshotAdmissionOutcome = "refused"
	// SnapshotAdmissionLatchedError: a latched seal failure means no valid
	// snapshot can ever be produced; not retryable.
	SnapshotAdmissionLatchedError SnapshotAdmissionOutcome = "latched_error"
	// SnapshotAdmissionRefusedDisk: the build filesystem cannot hold the
	// capture; refused retryably before anything destructive.
	SnapshotAdmissionRefusedDisk SnapshotAdmissionOutcome = "refused_disk"
	// SnapshotAdmissionEnvdHealthy: envd answered /health inside the probe
	// timeout. Distinct from SnapshotAdmissionReady so the probe's refusal
	// rate can be read without mixing in the durable-header check.
	SnapshotAdmissionEnvdHealthy SnapshotAdmissionOutcome = "envd_healthy"
	// SnapshotAdmissionEnvdUnhealthy: envd did not answer /health and the
	// snapshot was refused: a filesystem-only capture needs the agent, and a
	// caller that asked for a healthy guest gets no snapshot of a hung one.
	SnapshotAdmissionEnvdUnhealthy SnapshotAdmissionOutcome = "envd_unhealthy"
	// SnapshotAdmissionEnvdUnhealthyProceeded: envd did not answer /health and
	// the memory snapshot was taken anyway, recorded as taken over an
	// unresponsive agent; counted apart from the refusals.
	SnapshotAdmissionEnvdUnhealthyProceeded SnapshotAdmissionOutcome = "envd_unhealthy_proceeded"
	// SnapshotAdmissionSourceDependent: the sandbox still reads its
	// node-local parent from the node it came from; refused retryably.
	SnapshotAdmissionSourceDependent SnapshotAdmissionOutcome = "source_dependent"
	// SnapshotAdmissionFoldPending: folding the node-local parent did not
	// finish, or left too little time for the capture; refused retryably.
	SnapshotAdmissionFoldPending SnapshotAdmissionOutcome = "fold_pending"
	// SnapshotAdmissionFoldFailed: the node-local parent can never be
	// folded; not retryable.
	SnapshotAdmissionFoldFailed SnapshotAdmissionOutcome = "fold_failed"
	// SnapshotAdmissionFoldGraceExpired: retries of the fold made no progress
	// for longer than node-local-parent-fold-grace-milliseconds; not
	// retryable.
	SnapshotAdmissionFoldGraceExpired SnapshotAdmissionOutcome = "fold_grace_expired"
)

// rootfsCacheSizer is the optional capability of a rootfs provider to report
// what its writable cache occupies on disk; the NBD provider has it.
type rootfsCacheSizer interface {
	CacheSize(ctx context.Context) (int64, error)
}

// RootfsCacheSize reports the bytes the sandbox's writable rootfs cache
// occupies on disk, which a rootfs export copies; 0 when the provider cannot
// say.
func (s *Sandbox) RootfsCacheSize(ctx context.Context) (int64, error) {
	sizer, ok := s.rootfs.(rootfsCacheSizer)
	if !ok {
		return 0, nil
	}

	return sizer.CacheSize(ctx)
}

// ErrSnapshotAdmissionPending marks a retryable admission refusal: the parent
// memfile header was still deduplicating when the grace elapsed.
var ErrSnapshotAdmissionPending = errors.New("parent memfile header is still deduplicating")

// ErrSnapshotAdmissionEnvdUnhealthy marks a retryable admission refusal: envd
// did not answer its health probe. Retryable, never latched: an unanswered
// probe predicts an unresumable snapshot, it does not prove one.
var ErrSnapshotAdmissionEnvdUnhealthy = errors.New("envd is not responding to health checks")

// AwaitSnapshotAdmission is the pre-destructive snapshot-admission pre-flight:
// "can this sandbox produce a valid snapshot right now?". It folds the
// EnsurePausable latched-error checks together with the durable-parent
// readiness check, so the Pause/Checkpoint handlers ask once, BEFORE any
// destructive step. Readiness is monotonic per resumed sandbox (the
// provisional->durable swap never reverts), so a positive answer cannot be
// invalidated between this check and the snapshot.
//
// memorySnapshot=false (a filesystem-only pause) skips the durable-parent
// wait entirely — an fs-only snapshot has no memory parent, so it can never
// be refused here; only the latched checks apply.
//
// The wait runs on its own timer, never the RPC deadline. Returns:
//   - (Ready|ReadyAfterWait, waited, nil): admitted, proceed.
//   - (Refused, waited, ErrSnapshotAdmissionPending): refuse retryably.
//   - (LatchedError, waited, err): permanently unpersistable; the caller's
//     existing terminal handling applies.
//   - ("", waited, ctx.Err()): the caller's context ended mid-wait; nothing
//     was decided and the sandbox is untouched.
func (s *Sandbox) AwaitSnapshotAdmission(ctx context.Context, grace time.Duration, memorySnapshot bool) (SnapshotAdmissionOutcome, time.Duration, error) {
	ctx, span := tracer.Start(ctx, "snapshot-admission")
	defer span.End()

	outcome, waited, err := s.awaitSnapshotAdmission(ctx, grace, memorySnapshot)
	span.SetAttributes(
		attribute.String("outcome", string(outcome)),
		attribute.Int64("waited_ms", waited.Milliseconds()),
	)

	return outcome, waited, err
}

func (s *Sandbox) awaitSnapshotAdmission(ctx context.Context, grace time.Duration, memorySnapshot bool) (SnapshotAdmissionOutcome, time.Duration, error) {
	if err := s.EnsurePausable(); err != nil {
		return SnapshotAdmissionLatchedError, 0, err
	}

	if !memorySnapshot {
		return SnapshotAdmissionReady, 0, nil
	}

	memfile, err := s.Template.Memfile(ctx)
	if err != nil {
		// No memory parent to wait on (e.g. a filesystem-only boot); the
		// snapshot path tolerates a missing memfile.
		return SnapshotAdmissionReady, 0, nil
	}

	dh, ok := memfile.(interface {
		DurableHeaderNow() (*header.Header, bool)
		DurableHeader(ctx context.Context) (*header.Header, error)
	})
	if !ok {
		return SnapshotAdmissionReady, 0, nil
	}

	if _, ready := dh.DurableHeaderNow(); ready {
		return SnapshotAdmissionReady, 0, nil
	}

	// grace <= 0 yields an already-expired waitCtx: an instant probe. It must
	// still go through DurableHeader, which returns an already-resolved error
	// even under an expired context — a failed dedup classifies as latched,
	// never as retryable-pending.
	waitCtx, cancel := context.WithTimeout(ctx, grace)
	defer cancel()

	start := time.Now()
	_, err = dh.DurableHeader(waitCtx)
	waited := time.Since(start)

	switch {
	case err == nil:
		return SnapshotAdmissionReadyAfterWait, waited, nil
	case ctx.Err() != nil:
		return "", waited, ctx.Err()
	//nolint:errorlint // identity on purpose: timer expiry returns the raw
	// sentinel, while a permanent dedup failure stored in the future WRAPS a
	// context error — errors.Is would misread it as a pending swap.
	case err == context.DeadlineExceeded && waitCtx.Err() != nil:
		return SnapshotAdmissionRefused, waited, ErrSnapshotAdmissionPending
	default:
		// The durable future resolved with an error: the deduped header will
		// never exist, so no valid memory snapshot can ever be produced —
		// permanent, like a latched seal failure, not retryable.
		return SnapshotAdmissionLatchedError, waited, err
	}
}

// waitForRootfsSeal blocks until the most recent in-place background rootfs seal
// of this sandbox has completed (its fold made the writable COW cache whole
// again). Returns immediately if none has run. A failed prior seal surfaces its
// error so the caller aborts rather than exporting an incomplete writable cache.
func (s *Sandbox) waitForRootfsSeal(ctx context.Context) error {
	done := s.currentRootfsSeal()
	if done == nil {
		return nil
	}

	_, err := done.WaitWithContext(ctx)

	return err
}

// currentRootfsSeal is the completion of the latest in-place seal, nil before the first.
func (s *Sandbox) currentRootfsSeal() *utils.SetOnce[struct{}] {
	s.rootfsSealMu.Lock()
	defer s.rootfsSealMu.Unlock()

	return s.rootfsSealDone
}

// foldAndCloseSeal folds the just-swapped sealing cache back into the live
// writable cache and closes it, undoing a SwapForBackgroundSeal. Used on the
// setup error / empty-diff paths (VM still paused) so the writable cache stays a
// complete diff and the sealing slot is freed.
func (s *Sandbox) foldAndCloseSeal(ctx context.Context, sealCache *block.Cache) error {
	detached, err := s.rootfs.FoldSealed(ctx)
	if err != nil {
		return fmt.Errorf("fold sealed cache: %w", err)
	}
	if detached != nil {
		// The fold has already done everything correctness depends on: the
		// writable cache is a complete diff and the sealing slot is free.
		// Close only unmaps and unlinks a file nothing reads any more, so a
		// failure here is a leaked file — not an incomplete cache — and must
		// not feed the callers' latch. Mirrors the success-path seal close.
		if closeErr := detached.Close(); closeErr != nil {
			s.log().Warn(ctx, "closing folded seal cache failed (leaked file)", zap.Error(closeErr))
		}

		return nil
	}

	// Nothing was sealing: either the swap was already undone, or a teardown
	// beat this cleanup to it — on a ResumeInPlace failure the sandbox Close
	// tears down the overlay (closing the sealing cache) BEFORE the Pause
	// cleanup stack runs. Closing what we hold is then a double-close;
	// tolerate it rather than misreport the fold-back as failed.
	if err := sealCache.Close(); err != nil {
		if _, ok := errors.AsType[*block.CacheClosedError](err); ok {
			return nil
		}

		return err
	}

	return nil
}

// failSealSetup unwinds a failed in-place seal setup: it folds the
// just-swapped cache back so the writable cache stays a complete diff, and —
// when the fold-back ITSELF fails — latches the state into rootfsSealDone.
// These setup failures happen BEFORE rootfsSealDone is assigned, so without
// the latch a stuck sealing slot would be invisible: waitForRootfsSeal would
// succeed and a later destroy-path export would silently drop every block
// still only in the sealing layer, while the next in-place swap failed
// forever on the occupied slot. With the latch, every later pause aborts
// loudly instead (the sandbox itself survives via Pause's resume-on-error).
func (s *Sandbox) failSealSetup(ctx context.Context, sealCache *block.Cache, cause error) error {
	foldErr := s.foldAndCloseSeal(ctx, sealCache)
	if foldErr == nil {
		return cause
	}

	latched := utils.NewSetOnce[struct{}]()
	_ = latched.SetError(fmt.Errorf("%w: seal setup failed and the fold-back failed too: %w",
		build.ErrDeferredSealFailed, errors.Join(cause, foldErr)))
	s.rootfsSealMu.Lock()
	s.rootfsSealDone = latched
	s.rootfsSealMu.Unlock()

	return errors.Join(cause, foldErr)
}

// reserveSealFold reserves what the fold of the writable cache copies once a fresh
// cache has taken its place, so that a fold that was started can end. A size that
// cannot be read reserves nothing.
func (s *Sandbox) reserveSealFold(ctx context.Context, reserve func(ctx context.Context, bytes int64) (release func(), err error)) (release func(), err error) {
	size, err := s.RootfsCacheSize(ctx)
	if err != nil {
		s.log().Warn(ctx, "cannot size the fold of a deferred rootfs export, reserving no disk for it", zap.Error(err))

		return func() {}, nil
	}

	return reserve(ctx, size)
}

// setupInPlaceRootfsExport swaps a fresh COW cache onto the live overlay and
// prepares the deferred rootfs diff + header from the now-frozen previous cache,
// all synchronously (the VM is paused). It returns a startSeal closure the caller
// invokes AFTER the guest has resumed in place, which reflinks the frozen cache
// off the critical path and folds it back into the writable cache. Returns
// rootfs.ErrDeferredExportNotSupported (via SwapForBackgroundSeal) when the
// provider can't swap, so the caller falls back to a synchronous in-place export.
func (s *Sandbox) setupInPlaceRootfsExport(
	ctx context.Context,
	buildID uuid.UUID,
	originalHeader *header.Header,
	cleanup *Cleanup,
) (d build.Diff, h *header.Header, startSeal func(context.Context), e error) {
	sealCache, err := s.rootfs.SwapForBackgroundSeal(ctx)
	if err != nil {
		return nil, nil, nil, err
	}
	// From here the overlay is swapped: any failure must fold the frozen cache
	// back so the writable cache stays complete (the caller then aborts).

	prep, err := s.prepareRootfsSeal(ctx, sealCache, originalHeader, buildID)
	if err != nil {
		return nil, nil, nil, s.failSealSetup(ctx, sealCache, err)
	}

	sealDone := utils.NewSetOnce[struct{}]()
	s.rootfsSealMu.Lock()
	s.rootfsSealDone = sealDone
	s.rootfsSealMu.Unlock()

	// Empty dirty set: nothing to seal. Fold the (empty) swapped cache back now,
	// resolve the seal signal, and return NoDiff (matching the synchronous path).
	if prep.empty {
		if err := s.foldAndCloseSeal(ctx, sealCache); err != nil {
			_ = sealDone.SetError(err)

			return nil, nil, nil, fmt.Errorf("folding empty swapped cache: %w", err)
		}
		_ = sealDone.SetValue(struct{}{})

		return &build.NoDiff{}, prep.rootfsHeader, func(context.Context) {}, nil
	}

	diffPromise := prep.diffPromise
	rootfsDiff := prep.rootfsDiff

	// If Pause aborts before startSeal runs (e.g. m.ToFile or ResumeInPlace fails),
	// the seal goroutine never runs. Guarded by `started`: settle the deferred
	// diff's promise so nothing blocks forever, and FOLD the frozen cache back
	// into the writable one. Leaving it attached is not an option: under
	// maintainSandbox a failed pause resumes the sandbox and it KEEPS RUNNING,
	// so an occupied sealing slot plus an errored seal signal would fail every
	// later in-place checkpoint of this sandbox (waitForRootfsSeal surfaces the
	// error; SwapCache refuses a second swap). After a successful fold-back the
	// writable cache is a complete diff again — only the aborted checkpoint's
	// artifact failed — so the seal signal resolves SUCCESS; a failed fold-back
	// keeps it errored, correctly poisoning exports of a genuinely incomplete
	// cache. The fold is safe with the guest running: FillMissingFrom only
	// fills blocks the writable cache lacks, so concurrent guest writes win.
	var started atomic.Bool
	cleanup.AddNoContext(ctx, rootfsDiff.Close)
	cleanup.Add(ctx, func(context.Context) error {
		if started.Load() {
			return nil
		}
		abortErr := errors.New("pause aborted before in-place rootfs export ran")
		_ = diffPromise.SetError(abortErr)
		if foldErr := s.foldAndCloseSeal(ctx, sealCache); foldErr != nil {
			_ = sealDone.SetError(fmt.Errorf("%w; folding the seal back also failed: %w", abortErr, foldErr))

			return fmt.Errorf("aborted in-place rootfs export fold-back: %w", foldErr)
		}
		_ = sealDone.SetValue(struct{}{})

		return nil
	})

	startSeal = func(sealCtx context.Context) {
		started.Store(true)
		go s.runInPlaceRootfsExport(sealCtx, sealCache, buildID, prep.blockSize, prep.diffMetadata, diffPromise, sealDone)
	}

	return rootfsDiff, prep.rootfsHeader, startSeal, nil
}

// runInPlaceRootfsExport reflinks the frozen sealing cache into the rootfs diff,
// resolves the deferred diff, then folds the sealing cache back into the live
// writable cache and releases it, freeing the sealing slot for the next
// checkpoint. It runs on its own goroutine after the guest has resumed; the
// upload waits on the deferred diff, so the server's upload WaitGroup transitively
// gates graceful shutdown on this seal.
func (s *Sandbox) runInPlaceRootfsExport(
	ctx context.Context,
	sealCache *block.Cache,
	buildID uuid.UUID,
	blockSize int64,
	meta *header.DiffMetadata,
	diffPromise *utils.SetOnce[build.Diff],
	sealDone *utils.SetOnce[struct{}],
) {
	ctx, span := tracer.Start(ctx, "in-place-rootfs-export")
	defer span.End()

	err := s.runRootfsSealCore(ctx, sealCache, buildID, blockSize, meta, diffPromise, true)
	if err != nil {
		s.log().Error(ctx, "in-place rootfs export failed", zap.Error(err))
		// The checkpoint's artifact is lost (diffPromise already carries
		// ErrDeferredSealFailed), but the SANDBOX must stay serviceable:
		// sealDone is a write-once field on the long-lived Sandbox, and an
		// error latched here would fail waitForRootfsSeal on every later
		// checkpoint AND every later pause — where Server.Pause has already
		// armed its deferred stop, so the first autopause would destroy the
		// sandbox with nothing persisted. The frozen cache is intact (the
		// failed reflink never closes it), so recover exactly like the
		// abort path: fold it back into the writable cache and resolve the
		// seal signal SUCCESS; latch the error only if the fold-back itself
		// fails, which is the genuinely unrecoverable-cache case.
		if foldErr := s.foldAndCloseSeal(ctx, sealCache); foldErr != nil {
			s.log().Error(ctx, "in-place rootfs export fold-back failed", zap.Error(foldErr))
			_ = sealDone.SetError(fmt.Errorf("%w; folding the seal back also failed: %w", err, foldErr))

			return
		}
		_ = sealDone.SetValue(struct{}{})

		return
	}
	telemetry.ReportEvent(ctx, "rootfs diff sealed (in-place)")

	// Fold the sealed cache into the live writable cache so it becomes a complete
	// diff again and the sealing slot frees for the next checkpoint.
	detached, err := s.rootfs.FoldSealed(ctx)
	if err != nil {
		s.log().Error(ctx, "folding sealed rootfs cache failed", zap.Error(err))
		_ = sealDone.SetError(fmt.Errorf("fold sealed rootfs cache: %w", err))

		return
	}
	if detached != nil {
		if closeErr := detached.Close(); closeErr != nil {
			s.log().Warn(ctx, "closing folded rootfs cache", zap.Error(closeErr))
		}
	}

	telemetry.ReportEvent(ctx, "rootfs seal folded")
	_ = sealDone.SetValue(struct{}{})
}

// createCgroup creates the sandbox's cgroup, which the caller removes. Without one Firecracker runs
// unaccounted, which is tolerated unless the sandbox needs a CPU limit: then the failure is returned.
func createCgroup(ctx context.Context, cgroupManager cgroup.Manager, cgroupName string, needsLimit bool) (*cgroup.CgroupHandle, error) {
	return telemetry.Observe1(ctx, tracer, "sandbox-create-cgroup", func(ctx context.Context) (*cgroup.CgroupHandle, error) {
		handle, err := cgroupManager.Create(ctx, cgroupName)
		if err == nil {
			if needsLimit && !handle.CanLimit() {
				return nil, errors.New("sandbox needs a vcpu limit but cgroups are disabled")
			}

			return handle, nil
		}
		if needsLimit {
			return nil, fmt.Errorf("failed to create cgroup for the vcpu limit: %w", err)
		}
		logger.L().Warn(ctx, "failed to create cgroup, continuing without cgroup accounting",
			zap.String("cgroup_name", cgroupName),
			zap.Error(err))
		telemetry.ReportEvent(ctx, "cgroup creation failed, continuing without accounting")

		return nil, nil
	}, trace.WithAttributes(attribute.String("cgroup_name", cgroupName)))
}

// Both fresh and resumed sandboxes acquire their slot with this lifecycle's
// release callback. The pool retains it with the slot's cleanup owner.
func (f *Factory) getNetworkSlot(
	ctx context.Context,
	cleanup *Cleanup,
	config *Config,
	runtime sandboxtypes.RuntimeMetadata,
	lifecycleID string,
) (*utils.Promise[*network.Slot], *handover, network.ReleaseNotify) {
	notify := f.Sandboxes.NetworkRelease(runtime.SandboxID, lifecycleID)
	promise, release := getNetworkSlot(ctx, f.networkPool, cleanup, config.Network, notify, runtime.SandboxType.EgressClass(), runtime.SandboxID)

	return promise, release, notify
}

// getNetworkSlot takes a slot from the pool. Its return to the pool is
// registered in cleanup through the returned handover, so a reboot in place
// can move the slot to the next sandbox.
func getNetworkSlot(
	ctx context.Context,
	networkPool network.PoolInterface,
	cleanup *Cleanup,
	networkConfig *orchestrator.SandboxNetworkConfig,
	networkReleased network.ReleaseNotify,
	egressClass sandboxtypes.EgressClass,
	sandboxID string,
) (*utils.Promise[*network.Slot], *handover) {
	release := newHandover(nil)

	return utils.NewPromise(func() (*network.Slot, error) {
		ctx, span := tracer.Start(ctx, "get network-slot")
		defer span.End()

		slot, err := networkPool.Get(ctx, networkConfig, egressClass)
		if err != nil {
			return nil, fmt.Errorf("failed to get network slot: %w", err)
		}
		slot.AssignSandbox(sandboxID)

		release.set(returnNetworkSlot(networkPool, slot, networkReleased))
		cleanup.Add(ctx, release.run)

		return slot, nil
	}), release
}

func returnNetworkSlot(networkPool network.PoolInterface, slot *network.Slot, networkReleased network.ReleaseNotify) func(context.Context) error {
	return func(ctx context.Context) error {
		ctx, span := tracer.Start(ctx, "clean network-slot")
		defer span.End()

		// Async so sandbox cleanup doesn't block on the return delay or
		// network teardown; the pool's Close waits for in-flight returns.
		return networkPool.ReturnAsync(ctx, slot, networkReleased, network.ReturnDelay)
	}
}

func serveMemory(
	ctx context.Context,
	cleanup *Cleanup,
	fcUffd uffd.Handler,
) error {
	ctx, span := tracer.Start(ctx, "serve-memory")
	defer span.End()

	telemetry.ReportEvent(ctx, "created uffd")

	if err := fcUffd.Start(ctx); err != nil {
		return fmt.Errorf("failed to start uffd: %w", err)
	}

	telemetry.ReportEvent(ctx, "started uffd")

	cleanup.AddPriority(ctx, func(ctx context.Context) error {
		_, span := tracer.Start(ctx, "uffd-stop")
		defer span.End()

		if err := fcUffd.Stop(); err != nil {
			return fmt.Errorf("failed to stop uffd: %w", err)
		}

		return nil
	})
	cleanup.Add(ctx, func(context.Context) error {
		// Stop only requests exit. Keep the memory handler's descriptors and
		// borrowed template data owned until its receive/serve work has joined.
		// The handler's operational error is already published through Exit and
		// MemoryHandlerErr; it is not a cleanup failure after the owner joined.
		// An external handler left to finish the snapshot exports exits on its
		// own time; joining it here would put the exports back on the pause.
		if d, ok := fcUffd.(interface{ ExitDetached() bool }); ok && d.ExitDetached() {
			return nil
		}
		_ = fcUffd.Exit().Wait()

		return nil
	})

	return nil
}

func (s *Sandbox) WaitForEnvd(
	ctx context.Context,
	startType StartType,
	timeout time.Duration,
) (e error) {
	start := time.Now()
	ctx, span := tracer.Start(ctx, "sandbox-wait-for-start")
	defer span.End()

	// Count the first attempt, but establish StartedAt on the first success.
	firstStart := s.startupRecorded.CompareAndSwap(false, true)
	var startup postStartBase
	captureStartup := func() {
		if firstStart && !s.skipStartupMetrics && startup.at.IsZero() {
			startup = postStartBase{at: time.Now(), stats: s.memory.ServeStats(), startType: startType}
		}
	}

	defer func() {
		if e == nil {
			s.startedAtOnce.Do(func() { s.SetStartedAt(time.Now()) })
		}

		if !firstStart {
			return
		}

		// A throwaway (the pause-resume prefetch harvest) is warm by construction
		// and must not pollute the customer resume KPIs (envd-init duration,
		// startup pages/source-pages — the consume-side payoff signals) or even be
		// distinguishable in them, so it records none of these. It is otherwise
		// kept out of Prometheus (registration-skip); the harvest's own metrics
		// cover its timing/size.
		if !s.skipStartupMetrics {
			duration := time.Since(start).Milliseconds()
			waitForEnvdDurationHistogram.Record(ctx, duration,
				metric.WithAttributes(s.waitForEnvdDurationAttrs(startType, e)...))

			// The demand-fault working set captured when /init answered, or when
			// initEnvd ended if no response arrived.
			// Recorded for both outcomes so failed starts can be correlated with
			// page volume without including time spent recording these metrics.
			stats := startup.stats
			startupAttrs := metric.WithAttributes(
				attribute.String("start_type", string(startType)),
				attribute.Bool("success", e == nil),
				s.teamAttr(),
			)
			uffdStartupPagesHistogram.Record(ctx, stats.Pages, startupAttrs)
			uffdStartupSourcePagesHistogram.Record(ctx, stats.SourcePages, startupAttrs)
			uffdStartupBytesHistogram.Record(ctx, stats.Bytes, startupAttrs)
			// The same working set on the trace, with what the histograms cannot
			// carry: the time the faults cost, the worst one, and the backends
			// they were read from. This is what tells a cold start from a slow
			// guest on one span.
			span.SetAttributes(startupSpanAttrs(stats)...)

			// The post-start windows start here: the guest is usable from now on,
			// and what it faults in after this is what its own processes wait on.
			// Started at the snapshot rather than with the checks, which on a resume
			// wait for any envd upgrade and would shift every window by its duration.
			if e == nil && s.recordsPostStartFaultIn(startType) {
				go s.recordPostStartFaultIn(span.SpanContext(), &startup) //nolint:contextcheck // outlives the request; keeps only its trace identity
			}
		}
	}()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var memoryExit <-chan struct{}
	if s.Resources != nil && s.memory != nil {
		memoryExit = s.memory.Exit().Done()
	}

	backendFailure := func() error {
		if memoryExit == nil {
			return nil
		}
		select {
		case <-memoryExit:
			return s.memory.Exit().Error()
		default:
			return nil
		}
	}

	// A resume's exit watcher stops the sandbox when the backend fails, so the
	// Firecracker exit can be a consequence of that failure.
	// Exit.Error() is nil for orchestrator-initiated teardowns; a nil %w renders
	// as %!w(<nil>).
	fcExited := func() {
		if backendErr := backendFailure(); backendErr != nil {
			cancel(fmt.Errorf("%w: %w", ErrMemoryBackendExited, backendErr))
		} else if exitErr := s.process.Exit.Error(); exitErr != nil {
			cancel(fmt.Errorf("%w: %w", ErrFcProcessExited, exitErr))
		} else {
			cancel(ErrFcProcessExited)
		}
	}

	go func() {
		deadline := time.After(timeout)
		for {
			select {
			case <-deadline:
				cancel(ErrWaitForEnvdTimeout)
			case <-ctx.Done():
			case <-s.process.Exit.Done():
				fcExited()
			case <-memoryExit:
				// A cold boot's no-op backend stops cleanly on guest reset; the
				// reset checks read the Firecracker exit that follows.
				exitErr := s.memory.Exit().Error()
				if exitErr == nil {
					memoryExit = nil

					continue
				}
				cancel(fmt.Errorf("%w: %w", ErrMemoryBackendExited, exitErr))
			}

			return
		}
	}()

	initErr := s.initEnvd(ctx, startType, firstStart, envdInitOptions{budget: timeout, onResponse: captureStartup})
	captureStartup()
	if initErr != nil {
		return fmt.Errorf("failed to init new envd: %w", initErr)
	}

	telemetry.ReportEvent(ctx, fmt.Sprintf("[sandbox %s]: initialized new envd", s.Metadata.Runtime.SandboxID))

	return nil
}

// teamAttr labels a per-sandbox metric with the sandbox's team.
func (m *Metadata) teamAttr() attribute.KeyValue {
	return telemetry.WithTeamID(m.Runtime.TeamID)
}

// waitForEnvdDurationAttrs is the attribute set the envd-init duration histogram is
// recorded with, for a start of startType that ended with e.
func (s *Sandbox) waitForEnvdDurationAttrs(startType StartType, e error) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		telemetry.WithEnvdVersion(s.Config.Envd.Version),
		attribute.Int64("timeout_ms", s.internalConfig.EnvdInitRequestTimeout.Milliseconds()),
		// success is kept for backward compatibility until consumers move to exit_type.
		attribute.Bool("success", e == nil),
		attribute.String("start_type", string(startType)),
		attribute.String("exit_type", string(classifyEnvdInitExit(e))),
		s.envdRunningVersionAttr(),
		attribute.String("loop", string(s.envdInitLoop())),
		s.teamAttr(),
	}

	return append(attrs, s.envdProtectionAttrs()...)
}

// envdInitLoop is the loop the handle's most recent initEnvd ran, legacy before any ran.
func (s *Sandbox) envdInitLoop() envdInitLoop {
	if l := s.lastEnvdInitLoop.Load(); l != nil {
		return *l
	}

	return envdInitLoopLegacy
}

func releaseCgroupFD(ctx context.Context, cgroupHandle *cgroup.CgroupHandle, sandboxID string) {
	if releaseErr := cgroupHandle.ReleaseCgroupFD(); releaseErr != nil {
		logger.L().Warn(ctx, "failed to release cgroup directory FD",
			logger.WithSandboxID(sandboxID),
			zap.Error(releaseErr))
	}
}

func (f *Factory) GetEnvdInitRequestTimeout(ctx context.Context) time.Duration {
	envdInitRequestTimeoutMs := f.featureFlags.IntFlag(ctx, featureflags.EnvdInitTimeoutMilliseconds)

	return time.Duration(envdInitRequestTimeoutMs) * time.Millisecond
}

// envdInitRequestTimeoutFor is the per-attempt /init budget for a sandbox: the
// flag's value, raised to the guest profile's floor.
func (f *Factory) envdInitRequestTimeoutFor(ctx context.Context, config *Config) time.Duration {
	budget := f.GetEnvdInitRequestTimeout(ctx)
	if floor := config.GuestProfile().EnvdInit().RequestTimeoutFloor; budget < floor {
		return floor
	}

	return budget
}

const (
	// envdWaitPerVolume extends the envd wait for each volume. envd mounts volumes one at
	// a time on every start and resume, about 28 ms each with a healthy NFS proxy.
	envdWaitPerVolume = 100 * time.Millisecond

	// envdWaitForStalledMount lets envd report which volume failed before the wait ends.
	// envd gives one volume at most 20 s (nfsVolumeBudget: two 10 s mount attempts, the
	// mount point created within them); the extra 10 s covers another volume that stalls
	// once and then mounts.
	envdWaitForStalledMount = 30 * time.Second

	// envdWaitDeadlineMargin is left before the request's deadline, so a resume whose
	// volumes run out of time fails and cleans up before the request is cancelled.
	envdWaitDeadlineMargin = 2 * time.Second
)

// envdWaitForVolumes is how long to wait for envd's /init to mount volumes. The time
// added for volumes ends envdWaitDeadlineMargin before ctx's deadline; the wait is never
// shorter than envdTimeout.
func envdWaitForVolumes(ctx context.Context, envdTimeout time.Duration, volumes int) time.Duration {
	if volumes == 0 {
		return envdTimeout
	}

	wait := envdTimeout + envdWaitForStalledMount + time.Duration(volumes)*envdWaitPerVolume
	if deadline, ok := ctx.Deadline(); ok {
		wait = max(envdTimeout, min(wait, time.Until(deadline)-envdWaitDeadlineMargin))
	}

	return wait
}

func (f *Factory) GetEnvdTimeout(ctx context.Context) time.Duration {
	envdTimeoutMs := f.featureFlags.IntFlag(ctx, featureflags.EnvdTimeoutMilliseconds)

	return time.Duration(envdTimeoutMs) * time.Millisecond
}
