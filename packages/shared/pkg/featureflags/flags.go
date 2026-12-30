package featureflags

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldcontext"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/env"
	"github.com/e2b-dev/infra/packages/shared/pkg/fcversion"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// kinds
const (
	SandboxKind                        ldcontext.Kind = "sandbox"
	SandboxTemplateAttribute           string         = "template-id"
	SandboxKernelVersionAttribute      string         = "kernel-version"
	SandboxFirecrackerVersionAttribute string         = "firecracker-version"
	SandboxEnvdVersionAttribute        string         = "envd-version"
	// SandboxExecutionIDAttribute is new on every start and resume, so a rollout
	// bucketed by it re-rolls per resume instead of keeping a sandbox in one bucket.
	SandboxExecutionIDAttribute string = "execution-id"
	// SandboxTypeAttribute distinguishes "sandbox" from "build" runs.
	SandboxTypeAttribute string = "sandbox-type"

	TeamKind             ldcontext.Kind = "team"
	UserKind             ldcontext.Kind = "user"
	ClusterKind          ldcontext.Kind = "cluster"
	BatcherKind          ldcontext.Kind = "batcher.name"
	InstanceGroupKind    ldcontext.Kind = "instance-group"
	ServiceKind          ldcontext.Kind = "service"
	TemplateKind         ldcontext.Kind = "template"
	VolumeKind           ldcontext.Kind = "volume"
	CompressFileTypeKind ldcontext.Kind = "compress-file-type"
	CompressUseCaseKind  ldcontext.Kind = "compress-use-case"

	// DeploymentEnvironmentKind has the same name and value as the
	// OpenTelemetry deployment.environment resource attribute, so a flag
	// rule and a dashboard filter select one place with one string.
	DeploymentEnvironmentKind ldcontext.Kind = "deployment_environment"
)

// All flags must be defined here: https://app.launchdarkly.com/projects/default/flags/
// A flag read through StringReader is the exception: its caller owns the key
// and the fallback.

type JSONFlag struct {
	name     string
	fallback ldvalue.Value
}

func (f JSONFlag) Key() string {
	return f.name
}

func (f JSONFlag) String() string {
	return f.name
}

func (f JSONFlag) Fallback() ldvalue.Value {
	return f.fallback
}

func NewJSONFlag(name string, fallback ldvalue.Value) JSONFlag {
	flag := JSONFlag{name: name, fallback: fallback}
	builder := launchDarklyOfflineStore.Flag(flag.name).ValueForAll(fallback)
	launchDarklyOfflineStore.Update(builder)

	return flag
}

var CleanNFSCache = NewJSONFlag("clean-nfs-cache", ldvalue.Null())

// RateLimitConfigFlag provides per-team rate limit overrides.
// JSON format:
//
//	{
//	  "/sandboxes/": {"rate": 50, "burst": 100},
//	  "/sandboxes/:sandboxID/pause": {"rate": 10, "burst": 20}
//	}
//
// Entries set per-team route limits; routes absent from the flag remain unlimited.
var RateLimitConfigFlag = NewJSONFlag("rate-limit-config", ldvalue.Null())

const (
	APIGroupRateLimitDisabled = "disabled"
	APIGroupRateLimitShadow   = "shadow"
	APIGroupRateLimitEnabled  = "enabled"
)

var RateLimitV2Mode = NewStringFlag("rate-limit-v2-mode", APIGroupRateLimitDisabled)

var RateLimitDeleteMode = NewStringFlag("rate-limit-delete-mode", APIGroupRateLimitDisabled)

const (
	PausedSandboxExpiryDisabled = "disabled"
	PausedSandboxExpiryDryRun   = "dry_run"
	PausedSandboxExpiryEnabled  = "enabled"
)

// PausedSandboxExpiryMode is what the API's expiry sweep does with a team's
// expired paused sandboxes: nothing (disabled), log and count what it would
// delete without touching them (dry_run), or soft-delete them (enabled).
// Evaluated per team. Any other value reads as disabled. Turning it back to
// disabled is the kill switch. PAUSED_SANDBOX_EXPIRY_MODE sets the fallback
// where there is no LaunchDarkly.
var PausedSandboxExpiryMode = NewStringFlag("paused-sandbox-expiry-mode", env.GetEnv("PAUSED_SANDBOX_EXPIRY_MODE", PausedSandboxExpiryDisabled))

// PausedSandboxExpiryTuning tunes the expiry sweep without a deploy:
//
//	{"batchSize": 100, "concurrency": 8, "budgetSeconds": 195}
//
// batchSize (1 to 1000) is how many expired paused sandboxes a page read
// returns, concurrency (1 to 64) how many of a page are handled at once, and
// budgetSeconds (10 to 195) how long a run takes sandboxes before it stops and
// leaves the rest to the next run; 195 keeps a run plus one last delete inside
// its hard timeout. A missing or out-of-range field takes the API's
// configured value (PAUSED_EXPIRY_BATCH_SIZE, PAUSED_EXPIRY_CONCURRENCY) or
// the 195 s budget. Read once at the start of every run, with no team context.
// The run interval stays PAUSED_EXPIRY_INTERVAL: River fixes periodic
// schedules when the API starts.
var PausedSandboxExpiryTuning = NewJSONFlag("paused-sandbox-expiry-tuning", ldvalue.Null())

const (
	SandboxDataDeletionDisabled = "disabled"
	SandboxDataDeletionDryRun   = "dry_run"
	SandboxDataDeletionEnabled  = "enabled"
)

// SandboxDataDeletionMode is a team's mode for the API's sandbox data deletion
// pass on a cluster listed in SANDBOX_DATA_DELETION_CLUSTERS. Evaluated per
// team, with the cluster. Any other value reads as disabled. A value that was
// not served decides nothing.
var SandboxDataDeletionMode = NewStringFlag("sandbox-data-deletion-mode", SandboxDataDeletionDisabled)

// SandboxPauseRateLimitFlag caps explicit pause requests per sandbox:
//
//	{"limit": 5, "period_s": 60}
//
// period_s must be 1 to 600, which keeps every limiter key in Redis for at
// most ten minutes. Null or an invalid value leaves pauses unlimited.
var SandboxPauseRateLimitFlag = NewJSONFlag("sandbox-pause-rate-limit", ldvalue.Null())

type BoolFlag struct {
	name     string
	fallback bool
}

func (f BoolFlag) Key() string {
	return f.name
}

func (f BoolFlag) String() string {
	return f.name
}

func (f BoolFlag) Fallback() bool {
	return f.fallback
}

// envBoolOr reads key as a bool, falling back when it is unset or unparseable.
// It exists so a bool flag's fallback can be overridden on a cluster with no
// LaunchDarkly (dev), where a flag otherwise resolves to a value only a rebuild
// can change — the same reason EnvdUpgradeTargetFlag reads its fallback from the
// environment.
func envBoolOr(key string, fallback bool) bool {
	raw := env.GetEnv(key, "")
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(raw)
	if err != nil {
		return fallback
	}

	return parsed
}

// envIntOr reads key as an integer, falling back when it is unset or
// unparseable, for the same reason as envBoolOr.
func envIntOr(key string, fallback int) int {
	raw := env.GetEnv(key, "")
	if raw == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}

	return parsed
}

func NewBoolFlag(name string, fallback bool) BoolFlag {
	flag := BoolFlag{name: name, fallback: fallback}
	builder := launchDarklyOfflineStore.Flag(flag.name).VariationForAll(fallback)
	launchDarklyOfflineStore.Update(builder)

	return flag
}

// OverrideBoolFlag forces a bool flag to a specific value in the offline store.
// Only takes effect when LAUNCH_DARKLY_API_KEY is not set (i.e. dev/CLI tools).
func OverrideBoolFlag(flag BoolFlag, value bool) {
	builder := launchDarklyOfflineStore.Flag(flag.name).VariationForAll(value)
	launchDarklyOfflineStore.Update(builder)
}

// OverrideJSONFlag forces a JSON flag to a specific value in the offline store.
// Only takes effect when LAUNCH_DARKLY_API_KEY is not set (i.e. dev/CLI tools).
func OverrideJSONFlag(flag JSONFlag, value ldvalue.Value) {
	builder := launchDarklyOfflineStore.Flag(flag.name).ValueForAll(value)
	launchDarklyOfflineStore.Update(builder)
}

var (
	SnapshotFeatureFlag                 = NewBoolFlag("use-nfs-for-snapshots", env.IsDevelopment())
	TemplateFeatureFlag                 = NewBoolFlag("use-nfs-for-templates", env.IsDevelopment())
	EnableWriteThroughCacheFlag         = NewBoolFlag("write-to-cache-on-writes", false)
	UseNFSCacheForBuildingTemplatesFlag = NewBoolFlag("use-nfs-for-building-templates", env.IsDevelopment())
	CreateStorageCacheSpansFlag         = NewBoolFlag("create-storage-cache-spans", env.IsDevelopment())
	OrchAcceptsCombinedHostFlag         = NewBoolFlag("orch-accepts-combined-host", false)
	WorkspacesEnabledFlag               = NewBoolFlag("workspacesEnabled", false)

	// NFSCacheIndexWritesFlag lets orchestrators record the builds they use
	// from the NFS chunk cache in Redis, the last-use index the cache cleaner
	// evicts from. Read at every flush, so turning it off stops writes within
	// one flush interval.
	NFSCacheIndexWritesFlag = NewBoolFlag("nfs-cache-index-writes", false)

	// SnapshotFileDeletesFlag lets an orchestrator delete the stored files of
	// the snapshots a DeleteSnapshotFiles call names. Read when a call arrives:
	// off, and at a client that is not Current, the orchestrator refuses that
	// call. A call that is under way is not stopped.
	SnapshotFileDeletesFlag = NewBoolFlag("snapshot-file-deletes", false)

	// ClientProxyResumeParkingFlag lets client-proxy retry a wake-on-traffic
	// resume that failed retryably, read by each request at its own park
	// transition: off means the first retryable failure is that request's answer.
	ClientProxyResumeParkingFlag = NewBoolFlag("client-proxy-resume-parking", false)

	// FsFreezeViaExecFlag freezes the guest rootfs with `fsfreeze -f /` run through
	// the envd exec API before a filesystem-only pause, for guests whose envd
	// predates the native /fsfreeze endpoint. Off = those guests fall back to a
	// plain guest sync. If the guest lacks fsfreeze or the freeze fails, that
	// pause still falls back to sync.
	FsFreezeViaExecFlag = NewBoolFlag("fsfreeze-via-exec", true)

	// FsOnlyResumeAPIFlag accepts memory:false on resume/connect of a
	// memory-inclusive snapshot (an explicit cold-boot rescue). Off = the
	// request is rejected, never silently downgraded to a memory restore.
	FsOnlyResumeAPIFlag = NewBoolFlag("fs-only-resume-api", false)

	// PrebootFsRecoveryFlag runs a jailed filesystem recovery before every cold
	// boot of a rootfs that was not frozen at pause (fs_quiesced absent/false).
	// Separate from FsOnlyResumeAPIFlag because it also changes the behavior of
	// existing filesystem-only cold boots whose pause fell back to sync.
	PrebootFsRecoveryFlag = NewBoolFlag("preboot-fs-recovery", true)

	// StorageSoftDeleteCheckFlag enables reading the storage-index soft-delete
	// tombstone on header load (one extra GCS Attrs on cold load). Off = no overhead.
	StorageSoftDeleteCheckFlag = NewBoolFlag("storage-soft-delete-check", false)
	// StorageSoftDeleteEnforceFlag makes a soft-deleted object fail the read
	// (fail closed) instead of only emitting a metric + log. Requires the check flag.
	StorageSoftDeleteEnforceFlag = NewBoolFlag("storage-soft-delete-enforce", false)

	// UseMemFdFlag asks Firecracker to back guest memory with a memfd and
	// pass the fd over the UFFD socket; the orchestrator then mmaps it
	// directly instead of using process_vm_readv on pause.
	UseMemFdFlag = NewBoolFlag("use-memfd", true)

	// UseSyncWPFlag asks Firecracker (via use_sync_wp on snapshot load) to
	// register guest memory for SYNCHRONOUS userfault write-protect events,
	// which the orchestrator's serve loop resolves, instead of the kernel's
	// in-place WP_ASYNC clears. Foundation for the copy-on-write background
	// memory snapshot. Default off = WP_ASYNC, today's behavior. Enable only
	// where the deployed FC accepts the use_sync_wp field: FC rejects unknown
	// fields on snapshot load, so a mismatch fails the resume loudly.
	UseSyncWPFlag = NewBoolFlag("use-sync-wp", false)

	// UffdInstallDedupFlag makes the UFFD serve loop drop a MISSING fault for
	// a page another worker is already installing instead of starting a
	// second worker, buffer and source read for it (one installer per page).
	// Read once per start/resume. Off restores one worker per fault message,
	// the behaviour before the dedup; it is the kill switch for that change.
	// UFFD_INSTALL_DEDUP sets the fallback where there is no LaunchDarkly.
	UffdInstallDedupFlag = NewBoolFlag("uffd-install-dedup", envBoolOr("UFFD_INSTALL_DEDUP", true))

	// InPlaceCheckpointFlag makes Checkpoint pause, snapshot and resume the
	// SAME Firecracker process (in-place) instead of resuming a fresh sandbox
	// from the new build. Only honored for sandboxes resumed with
	// UseSyncWPFlag on: in-place skips the snapshot re-load that re-arms
	// write-protection, so dirty tracking across repeated checkpoints relies
	// on the sync-WP serve loop; resume-fresh stays the fallback for async
	// sandboxes and when this flag is off.
	InPlaceCheckpointFlag = NewBoolFlag("in-place-checkpoint", false)

	// GuestRebootInPlaceFlag boots a sandbox whose guest reset itself (a
	// reboot, or a kernel crash that restarts) again on its own disk and
	// network slot, under the same sandbox and execution IDs, instead of
	// stopping it. Read at the moment of the reset for a running sandbox, and
	// at the start of a create or resume for a reset before envd answers. The
	// fallback reads GUEST_REBOOT_IN_PLACE so a deployment without
	// LaunchDarkly can turn it on.
	GuestRebootInPlaceFlag = NewBoolFlag("guest-reboot-in-place", envBoolOr("GUEST_REBOOT_IN_PLACE", false))

	// GuestPowerOffEndFlag keeps a sandbox whose guest powered itself off,
	// disk included, and lists it as powered off, so the API ends it with the
	// sandbox's own timeout action: a kill, or a filesystem-only pause.
	// Read when a cold boot, or a restore whose guest profile asks for it,
	// decides whether to declare the ACPI power-off device, at an exit to
	// decide whether to wait for the final guest counters, and again at the
	// power-off. A process whose Firecracker took the device is held whatever
	// the flag says then, so turning it off never costs that sandbox its disk.
	// Off, a power-off of a process that did not take the device itself (a
	// restore that sent no declaration, even when its snapshot's guest still
	// has the device) stops the sandbox as a crash does.
	// The fallback reads GUEST_POWEROFF_END so a deployment without
	// LaunchDarkly can turn it on.
	GuestPowerOffEndFlag = NewBoolFlag("guest-poweroff-end", envBoolOr("GUEST_POWEROFF_END", false))

	// SandboxEndedOnNodeFlag lists a sandbox that ended on its node without
	// being asked to (a crash, a reset that was not booted again) as ended for
	// two minutes, so the API's sync ends its record with kill reason
	// ended_on_node instead of keeping it running until its end time. A held
	// power-off is listed under GuestPowerOffEndFlag whatever this says. Off,
	// an unrequested end leaves the record as it did before. The fallback
	// reads SANDBOX_ENDED_ON_NODE so a deployment without LaunchDarkly can
	// turn it on.
	SandboxEndedOnNodeFlag = NewBoolFlag("sandbox-ended-on-node", envBoolOr("SANDBOX_ENDED_ON_NODE", false))

	// GuestProfilesFlag lets a registered non-default guest profile serve
	// the orchestrator's builds and sandboxes on this node. Read at the
	// start of every build FROM a parent of another guest OS and of every
	// create or resume of a template whose guest OS is not the default; the
	// default profile never reads it, and the standalone tools that resolve
	// a profile outside the orchestrator are not gated. Off (the default), a
	// create or resume is refused with a FailedPrecondition that carries no
	// create-refused detail, so placement still tries a node that has the
	// flag on, but a build fails its base phase: the API sends a build to one
	// builder and never retries it on another. Turn it on for every template
	// builder of a cluster together: target the deployment environment or the
	// instance groups that run builders, which every evaluation carries,
	// rather than single orchestrator nodes. An orchestrator sends no cluster
	// context, so a cluster rule never matches. The fallback reads
	// GUEST_PROFILES_ENABLED so a deployment without LaunchDarkly can turn it on.
	GuestProfilesFlag = NewBoolFlag("guest-profiles-enabled", envBoolOr("GUEST_PROFILES_ENABLED", false))

	// FilesystemOnlyCheckpointFlag enables the filesystem-only checkpoint:
	// the rootfs is exported and no memfile, the SAME Firecracker process is
	// resumed afterwards, and a sandbox created from the build cold-boots.
	// Independent of InPlaceCheckpointFlag: no memory is exported, so the
	// sync-WP tracking, the Firecracker release and the balloon that gate the
	// memory in-place path play no part. When off, the API and orchestrator
	// reject the request before changing the sandbox. There is no memory
	// fallback because the caller asked for a template that cold-boots.
	FilesystemOnlyCheckpointFlag = NewBoolFlag("filesystem-only-checkpoint", true)

	// EnvdInitHeldRequestFlag makes a start whose envd is at or above
	// utils.MinEnvdVersionForHeldInit wait on one /init for its whole envd-wait budget
	// instead of abandoning an attempt every envd-init-request-timeout-milliseconds, and
	// send that /init's body, timestamp included, only once envd asks for it
	// (Expect: 100-continue). Turning it off restores the per-request timeout
	// and retry loop on every start. Older envd versions always use that loop.
	EnvdInitHeldRequestFlag = NewBoolFlag("envd-init-held-request", true)

	// EnvdVsockDeviceFlag attaches a virtio-vsock device on a cold boot, so envd
	// also serves the host over vsock. Snapshots keep the device: every sandbox
	// resumed from one has it, and turning the flag off affects later cold
	// boots only. The fallback reads ENVD_VSOCK_DEVICE, for deployments without
	// LaunchDarkly.
	EnvdVsockDeviceFlag = NewBoolFlag("envd-vsock-device", envBoolOr("ENVD_VSOCK_DEVICE", false))

	// EnvdVsockTransportFlag sends the orchestrator's calls to envd over vsock
	// when the sandbox has the device; a failed vsock dial falls back to TCP.
	// Read on every dial, so turning it off takes effect at once. The fallback
	// reads ENVD_VSOCK_TRANSPORT, for deployments without LaunchDarkly.
	EnvdVsockTransportFlag = NewBoolFlag("envd-vsock-transport", envBoolOr("ENVD_VSOCK_TRANSPORT", false))

	// InPlaceCheckpointReportingFlag re-admits to the in-place checkpoint the
	// sandboxes whose balloon runs free-page reporting, and those whose
	// balloon could not be read. It only decides where DeferMemoryExportFlag
	// is on: there the CoW window pauses reporting and the deferred reports
	// drain onto the serve loop when it resumes, so off (the default) sends
	// both cohorts resume-fresh, and on lets them in place for a per-team A/B
	// of the two paths without a redeploy. Where the deferred export is off
	// the in-place checkpoint takes the synchronous copy, never touches
	// reporting, and every balloon goes in place regardless of this flag.
	InPlaceCheckpointReportingFlag = NewBoolFlag("in-place-checkpoint-reporting", false)

	// DeferMemoryExportFlag makes the in-place checkpoint export guest
	// memory through the CoW window instead of the synchronous dirty-RAM
	// copy: the dirty set is write-protect-armed while the VM is paused, the
	// guest resumes immediately, and pages are captured in the background
	// (first guest write to an uncaptured page copies the pre-image before
	// the write proceeds). Only takes effect on the in-place path with a
	// sync-WP UFFD backend. When the VM's balloon runs continuous free-page
	// REPORTING, reporting is PAUSED for the window's lifetime (a REMOVE
	// zapping an uncaptured page would export zeros where pause-time content
	// is owed); requires an FC build with /balloon/reporting — pause failures
	// fall back to the synchronous copy. (The synchronous pre-pause
	// free-page-hinting drain settles before the dirty readout and needs no
	// pause.) Default off = today's synchronous copy. Because of that pause,
	// this flag also moves the checkpoint ROUTE of reporting-built (and
	// unread-balloon) sandboxes: turning it on sends them resume-fresh unless
	// InPlaceCheckpointReportingFlag re-admits them, and turning it off
	// mid-ramp sends them back in place. The route panel and the checkpoint
	// counter's route label show the move.
	DeferMemoryExportFlag = NewBoolFlag("defer-memory-export", false)

	// SyncWPTrackerDirtyFlag derives the pause-time dirty set from the
	// orchestrator's page tracker (installs + synchronous WP-fault
	// promotions) instead of Firecracker's GetDirtyMemory pagemap scan,
	// skipping that RPC entirely. Only consulted for sandboxes resumed with
	// UseSyncWPFlag on — under WP_ASYNC the kernel clears protections
	// in-place and the tracker never sees guest writes. Evaluated fresh at
	// each pause, so flipping it off immediately reverts running sandboxes to
	// the pagemap source (kill switch). Burn-in gate before enabling: the
	// dirty-source divergence log (emitted while this flag is off) must
	// show pagemap_only == 0 for sync-WP sandboxes — a nonzero count means
	// the tracker missed a write and would corrupt the snapshot.
	SyncWPTrackerDirtyFlag = NewBoolFlag("sync-wp-tracker-dirty", false)

	// MemfdBackgroundCopyFlag streams the memfd into the snapshot cache on
	// a goroutine so Pause returns as soon as the diff metadata is written.
	// Only takes effect when UseMemFdFlag is also on.
	MemfdBackgroundCopyFlag = NewBoolFlag("memfd-background-copy", true)

	// MemfileDiffDedupFlag enables 4 KiB-page dedup of the memfile diff
	// against the base memfile. bestEffort skips uncached blocks; directIO
	// opens the dedup output with O_DIRECT. The remaining keys budget fetch
	// defragmentation of the deduped diff — fetchRunWindowPages is the
	// uncompressed frame/window size served per backing fetch — see
	// orchestrator block.DedupBudget for semantics (0 = disabled/default).
	MemfileDiffDedupFlag = NewJSONFlag("memfile-diff-dedup", ldvalue.FromJSONMarshal(map[string]any{
		"enabled":                        false,
		"bestEffort":                     false,
		"directIO":                       false,
		"maxFetchWindowsPerBlock":        0,
		"maxPromotedParentPagesPerBlock": 0,
		"maxPagesPerPromotedFrame":       0,
		"blockFaultPct":                  0,
		"fetchRunWindowPages":            0,
	}))

	// MemfileDedupReuseBuildHandlesFlag lets the memfile dedup ask the build
	// store for a build's handle once per block instead of once per 4 KiB
	// page. Off leaves the per-page path as it is. Its fallback reads
	// MEMFILE_DEDUP_REUSE_BUILD_HANDLES so a cluster without LaunchDarkly can
	// turn it on.
	MemfileDedupReuseBuildHandlesFlag = NewBoolFlag("memfile-dedup-reuse-build-handles", envBoolOr("MEMFILE_DEDUP_REUSE_BUILD_HANDLES", false))

	// MemfdDedupInflightServeFlag lets a resume that overlaps an in-flight
	// memfile dedup serve dirty pages straight from the still-mapped memfd
	// instead of blocking until dedup finishes. It gates both windows: serving
	// via a provisional local header while dedup is still computing the deduped
	// header, and serving during the dedup drain before the compacted diff is
	// ready. Only affects the memfd-dedup path; off restores the prior
	// wait-for-dedup behavior.
	MemfdDedupInflightServeFlag = NewBoolFlag("memfd-dedup-inflight-serve", true)

	// MemfdDedupFreeIndexFlag frees the memfd dedup cache's packed index when
	// its memfd is released. The index only translates in-flight drain reads
	// to memfd offsets, which cannot be served once the memfd is gone, yet it
	// otherwise stays on the cache for as long as the diff store keeps it.
	// Only MemfdDedupInflightServeFlag pauses build an index, so elsewhere
	// this flag has nothing to free.
	MemfdDedupFreeIndexFlag = NewBoolFlag("memfd-dedup-free-index", true)

	// SnapshotCacheDropProvisionalHeaderFlag drops the two long-lived holders
	// of a pause's provisional memfile header: the local template's header
	// holder, cleared once Fetch has read it to build the memfile device, and the
	// snapshot the upload keeps, cleared as the upload is created. The device
	// keeps its own reference until the deduped or the published header
	// replaces it. Only MemfdDedupInflightServeFlag pauses build a provisional
	// header.
	SnapshotCacheDropProvisionalHeaderFlag = NewBoolFlag("snapshot-cache-drop-provisional-header", true)

	// PeerToPeerChunkTransferFlag enables peer-to-peer chunk routing.
	PeerToPeerChunkTransferFlag = NewBoolFlag("peer-to-peer-chunk-transfer", false)
	// PeerToPeerAsyncCheckpointFlag makes Checkpoint upload fire-and-forget instead
	// of synchronous. Only safe to enable after PeerToPeerChunkTransferFlag is ON.
	PeerToPeerAsyncCheckpointFlag = NewBoolFlag("peer-to-peer-async-checkpoint", false)
	// MigrationCheckpointTransferMiBps limits all outgoing post-copy RAM and
	// disk payloads on each source worker. A nonpositive value uses the default.
	MigrationCheckpointTransferMiBps = NewIntFlag("migration-checkpoint-transfer-mibps", 200)
	// MigrationCheckpointTransferBurstKiB is the maximum saved send credit per source worker.
	MigrationCheckpointTransferBurstKiB = NewIntFlag("migration-checkpoint-transfer-burst-kib", 64)
	// MigrationCheckpointTransferDemandReserveKiB leaves saved credit for an arriving demand read.
	MigrationCheckpointTransferDemandReserveKiB = NewIntFlag("migration-checkpoint-transfer-demand-reserve-kib", 0)
	// MigrationCheckpointReceiveMiBps limits all incoming post-copy RAM and
	// disk payload ranges on each target worker. A nonpositive value leaves
	// them unpaced.
	MigrationCheckpointReceiveMiBps = NewIntFlag("migration-checkpoint-receive-mibps", 0)
	// MigrationCheckpointHugepageFetch has a post-copy target fetch a memfile
	// backed by hugepages a page at a time, and each page the background copy
	// reads in one unpaced stream. Off, the target fetches 4 MiB chunks, and
	// the background copy reads them in 256 KiB streams.
	MigrationCheckpointHugepageFetch = NewBoolFlag("migration-checkpoint-hugepage-fetch", false)

	// DeferRootfsExportFlag moves the rootfs diff seal (the reflink, which forces a
	// synchronous host->NVMe writeback) off the pause critical path. On the
	// suspend (pause) path, pause() ejects the cache and stops the sandbox, then
	// reflinks the diff in the background — nothing reads the diff until a later
	// resume. On the in-place checkpoint path, pause() swaps a fresh writable
	// cache in, resumes the VM, seals the frozen old cache in the background and
	// folds it back into the writable cache when done. Export stays synchronous
	// when the flag is off or the provider does not use NBD.
	DeferRootfsExportFlag = NewBoolFlag("defer-rootfs-export", true)

	PersistentVolumesFlag           = NewBoolFlag("can-use-persistent-volumes", env.IsDevelopment())
	SandboxLabelBasedSchedulingFlag = NewBoolFlag("sandbox-label-based-scheduling", false)
	FreePageReportingFlag           = NewBoolFlag("free-page-reporting", false)
	FreezeUserCgroupFlag            = NewBoolFlag("freeze-user-cgroup", env.IsDevelopment())
	// FreezeGuestHierarchyFlag selects which cgroups envd stops before a pause.
	// The original fallback kept the static user/pty list because walking the
	// hierarchy also freezes customer-created cgroups outside that list.
	// FreezeUserCgroupFlag still gates the freeze itself.
	//
	// Evaluated here rather than in envd because envd has no LaunchDarkly, so the mode
	// travels on the /freeze call. That also means it can be ON at pause and OFF at the
	// following resume, which is why the thaw discovers what is frozen instead of
	// recomputing what should have been.
	FreezeGuestHierarchyFlag = NewBoolFlag("freeze-guest-hierarchy", true)

	// FreezeGuestHierarchyMaxCgroupsFlag bounds one hierarchy sweep. A safety guard, not
	// a performance one -- the walk is breadth-bounded along a 2-deep chain, so a normal
	// guest visits tens. It exists for a pathological or hostile hierarchy, the guest
	// being the threat model, and truncation is reported rather than swallowed.
	//
	// Safe to lower; the THAW's bound (in envd) is separate and must never be lowered,
	// because a thaw that truncates below what a freeze covered strands a guest frozen.
	FreezeGuestHierarchyMaxCgroupsFlag = NewIntFlag("freeze-guest-hierarchy-max-cgroups", 512)

	// CollapseEnvdHeapFlag makes the orchestrator ask envd to collapse its own
	// anonymous heap into 2 MiB hugepages just before pause, reducing the number
	// of distinct frames envd faults on resume. LaunchDarkly controlled the
	// initial rollout while the fallback was false. Turning it off skips the
	// collapse without disabling the other reclaim steps.
	CollapseEnvdHeapFlag = NewBoolFlag("collapse-envd-heap", true)

	// CollapseEnvdHeapTimeoutMsFlag bounds the pre-pause POST /collapse call, in
	// milliseconds. Collapsing migrates envd's scattered heap pages into
	// hugepages, which is heavier than the freeze sysfs write, so it gets a
	// larger, independent budget. Collapse is best-effort: a cut-short run still
	// helps, so this can be tuned per rollout without redeploying. The fallback
	// (returned when LD is unavailable or the flag is unset) is the default.
	CollapseEnvdHeapTimeoutMsFlag = NewIntFlag("collapse-envd-heap-timeout-ms", 10000) // 10s in milliseconds

	// FreezeUserCgroupTimeoutMsFlag bounds the pre-pause freeze call that
	// FreezeUserCgroupFlag enables, in milliseconds. The call waits for the workload's
	// cgroups to actually stop, and quiesce latency is the guest's cost, not ours: a
	// cgroup whose tasks are idle confirms in single-digit milliseconds, one in
	// continuous I/O has been measured taking seconds. The default keeps the historical
	// budget; raise it once the freeze metrics show how often it is the binding
	// constraint. envd is told to confirm within a margin of this, so one knob moves
	// both halves.
	//
	// The value bounds pause latency directly: a sandbox that will not quiesce holds the
	// pause for this long before we give up on it. That is the cost being traded against
	// snapshotting a running workload, and it is why raising it wants evidence.
	//
	// Effective ceiling of 10s. The shared sandbox HTTP client caps every request at that,
	// so a larger value here is silently truncated to it while the failure is still
	// recorded against the value set here. Tracked separately; until it is lifted, a value
	// above 10s buys nothing and makes the timeout metric misleading.
	FreezeUserCgroupTimeoutMsFlag = NewIntFlag("freeze-user-cgroup-timeout-ms", 2000) // 2s in milliseconds

	// VolumeFallbackToUnmatchedNodesFlag allows volume operations to fall back to
	// orchestrator nodes that don't advertise the volume's type label when every
	// labeled node fails with a retryable error. This is a transitional flag for
	// the volume-label migration: once every node is labeled, unlabeled nodes will
	// fail 100% of the time, so this should be turned off and removed afterwards.
	VolumeFallbackToUnmatchedNodesFlag = NewBoolFlag("volume-fallback-to-unmatched-nodes", true)

	// SandboxVolumeLabelBasedSchedulingFlag enables filtering orchestrator nodes
	// based on the volume types required by the sandbox. When enabled, labels
	// like "persistent-volume-type=nfs" are added to the required node labels
	// for sandbox placement.
	SandboxVolumeLabelBasedSchedulingFlag = NewBoolFlag("sandbox-volume-label-based-scheduling", false)

	// SandboxListMaxLagMsFlag is how far, in milliseconds, a team's sandbox list
	// may lag the store. With it set, each API replica shares one store read
	// between the team's concurrent list requests and keeps it that long, so at
	// 2000 a team is read at most every 2 s per replica however often it lists,
	// while reads succeed; a failed read is not kept. Target it at a team to
	// bound that team alone. The fallback, zero, keeps every request on its own
	// read, with the same store commands as before.
	SandboxListMaxLagMsFlag = NewIntFlag("sandbox-list-max-lag-ms", 0)

	// SandboxStateSchedulingAPIFlag sends the API's sandbox store calls to
	// scheduling-api instead of its own Redis store. Evaluated per call with
	// team and sandbox contexts, and only when the API has a scheduling-api
	// address. The fallback reads SANDBOX_STATE_SCHEDULING_API.
	SandboxStateSchedulingAPIFlag = NewBoolFlag("sandbox-state-scheduling-api", envBoolOr("SANDBOX_STATE_SCHEDULING_API", false))

	// NodesSchedulingAPIFlag makes the API's admin node routes, except a
	// node's sandbox list, read and change nodes through scheduling-api.
	// Evaluated per request with the cluster context, and only when the API
	// has a scheduling-api address.
	NodesSchedulingAPIFlag = NewBoolFlag("nodes-scheduling-api", false)

	// NodeInfoRefreshIntervalSecondsFlag is how often, in seconds, each API
	// replica asks the local cluster's nodes for their status and metrics
	// between syncs, so a node that stopped accepting sandboxes is seen that
	// much sooner. A sync that runs until the next one is due leaves no time
	// for a refresh. The fallback, zero, leaves the sync as the only refresh.
	NodeInfoRefreshIntervalSecondsFlag = NewIntFlag("node-info-refresh-interval-seconds", 0)

	// UnpaginatedTemplateListCapFlag caps GET /templates at 5000 templates; a
	// team above it gets a 400 pointing at GET /v2/templates. Evaluated per team.
	UnpaginatedTemplateListCapFlag = NewBoolFlag("unpaginated-template-list-cap", true)

	// UnpaginatedSandboxListCapFlag caps GET /sandboxes at 5000 running
	// sandboxes; a team above it gets a 400 pointing at GET /v2/sandboxes.
	// Evaluated per team.
	UnpaginatedSandboxListCapFlag = NewBoolFlag("unpaginated-sandbox-list-cap", true)

	NetworkTransformRulesFlag = NewBoolFlag("network-transform-rules", env.IsDevelopment())
	MaxNetworkRuleDomains     = NewIntFlag("max-network-rule-domains", 10)
	// MaxNetworkRuleHeaderValueLen caps the length of a header value in a
	// network transform rule, before placeholders are resolved. Evaluated per team.
	MaxNetworkRuleHeaderValueLen = NewIntFlag("max-network-rule-header-value-len", 2048)

	BYOPProxyEnabledFlag = NewBoolFlag("byop-proxy-enabled", true)

	// BYOPProxyRouterEnabledFlag lets a sandbox with a customer egress proxy
	// run on a Router network: a start that names one may be placed on a
	// Router, and a network update may name one for a sandbox with a network
	// placement. While it is off, such a start keeps the worker's own network
	// and such an update is refused. Turn it on only once every Router accepts
	// a binding that names a customer egress proxy. Evaluated by the
	// orchestrator alone, per start and per update, with the team and sandbox
	// contexts.
	BYOPProxyRouterEnabledFlag = NewBoolFlag("byop-proxy-router-enabled", false)

	// LocalhostForwardingControlFlag lets a create turn off envd's forwarding of services
	// bound to loopback; while it is off such a create is refused. Turn it on only once
	// every api replica and scheduling-api keep the field in stored sandboxes, or a resume
	// forwards again, and every orchestrator honours it, or a create from a template
	// snapshotted with off cannot turn it back on. Placement sends off only to
	// orchestrators that honour it. Evaluated per team.
	//
	// The service that stores project defaults reads this flag too, separately and
	// with its own deployment_environment and service contexts, while serving several
	// regions. Switch it for everyone, or target it by team only: a rule on any other
	// context can let that service accept a default which a region's api then ignores.
	LocalhostForwardingControlFlag = NewBoolFlag("sandbox-localhost-forwarding-control", false)

	// SandboxFirewallNonDNSUDPFlag selects what the slot firewall does with
	// guest UDP to ports other than 53: "off" leaves it alone, "count" counts
	// it, "drop" counts and drops it. Read at every chain build.
	SandboxFirewallNonDNSUDPFlag = NewStringFlag("sandbox-firewall-non-dns-udp", "off")

	// EgressProxyInterceptTracingFlag turns on connection, request and upstream
	// spans for a sandbox's TLS-intercepted egress. Target the sandbox or team
	// context; the fallback keeps interception at its existing transform span.
	EgressProxyInterceptTracingFlag = NewBoolFlag("egress-proxy-intercept-tracing", false)

	// EgressProxyBufferedCopyFlag makes the egress proxy copy each direction of
	// a passthrough connection through a userspace buffer. Target the sandbox
	// or team context. The fallback leaves the copy eligible for splice. Read
	// once per connection.
	EgressProxyBufferedCopyFlag = NewBoolFlag("egress-proxy-buffered-copy", false)

	// ValkeyShardedExpirationIndexFlag switches sandbox expiration index writes
	// from the single legacy global:expiration sorted set to 64 CRC16-balanced
	// bucket keys. Readers, the healer, and removals always cover both formats
	// so deployments can roll out readers first (flag off) and roll back safely.
	// Reverting the flag changes only new writes. Older binaries miss deadlines
	// until every sharded bucket drains. See the expiration rollback procedure.
	ValkeyShardedExpirationIndexFlag = NewBoolFlag("valkey-sharded-expiration-index", false)

	// ValkeyShardedTeamSlotsFlag spreads a team's sandbox index and reservation
	// keys across 32 CRC16-balanced cluster buckets instead of one {teamID} slot.
	// Target per team with TeamContext; live flips are coordinated per sandbox
	// via its {sandboxID}:slot_mode pin.
	ValkeyShardedTeamSlotsFlag = NewBoolFlag("valkey-sharded-team-slots", false)

	// SandboxIamTokensFlag gates the sandbox IAM workload token configuration
	// (iam.tokens) per team during beta.
	SandboxIamTokensFlag = NewBoolFlag("enable-sandbox-iam-tokens", env.IsDevelopment())

	// SandboxRunAnalyticsEventFlag reports a team's sandbox run to product
	// analytics as one created_instance event sent when the run ends, carrying
	// the run's duration and end action, instead of a created_instance event
	// at the start and a closed_instance event at the end. Read once per
	// start; the run's record keeps the choice, so changing the flag mid-run
	// neither loses nor doubles a report.
	SandboxRunAnalyticsEventFlag = NewBoolFlag("sandbox-run-analytics-event", true)

	// ResizableTemplatesFlag lets a team pass maxCpuCount on a template build.
	// Off, a request carrying the field is refused.
	ResizableTemplatesFlag = NewBoolFlag("resizable-templates", env.IsDevelopment())

	// MemoryShrinkAtResumeFlag lets a team resume a paused sandbox, or create a sandbox from a
	// snapshot template, with a memoryMB below the size the paused sandbox or the snapshot has. The
	// node keeps the larger size if the guest cannot give the memory back in time, and the API
	// records the size the node kept. A new sandbox from a filesystem-only snapshot boots at the
	// size it names, with nothing to give back. Off, such a request is refused as before.
	MemoryShrinkAtResumeFlag = NewBoolFlag("memory-shrink-at-resume", env.IsDevelopment())

	// SandboxDiskResizeFlag lets a team grow the disk of a running sandbox with
	// PUT /sandboxes/{sandboxID}/disk. Off, the route answers 404.
	SandboxDiskResizeFlag = NewBoolFlag("sandbox-disk-resize", false)

	// ResizableTemplateDefaultMaxCpuFlag is the max CPU count applied to a
	// team's builds that omit maxCpuCount while ResizableTemplatesFlag is on;
	// 0 applies no default.
	ResizableTemplateDefaultMaxCpuFlag = NewIntFlag("resizable-template-default-max-cpu", 0)

	// TemplateMemoryHotplugMaxRatioFlag caps a template build's memory hotplug region
	// (maxMemoryMB - memoryMB) at this many times its boot RAM (memoryMB); 0 is no cap.
	// The template-manager evaluates it per build with the template and team contexts.
	// The default 3 matches the guest's auto-movable ratio (301%), within which every
	// plugged block is onlined movable and so stays unpluggable. It applies only when a
	// template is built: resumes, cold boots and reboots of templates built under a
	// looser cap keep working if it is lowered later.
	TemplateMemoryHotplugMaxRatioFlag = NewIntFlag("template-memory-hotplug-max-ratio", 3)

	// CustomerSecretsFlag gates the customer-facing secret management routes
	// per project during rollout. It falls back to off, so a deployment that
	// cannot reach LaunchDarkly keeps the routes dark.
	CustomerSecretsFlag = NewBoolFlag("customer-secrets", false)

	DisableLegacyTeamMutationsFlag = NewBoolFlag("disable-legacy-team-mutations", false)

	// V4HeaderForUncompressedFlag forces the V4 header layout on uncompressed
	// uploads. Independent of compress-config: it changes the header format,
	// not whether data is compressed.
	V4HeaderForUncompressedFlag = NewBoolFlag("v4-header-for-uncompressed", false)

	// HeaderV5WriteFlag makes Pause emit V5 headers. When enabled it also
	// supersedes V4HeaderForUncompressedFlag for uncompressed uploads.
	HeaderV5WriteFlag = NewBoolFlag("header-v5-write", false)

	// SnapshotCacheAncestorStorageFallbackFlag lets a snapshot upload resolve an
	// ancestor whose upload future fired successfully but whose template-cache
	// entry is gone, instead of failing the upload. An entry the child already
	// carries is kept; otherwise it is healed from the ancestor's stored header
	// without LoadHeader's backfill, so the child gets the ancestor's entry only
	// as that header carries it, or the empty entry a header older than the
	// Builds map always gets. Evaluated at each wait that reaches that case.
	// It changes bytes written into headers that reach storage, and turning it
	// off does not rewrite headers written while it was on.
	SnapshotCacheAncestorStorageFallbackFlag = NewBoolFlag("snapshot-cache-ancestor-storage-fallback", true)

	// SnapshotCacheReleaseSupersededFlag lets the template cache delete a pause
	// layer as soon as a later pause on the node has superseded it, nothing
	// holds a pin on it and its devices have resolved, instead of keeping it
	// to its TTL. It acts only together with
	// SnapshotCacheAncestorStorageFallbackFlag: a released ancestor's upload
	// future outlives its entry, and without the fallback a descendant's upload
	// fails on it. Supersession and pins are recorded whatever the flag says;
	// it is read wherever the release would act, so a flip takes effect at each
	// entry's next pin return, supersession or fetch completion. Turning it off
	// stops further releases and restores nothing already released.
	SnapshotCacheReleaseSupersededFlag = NewBoolFlag("snapshot-cache-release-superseded", true)

	// ResumeOriginNodeRemapFlag enables repointing a snapshot's origin_node_id to
	// the fallback node a resume timed out on. The node's local cache is warming
	// from the in-progress snapshot pull, so pinning the retry to it avoids
	// re-pulling the snapshot onto yet another node.
	ResumeOriginNodeRemapFlag = NewBoolFlag("resume-origin-node-remap", false)

	// BuildEnsureFreeDiskSpace grows the rootfs after build steps and before finalize.
	BuildEnsureFreeDiskSpace = NewBoolFlag("build-ensure-free-disk-space", false)

	// BuildLayerMemfileDedupFlag gates the 4 KiB memfile dedup of a build layer whose
	// guest profile asks for it, whatever memfile-diff-dedup's "enabled" says.
	BuildLayerMemfileDedupFlag = NewBoolFlag("build-layer-memfile-dedup", true)
)

// envdTimeoutFallbackMs reads ENVD_TIMEOUT (Go duration string, e.g. "10s")
// and returns milliseconds. Falls back to 10 000 ms when unset or unparseable.
func envdTimeoutFallbackMs() int {
	raw := os.Getenv("ENVD_TIMEOUT")
	if raw == "" {
		return 10_000
	}

	d, err := time.ParseDuration(raw)
	if err != nil {
		return 10_000
	}

	return int(d.Milliseconds())
}

type IntFlag struct {
	name     string
	fallback int
}

func (f IntFlag) Key() string {
	return f.name
}

func (f IntFlag) String() string {
	return f.name
}

func (f IntFlag) Fallback() int {
	return f.fallback
}

// NetworkSlotPoolFlags keeps per-node fallbacks out of the process-wide offline store.
func NetworkSlotPoolFlags(newSlots, reusedSlots int) (IntFlag, IntFlag) {
	return IntFlag{name: "network-new-slots-pool-size", fallback: newSlots},
		IntFlag{name: "network-reused-slots-pool-size", fallback: reusedSlots}
}

func NewIntFlag(name string, fallback int) IntFlag {
	flag := IntFlag{name: name, fallback: fallback}
	builder := launchDarklyOfflineStore.Flag(flag.name).ValueForAll(ldvalue.Int(fallback))
	launchDarklyOfflineStore.Update(builder)

	return flag
}

var (
	// EgressRetirementTimeoutMsFlag sets the wait for retiring egress connections
	// at network release. Callers accept positive milliseconds that fit in a
	// time.Duration, otherwise using the one-minute fallback. Updates affect
	// future retirements.
	EgressRetirementTimeoutMsFlag = NewIntFlag("egress-retirement-timeout-ms", 60000)

	// RemoteClusterInstancesPerConnectionFlag caps how many of a remote
	// cluster's instances the api places on one shared gRPC connection to the
	// cluster's edge; the pool opens another connection once every connection
	// is full. An AWS ALB serves at most 128 concurrent streams per HTTP/2
	// connection and a sync round calls every instance at once, so the
	// fallback keeps half of each connection's streams for sandbox calls.
	// Evaluated against the cluster's context as each instance joins; values
	// below one count as one.
	RemoteClusterInstancesPerConnectionFlag = NewIntFlag("remote-cluster-instances-per-connection", 64)

	// RemoteClusterMinConnectionsFlag is the fewest shared gRPC connections the
	// api keeps to a remote cluster's edge, however few instances it has.
	// Evaluated against the cluster's context as each instance joins; values
	// below one count as one.
	RemoteClusterMinConnectionsFlag = NewIntFlag("remote-cluster-min-connections", 4)

	// MaxSandboxesPerNode caps the sandboxes running or starting on one
	// orchestrator node. The fallback reads MAX_SANDBOXES_PER_NODE so a
	// deployment without LaunchDarkly can set it.
	MaxSandboxesPerNode      = NewIntFlag("max-sandboxes-per-node", envIntOr("MAX_SANDBOXES_PER_NODE", 200))
	APIIdempotencyRoutes     = NewJSONFlag("api-idempotency-routes", ldvalue.Null())
	APIIdempotencyTTLSeconds = NewIntFlag("api-idempotency-ttl-seconds", 86400)
	// The LD keys keep the legacy "gcloud-" prefix, but the limits apply to uploads on all storage providers.
	StorageConcurrentUploadLimit  = NewIntFlag("gcloud-concurrent-upload-limit", 8)
	StorageMaxUploadTasks         = NewIntFlag("gcloud-max-tasks", 16)
	ClickhouseBatcherMaxBatchSize = NewIntFlag("clickhouse-batcher-max-batch-size", 1000)
	ClickhouseBatcherMaxDelay     = NewIntFlag("clickhouse-batcher-max-delay", 1000) // 1s in milliseconds
	ClickhouseBatcherQueueSize    = NewIntFlag("clickhouse-batcher-queue-size", 1000)
	BestOfKSampleSize             = NewIntFlag("best-of-k-sample-size", 3)                           // Default K=3
	BestOfKMaxOvercommit          = NewIntFlag("best-of-k-max-overcommit", 400)                      // Default R=4 (stored as percentage, max over-commit ratio)
	BestOfKAlpha                  = NewIntFlag("best-of-k-alpha", 50)                                // Default Alpha=0.5 (stored as percentage for int flag, current usage weight)
	PlacementHugepageLimitPercent = NewIntFlag("placement-hugepage-limit-percent", 0)                // Share of a node's hugepage pool ceiling placement may commit (of its memory outside the pool, for a sandbox without hugepages); 0 disables the check
	PlacementMemoryMaxOvercommit  = NewIntFlag("placement-memory-max-overcommit", 0)                 // Template RAM of a node's sandboxes as a percentage of its base hugepage pool (its total memory, for a sandbox without hugepages), past which placement refuses; 0 disables the check
	EnvdInitTimeoutMilliseconds   = NewIntFlag("envd-init-request-timeout-milliseconds", 50)         // Timeout for envd init request in milliseconds
	EnvdTimeoutMilliseconds       = NewIntFlag("envd-timeout-milliseconds", envdTimeoutFallbackMs()) // Timeout for waiting for envd on resume; falls back to ENVD_TIMEOUT env var (default 10s)
	// MemoryResizeWaitMilliseconds bounds how long a start that changes a sandbox's plugged memory waits
	// for Firecracker to report it plugged and for envd to report the new memory in use, before it
	// returns anyway and confirmation goes on in the background. Starts that keep their size never wait.
	// Default 1500: a 2 GiB plug and envd's limit took under 0.1 s on a dev guest, and a plug scales
	// with its size, so this covers plugs of tens of GiB while capping what a slow guest adds to a start.
	MemoryResizeWaitMilliseconds = NewIntFlag("memory-resize-wait-milliseconds", 1500)
	// MemoryShrinkWaitMilliseconds bounds how long a memory resume that asked for less memory than its
	// snapshot had waits for the guest to unplug the difference; whatever is still plugged then stays.
	// 0 makes the node ignore a request to shrink, as a node that predates it does: the start runs at
	// the size the sandbox paused with, and the caller records that size. It is the node's kill switch.
	MemoryShrinkWaitMilliseconds = NewIntFlag("memory-shrink-wait-milliseconds", memoryShrinkWaitFallbackMs())
	// MemoryShrinkMarginMB is the memory, in MiB, a shrink leaves free in the guest above what its
	// processes use and what envd's limit holds back.
	MemoryShrinkMarginMB = NewIntFlag("memory-shrink-margin-mb", 256)
	// MemoryResizePollMilliseconds is how often, within that wait, a start that changes a sandbox's
	// plugged memory asks Firecracker whether the plugged size has reached the requested one. The wait
	// is the whole budget before confirmation moves to the background; this is the pace inside it, so
	// a plug that lands between polls costs the start up to one interval. The orchestrator keeps it
	// within 1-100 ms and reads 0 or less as the default. Default 5: dev-cluster plugs took 41-67 ms
	// and at a 20 ms poll bunched at two or three polls. The background stage keeps its own backoff.
	MemoryResizePollMilliseconds = NewIntFlag("memory-resize-poll-milliseconds", 5)
	// SandboxMigrationOperationBudgetSeconds bounds how long a sandbox migration may run, fixed per migration at acceptance.
	SandboxMigrationOperationBudgetSeconds = NewIntFlag("sandbox-migration-operation-budget-seconds", 900)
	// SandboxMigrationTerminationBudgetSeconds is how long the API's hold on a migrating sandbox outlives the operation deadline, fixed per migration at acceptance.
	// The migration manager runs a termination for 30 minutes from its first call, which can start up to a grace after the operation deadline,
	// so the hold keeps ten minutes of slack past it. A termination read after the hold lapsed is consumed by the poller without the hold.
	SandboxMigrationTerminationBudgetSeconds = NewIntFlag("sandbox-migration-termination-budget-seconds", 2400)
	// EnvdInitConnectTimeoutMilliseconds bounds each connect of the held envd init
	// request. Read with EnvdInitHeldRequestFlag; a value below 1000 is raised to it, and
	// a value at or below zero reads as the fallback.
	EnvdInitConnectTimeoutMilliseconds = NewIntFlag("envd-init-connect-timeout-milliseconds", 5000)
	// GuestSyncTimeoutMs overrides the mandatory pre-pause guest-sync deadline
	// for filesystem-only snapshots, in milliseconds. 0 (default) derives the
	// timeout from guest RAM; a positive value pins it.
	GuestSyncTimeoutMs = NewIntFlag("guest-sync-timeout-milliseconds", 0)
	// PauseAdmissionGraceMs gates the pause/checkpoint snapshot-admission
	// pre-flight, in milliseconds. Negative (default) disables the pre-flight;
	// 0 probes the parent header's readiness without waiting; a positive value
	// waits up to that long before refusing retryably.
	PauseAdmissionGraceMs = NewIntFlag("pause-admission-grace-milliseconds", -1)
	// PauseEnvdHealthTimeoutMs gates the envd health probe every snapshot runs
	// before anything destructive, in milliseconds. 0 or less (default -1)
	// disables the probe: an HTTP request cannot complete inside a zero
	// deadline, so unlike PauseAdmissionGraceMs zero is not an instant probe.
	// A positive value probes envd's /health with that timeout, capped at the
	// sandbox HTTP client's 10s limit. When envd does not answer, a memory
	// pause proceeds and the snapshot is recorded as taken over an
	// unresponsive agent, unless the caller requires a healthy guest, in
	// which case it is refused retryably with an ENVD_UNRESPONSIVE detail;
	// filesystem-only captures and checkpoints (forks, snapshot templates)
	// are always refused that way, since a filesystem-only capture needs the
	// agent to freeze the rootfs and a fork of a hung agent is born dead. A
	// rollout brake: once production confirms the refusal rate matches the
	// dead-guest rate, the timeout becomes a constant and the flag is
	// retired.
	PauseEnvdHealthTimeoutMs = NewIntFlag("pause-envd-health-timeout-milliseconds", -1)
	// PauseAdmissionDiskHeadroomMiB makes a node refuse a pause, retryably and
	// before anything destructive, when the filesystem holding its build
	// directory cannot take the snapshot's capture (guest memory plus the
	// rootfs cache plus a snapfile allowance, twice that when template storage
	// is a directory on the same filesystem, counting captures already admitted
	// and not yet on disk) and still keep this many MiB free. Negative, the
	// default, turns the check off; the fallback reads
	// PAUSE_ADMISSION_DISK_HEADROOM_MIB so a deployment without LaunchDarkly can
	// turn it on, as E2B Embed does.
	PauseAdmissionDiskHeadroomMiB = NewIntFlag("pause-admission-disk-headroom-mib", envIntOr("PAUSE_ADMISSION_DISK_HEADROOM_MIB", -1))
	// OrchestratorGOGCPercentFlag sets the orchestrator's Go GC percent. 10 to
	// 100 is written with debug.SetGCPercent. -1 (default) and any other
	// value, 0 included, keep the percent read when the controller was built:
	// nothing is written unless an applied value has to be undone.
	OrchestratorGOGCPercentFlag = NewIntFlag("orchestrator-gogc-percent", -1)
	// PauseRefusalRestoreFlag gates the API-side restore of a retryably
	// refused pause: record kept, routing re-registered, state back to
	// Running. Off (default), a busy-node refusal still ends today's way — the
	// record is removed, the live sandbox is reaped as an orphan shortly
	// after, and the pause endpoint answers today's generic error rather than
	// a 503 whose retry could not succeed. A refusal the node types as a
	// checkpoint in flight restores whatever the flag says: the node has
	// proven the sandbox alive and the refusal ends with the checkpoint. The fallback reads
	// PAUSE_REFUSAL_RESTORE so a deployment without LaunchDarkly can turn it on.
	PauseRefusalRestoreFlag = NewBoolFlag("pause-refusal-restore", envBoolOr("PAUSE_REFUSAL_RESTORE", false))
	// CreateMemoryRefusalFlag changes what a create answers when the hugepage
	// pool cannot back its guest memory. On, while a sandbox on the node is
	// still tearing down, the create is refused with ResourceExhausted, so
	// placement retries the node once the pages are back; with nothing tearing
	// down it fails at once and says why. Off (default), such a create fails
	// as an internal error and placement excludes the node, which on a
	// one-node deployment turns a create sent right after a kill into a
	// failure. The fallback reads CREATE_MEMORY_REFUSAL so a deployment
	// without LaunchDarkly can turn it on.
	CreateMemoryRefusalFlag = NewBoolFlag("create-memory-refusal", envBoolOr("CREATE_MEMORY_REFUSAL", false))
	// CreateHugePageAdmissionFlag refuses a hugepage create or resume before
	// it starts when the node cannot allocate the guest's memory in hugepages,
	// less what the starts already admitted may still take. Off (default), the
	// start goes ahead, and a guest that cannot fault in its pages fails its
	// start or crashes a neighbour mid-run. The fallback reads
	// CREATE_HUGEPAGE_ADMISSION so a deployment without LaunchDarkly can turn
	// it on.
	CreateHugePageAdmissionFlag   = NewBoolFlag("create-hugepage-admission", envBoolOr("CREATE_HUGEPAGE_ADMISSION", false))
	MaxCacheWriterConcurrencyFlag = NewIntFlag("max-cache-writer-concurrency", 10)

	// BuildCacheMaxUsagePercentage the maximum percentage of the cache disk storage
	// that can be used before the cache starts evicting items.
	BuildCacheMaxUsagePercentage = NewIntFlag("build-cache-max-usage-percentage", 85)
	BuildProvisionVersion        = NewIntFlag("build-provision-version", 0)

	// BuildEnvdMemoryProtection, when enabled at build time, renders a fixed
	// memory.min/memory.low request for envd, the same on every template, and
	// installs a system.slice drop-in requesting the same, so the kernel grants
	// envd's protection instead of prorating it to nothing. Evaluated once per
	// build with the template and team contexts. When on, the request it
	// renders enters the base-layer cache key of every build that renders the
	// rootfs files, so such a build never reuses a layer built off, and off
	// keeps the key those layers are already stored under wherever
	// BuildProvisionVersion is set explicitly (a build from another template
	// inherits its parent's layer and files, whatever its own flag). Where that
	// flag is at its fallback the provision version is a hash of the baked
	// files, which the drop-in template changes once, so those deployments
	// rebuild their base layers on landing whatever this flag says.
	// Disabled by default: the unit keeps the request it carries today.
	BuildEnvdMemoryProtection = NewBoolFlag("build-envd-memory-protection", false)

	// BuildExt4InlineData keeps the ext4 inline_data feature on the rootfs, which
	// stores the contents of very small files inside their inodes. Evaluated once
	// per build with the template and team contexts, at mkfs time, so it governs
	// only rootfs images built after a change. Off enters the base-layer cache key
	// of every build that creates its own rootfs, so such a build never reuses a
	// layer made with inline_data; on keeps the key existing layers are stored
	// under. Enabled by default: the rootfs keeps the feature set it has today.
	BuildExt4InlineData = NewBoolFlag("build-ext4-inline-data", true)

	// BuildExt4OnlineResize makes the rootfs without the ext4 sparse_super2
	// feature, so that the disk of a sandbox started from it can grow while it
	// runs. Evaluated and keyed like BuildExt4InlineData, but on is what enters
	// the base-layer cache key. Disabled by default.
	BuildExt4OnlineResize = NewBoolFlag("build-ext4-online-resize", false)

	// SandboxDiskGrowthFlag lets the root disk of a sandbox grow, while it runs or
	// before a boot, and lets a start finish a grow that was cut short. Read at
	// each of them. Disabled by default.
	SandboxDiskGrowthFlag = NewBoolFlag("sandbox-disk-growth", false)

	// NBDConnectionsPerDevice the number of NBD socket connections per device
	NBDConnectionsPerDevice = NewIntFlag("nbd-connections-per-device", 1)

	// NBDAttachViaIoctlFlag attaches sandbox rootfs devices through the NBD
	// driver's ioctl interface instead of netlink. The netlink interface runs
	// every attach and detach on a node under one kernel-wide lock, so starts
	// queue behind each other; the ioctl interface locks per device, at the
	// cost of one parked OS thread per attached device. That thread waits in
	// the driver interruptibly, so anything that stops or traps the process
	// (a ptrace attach such as strace, gdb or dlv, SIGSTOP, a cgroup freeze)
	// ends every ioctl session on the node and fails the guests' rootfs I/O;
	// netlink devices have no parked thread and only pause. Never trace,
	// stop or freeze an orchestrator that runs with this flag on. Read once
	// per attach; a device detaches through the interface that attached it.
	// Disabled by default.
	NBDAttachViaIoctlFlag = NewBoolFlag("nbd-attach-via-ioctl", false)

	// GuestDiskFlushFlag offers the guest a flush on its root disk (Firecracker's
	// Writeback cache type), so a guest's fsync waits until the host's disk cache
	// holds the data and fails when it could not be stored, as on a full cache
	// volume. Off, the guest's fsync ends at the host's page cache, and data the
	// host could not store fails only when it is read or the sandbox is paused.
	// Read at every cold boot but a guest's own reset, once per template build, and
	// kept by the snapshots of that boot: only a guest cold booted with it on has
	// it, and its snapshots record so (metadata disk_writeback). Disabled by
	// default: each flush the guest issues then costs a round trip to the disk cache.
	GuestDiskFlushFlag = NewBoolFlag("guest-disk-flush", false)

	// NBDAsyncWriteZeroesFlag, when enabled, handles NBD WRITE_ZEROES/TRIM
	// commands in a goroutine instead of inline on the dispatch read loop.
	// Inline handling can stall the read loop via head-of-line blocking on the
	// shared write lock (when a reply writer is blocked on a full socket send
	// buffer), which makes the kernel time out the NBD connection and surfaces
	// as guest I/O errors.
	NBDAsyncWriteZeroesFlag = NewBoolFlag("nbd-async-write-zeroes", true)

	// MemoryPrefetchMaxFetchWorkers is the maximum number of parallel fetch workers per sandbox for memory prefetching.
	// Fetching is I/O bound so we can have more parallelism.
	MemoryPrefetchMaxFetchWorkers = NewIntFlag("memory-prefetch-max-fetch-workers", 16)

	// MemoryPrefetchMaxCopyWorkers is the maximum number of parallel copy workers per sandbox for memory prefetching.
	// Copy uses uffd syscalls, so we limit parallelism to avoid overwhelming the system.
	MemoryPrefetchMaxCopyWorkers = NewIntFlag("memory-prefetch-max-copy-workers", 8)

	// MemoryPrefetchMaxBuffers is the number of buffers one prefetch run reuses
	// for reads it has to copy. 0 or less means none: each copied read
	// allocates its own buffer and no fetch worker waits for one.
	MemoryPrefetchMaxBuffers = NewIntFlag("memory-prefetch-max-buffers", 0)

	// MemoryPrefetchCoalesceMaxMB caps how many contiguous prefetch blocks are
	// merged into a single source.Slice fetch (in MiB of extent size). 0
	// disables coalescing: every block is fetched individually, matching
	// today's behavior. The copy phase is unaffected either way — it always
	// installs one page at a time, because Userfaultfd.Prefault installs a
	// single page per call.
	MemoryPrefetchCoalesceMaxMB = NewIntFlag("memory-prefetch-coalesce-max-mb", 0)

	// ResumePrefetchSourceFlag selects which trace the resume prefetcher
	// replays outside post-copy migration restores:
	//   "init"     — only the build-time / harvested read-hot init trace
	//                (meta.Prefetch.Memory), prefaulted. Preserves today's
	//                behavior, so this is the default and a no-op-equivalent.
	//   "last-cycle" — only the sandbox's own pause diff (the pages the last
	//                resume→pause cycle wrote), derived from the memfile header
	//                and replayed fetch-only.
	//   "both"     — init first (prefaulted), then last-cycle (fetch-only) behind
	//                a barrier, so the large last-cycle fetch stays off the
	//                resume-critical path.
	//   "off"      — no prefetch on these restores.
	// Unknown values fall back to "init".
	ResumePrefetchSourceFlag = NewStringFlag("resume-prefetch-source", "init")

	// ResumeLastCyclePrefetchMaxMiBFlag caps how much of the last-cycle diff a single
	// ordinary resume prefetches, in MiB. Negative values (default -1) are
	// uncapped. A non-negative N keeps the first N MiB of blocks in offset order
	// and leaves the rest to demand-fault, limiting speculative reads from the
	// shared object-store pool.
	ResumeLastCyclePrefetchMaxMiBFlag = NewIntFlag("resume-last-cycle-prefetch-max-mib", -1)

	// MigrationCheckpointPrefetchMaxMiBFlag caps fetch-only prefetch of changed
	// checkpoint pages per post-copy migration restore. Positive values keep the
	// first N MiB of blocks in offset order. Zero and negative values select init
	// prefetch alone. The fallback is 250 MiB.
	MigrationCheckpointPrefetchMaxMiBFlag = NewIntFlag("migration-checkpoint-prefetch-max-mib", 250)

	// PauseResumePrefetchHarvestFlag makes the orchestrator, after a pause
	// snapshot or an in-place checkpoint is durable, run a throwaway warm resume
	// of the just-written artifact (driven by envd /init, workload frozen, egress
	// denied) to record the resume page-fault trace and turn it into a prefetch
	// mapping. The in-place checkpoint has no resume of its own to trace, so
	// this is the only way a template it produces gets an init mapping. The
	// code fallback is off, but the flag already serves true in every
	// production environment, so wherever in-place-checkpoint is on the
	// checkpoint harvest runs too: this flag gates both producers at once and
	// turning it off also stops the pause harvest. To stop only the checkpoint
	// harvest, turn in-place-checkpoint off (read per checkpoint; a resume-fresh
	// checkpoint records its own mapping and runs no throwaway). The harvest is
	// best-effort and never affects the pause or checkpoint result.
	PauseResumePrefetchHarvestFlag = NewBoolFlag("pause-resume-prefetch-harvest", false)

	// PauseResumePrefetchConsumeFlag controls whether a harvested mapping is
	// persisted into the pause artifact metadata (and therefore replayed on the
	// customer's next resume). When off, the harvest still runs and emits its
	// trace-size metrics but does NOT write the mapping, so resumes are
	// unaffected — letting us validate harvest behaviour with no customer-visible
	// change before enabling prefetch on resume. Off by default.
	PauseResumePrefetchConsumeFlag = NewBoolFlag("pause-resume-prefetch-consume", false)

	// PauseResumePrefetchHarvestTimeoutMsFlag bounds the throwaway harvest resume
	// (slot-hold cap), in milliseconds. The harvest is best-effort: a cut-short
	// run is discarded (the build is simply re-harvested on its next pause), so
	// erring short is cheap. A normal warm harvest completes in a few seconds; the
	// default leaves headroom for a large warm resume to fully drain while keeping
	// the worst-case slot hold modest. Tunable per rollout via LD; the fallback
	// (returned when LD is unavailable or the flag is unset) is the default.
	PauseResumePrefetchHarvestTimeoutMsFlag = NewIntFlag("pause-resume-prefetch-harvest-timeout-ms", 15000) // 15s

	// TCPFirewallMaxConnectionsPerSandbox is the maximum number of concurrent TCP firewall
	// connections allowed per sandbox. Negative means no limit.
	TCPFirewallMaxConnectionsPerSandbox = NewIntFlag("tcpfirewall-max-connections-per-sandbox", -1)

	// SandboxMaxIncomingConnections is the maximum number of concurrent HTTP proxy
	// connections allowed per sandbox. Negative means no limit.
	SandboxMaxIncomingConnections = NewIntFlag("sandbox-max-incoming-connections", -1)

	// BuildBaseRootfsSizeLimitMB is the maximum size of the base rootfs filesystem created from the OCI image, in MB.
	BuildBaseRootfsSizeLimitMB = NewIntFlag("build-base-rootfs-size-limit-mb", 25000)

	// BaseImageLayerDownloadResumeFlag controls whether base image pulls resume
	// interrupted layer downloads. The Docker Hub mirror reads it at startup.
	BaseImageLayerDownloadResumeFlag = NewBoolFlag("base-image-layer-download-resume", true)

	// ClientProxyResumeParkingBudgetMs gates the retries of one resume
	// flight, counted from its first retryable failure and read when the
	// flight is created: no retry starts past it, an attempt under way keeps
	// its ceiling while a caller waits, and is cut at the budget's end once
	// every caller has left.
	ClientProxyResumeParkingBudgetMs = NewIntFlag("client-proxy-resume-parking-budget-ms", 15000)

	// ClientProxyResumeParkingLotSize caps the requests one client-proxy
	// process keeps waiting on retried resumes, read by each request at its
	// park transition; the rest are shed with a 503.
	ClientProxyResumeParkingLotSize = NewIntFlag("client-proxy-resume-parking-lot-size", 512)

	// MinAutoResumeTimeoutSeconds is the minimum auto-resume timeout in seconds.
	// This prevents thrashing from very short timeouts.
	MinAutoResumeTimeoutSeconds = NewIntFlag("minimum-autoresume-timeout", 300)

	// BuildReservedDiskSpaceMB is the amount of disk space in MB reserved for root on the guest filesystem.
	// Reserved blocks are only usable by root (uid 0), protecting the guest OS from disk-full conditions.
	BuildReservedDiskSpaceMB = NewIntFlag("build-reserved-disk-space-mb", 256)

	// BuildBootDiagnosticsFlag inspects the rootfs before each build cold boot and annotates
	// an envd timeout with what it found. Off means no inspection.
	BuildBootDiagnosticsFlag = NewBoolFlag("build-boot-diagnostics", false)

	// MaxStartingInstancesPerNode limits concurrent sandbox start/resume operations on a single orchestrator node.
	// Must be > 0. The fallback reads MAX_STARTING_INSTANCES_PER_NODE so a
	// deployment without LaunchDarkly can set it.
	MaxStartingInstancesPerNode = NewIntFlag("max-starting-instances-per-node", envIntOr("MAX_STARTING_INSTANCES_PER_NODE", 3))

	// MaxConcurrentEvictions caps the number of sandbox evictions that can run
	// in parallel per API instance. Excess items remain expired in the store
	// and are picked up by the next eviction tick. Must be > 0; non-positive
	// values are ignored at refresh time.
	MaxConcurrentEvictions = NewIntFlag("max-concurrent-evictions", 256)

	// AutoPauseOverstayBudgetMs is how long the evictor keeps retrying a memory
	// snapshot for an expired auto-pause sandbox the node refuses, counted from
	// the first refusal of the current episode, before it requests a
	// filesystem-only snapshot instead (no memory parent, so it cannot be
	// refused for one). Same sign convention as PauseAdmissionGraceMs:
	// negative = never degrade (retry for as long as the node refuses), 0 = no
	// retries (degrade at the first refusal), positive = the budget. Only ever
	// consulted on a busy-node refusal, which reaches the evictor only with
	// PauseRefusalRestoreFlag on; a checkpoint-in-flight refusal reaches it
	// regardless but never degrades and does not charge this budget.
	AutoPauseOverstayBudgetMs = NewIntFlag("auto-pause-overstay-budget-milliseconds", 120000)

	// AutoPauseEnvdGraceMs is how long the evictor honours the guest agent's
	// refusal of an expired auto-pause, from the first envd refusal of its
	// current episode, before retrying the memory pause once without the
	// probe. Sign convention as AutoPauseOverstayBudgetMs: negative never,
	// 0 at the first refusal, positive the grace. Inert until
	// PauseEnvdHealthTimeoutMs is on. A rollout brake like that flag: once
	// production shows how long a guest takes to recover, the grace becomes
	// a constant and the flag is retired with it.
	AutoPauseEnvdGraceMs = NewIntFlag("auto-pause-envd-grace-milliseconds", 120000)

	// AutoPauseFilesystemOnlyEnvdKillMs is how long envd may refuse an
	// expired filesystem-only auto-pause before the evictor kills the sandbox.
	// Checked only after AutoPauseEnvdGraceMs. Negative never kills.
	AutoPauseFilesystemOnlyEnvdKillMs = NewIntFlag("auto-pause-filesystem-only-envd-kill-milliseconds", 600000)

	// AutoPauseDiskWritesLostKillMs is how long past its end time a sandbox may
	// run because its node could not store every write of its disk and refuses to
	// capture it. A timeout sweep refused after that kills the sandbox, which is
	// the only copy of its disk. The sweeps are at most four hours apart, so the
	// kill can come that much later, and one that finds the node busy or
	// checkpointing the sandbox leaves it to the next. Negative never kills. The
	// default leaves an operator a weekend to act on the alert.
	AutoPauseDiskWritesLostKillMs = NewIntFlag("auto-pause-disk-writes-lost-kill-milliseconds", 72*60*60*1000)

	// NodeLocalParentFoldGraceMs is how long a node refuses, retryably, the
	// snapshots of a sandbox whose node-local parent fold makes no progress,
	// before it treats the sandbox as one it can never persist: a pause then
	// kills it. The grace runs from the first refusal of an episode of
	// retries, each arriving within 30 s of the previous refusal, in which
	// the fold ran and copied nothing. A node short of disk for the fold and
	// a wait for another snapshot's fold do not count. Sign
	// convention as AutoPauseOverstayBudgetMs: negative never, 0 at the first
	// refusal, positive the grace.
	NodeLocalParentFoldGraceMs = NewIntFlag("node-local-parent-fold-grace-milliseconds", 600000)

	// MaxConcurrentSnapshotUpserts limits concurrent UpsertSnapshot calls (pause + snapshot template paths).
	// 0 or negative disables throttling (unlimited concurrency).
	MaxConcurrentSnapshotUpserts = NewIntFlag("max-concurrent-snapshot-upserts", 0)
	// MaxConcurrentSandboxListQueries limits how many sandbox list pages run their paused snapshot queries at once.
	// A page holds its slot across its GetSnapshotsWithCursor calls, which run one after another.
	// 0 or negative disables throttling (unlimited concurrency).
	MaxConcurrentSandboxListQueries = NewIntFlag("max-concurrent-sandbox-list-queries", 0)

	// PausedSandboxListBatchLimit caps the rows each GetSnapshotsWithCursor call of a GET /v2/sandboxes
	// paused page asks for, or the rows the page still misses when more. A capped page that does not
	// fill within its calls ends early and the next page continues after the last row read.
	// 0 or negative leaves the calls uncapped. Evaluated per team.
	PausedSandboxListBatchLimit = NewIntFlag("paused-sandbox-list-batch-limit", 0)

	// DBMaxConnLifetimeSeconds overrides pgxpool MaxConnLifetime when positive.
	// 0 or negative keeps pgxpool's default (1h, or the value in the DSN).
	DBMaxConnLifetimeSeconds = NewIntFlag("db-max-conn-lifetime-seconds", 0)
	// DBMaxConnLifetimeJitterSeconds overrides pgxpool MaxConnLifetimeJitter when positive.
	// 0 or negative keeps pgxpool's default (0, or the value in the DSN).
	DBMaxConnLifetimeJitterSeconds = NewIntFlag("db-max-conn-lifetime-jitter-seconds", 0)

	// MaxConcurrentSnapshotBuildQueries limits concurrent snapshot deletion DB queries.
	// 0 or negative disables throttling (unlimited concurrency).
	MaxConcurrentSnapshotBuildQueries = NewIntFlag("max-concurrent-snapshot-build-queries", 0)

	MinChunkerReadSizeKB = NewIntFlag("min-chunker-read-size-kb", 16)

	// MaxParallelBuildReadSegments limits concurrent backing reads within one fragmented build read.
	// 1 or lower keeps the existing serial path.
	MaxParallelBuildReadSegments = NewIntFlag("max-parallel-build-read-segments", 1)
)

// RootfsReadAheadFlag configures read-ahead for sandboxes reading their rootfs
// cold and in order, as one JSON object:
//
//	{"chunks": 8, "streams": 16, "nodeMaxInflight": 32}
//
// chunks is how many chunks a sequential cold reader of a rootfs build file
// keeps fetching ahead of itself. A reader counts as sequential once it misses
// two chunks in a row, or misses a chunk inside or at the edge of what was read
// ahead for it. 0 or negative turns read-ahead off; above 64 is treated as 64.
//
// streams is how many sequential readers of one rootfs build file are followed
// at once, for example several sandboxes started from the same template. A cold
// read that continues none of them takes over the slot used least recently, so
// with more readers than slots they keep taking each other's slots and none
// gets read-ahead. The file may have chunks fetches in flight per slot. Below 1
// is treated as 1, above 32 as 32.
//
// nodeMaxInflight caps the read-ahead fetches running at once across all files
// on the orchestrator. A chunk that finds the cap full is not fetched ahead
// then; the reader's next cold read tries it again, or the reader fetches it on
// demand. 0 or negative allows none.
//
// A missing or non-numeric field takes its default (chunks 0, streams 4,
// nodeMaxInflight 32), so an unset or malformed value leaves read-ahead off.
// Evaluated on every cold rootfs read, so a change applies without a restart.
var RootfsReadAheadFlag = NewJSONFlag("rootfs-read-ahead", ldvalue.Null())

// Defaults of RootfsReadAheadFlag's fields.
const (
	RootfsReadAheadDefaultChunks          = 0
	RootfsReadAheadDefaultStreams         = 4
	RootfsReadAheadDefaultNodeMaxInflight = 32
)

// RootfsReadAheadConfig is one evaluation of RootfsReadAheadFlag, before the
// reader clamps it.
type RootfsReadAheadConfig struct {
	Chunks          int
	Streams         int
	NodeMaxInflight int
}

// GetRootfsReadAheadConfig evaluates RootfsReadAheadFlag.
func GetRootfsReadAheadConfig(ctx context.Context, ff *Client, contexts ...ldcontext.Context) RootfsReadAheadConfig {
	v := ff.JSONFlag(ctx, RootfsReadAheadFlag, contexts...)
	num := func(key string, def int) int {
		f := v.GetByKey(key)
		if !f.IsNumber() {
			return def
		}

		return f.IntValue()
	}

	return RootfsReadAheadConfig{
		Chunks:          num("chunks", RootfsReadAheadDefaultChunks),
		Streams:         num("streams", RootfsReadAheadDefaultStreams),
		NodeMaxInflight: num("nodeMaxInflight", RootfsReadAheadDefaultNodeMaxInflight),
	}
}

// ReclaimConfigFlag holds per-step caps in milliseconds for the pre-pause
// reclaim chain. Missing/zero/negative values disable the step.
// Example: {"sync":500,"drop_caches":200,"compact_memory":1000,"fstrim":500}
var ReclaimConfigFlag = NewJSONFlag("guest-pause-reclaim", ldvalue.Null())

// FreePageHintingConfig controls virtio-balloon free-page-hinting.
// "enabled" configures FreePageHinting=true on the balloon at install time
// (kernel-side eligibility is targeted separately via the LD context — the
// race fixed in https://lore.kernel.org/lkml/20240429125100.7393-1-david@redhat.com/
// is on the hinting flow, gated by the per-use-case timeouts below).
// "pause"/"build" are pre-pause drain timeouts in ms keyed by SnapshotUseCase;
// missing/zero/negative disables the drain for that use case. "stop" and
// "stop_grace" bound the stop of a cycle that outlived its budget (see
// GetPrePauseHintConfig).
// Example: {"enabled": true, "pause": 500, "build": 0, "stop": 2000, "stop_grace": 100}
var FreePageHintingConfig = NewJSONFlag("free-page-hinting-config", ldvalue.Null())

// IsFreePageHintingEnabled reports whether FPH should be configured on the
// balloon at install time.
func IsFreePageHintingEnabled(ctx context.Context, ff *Client, contexts ...ldcontext.Context) bool {
	return ff.JSONFlag(ctx, FreePageHintingConfig, contexts...).GetByKey("enabled").BoolValue()
}

// HintStopConfig bounds the stop of a hinting cycle the host stopped waiting
// for; every hinting drain shares it ("stop", "stop_grace" in
// FreePageHintingConfig, milliseconds).
type HintStopConfig struct {
	// Timeout bounds the stop; zero leaves such a cycle running, which is the
	// behaviour before the stop existed and the rollback lever for it.
	Timeout time.Duration
	// Grace is how long the stop waits for a guest that has not echoed the
	// cycle's command before taking it to have never read it.
	Grace time.Duration
}

// PrePauseHintConfig is what the pre-pause drain reads from
// FreePageHintingConfig for one SnapshotUseCase.
type PrePauseHintConfig struct {
	// Timeout is the drain budget; zero disables the drain for the use case.
	Timeout time.Duration
	Stop    HintStopConfig
}

const (
	defaultHintStopTimeout = 2 * time.Second
	defaultHintStopGrace   = 100 * time.Millisecond
)

// flagMillis reads key from v as a non-negative duration in milliseconds, def
// when absent or not a number.
func flagMillis(v ldvalue.Value, key string, def time.Duration) time.Duration {
	x := v.GetByKey(key)
	if !x.IsNumber() {
		return def
	}

	return max(time.Duration(x.IntValue())*time.Millisecond, 0)
}

func hintStopConfig(v ldvalue.Value) HintStopConfig {
	return HintStopConfig{
		Timeout: flagMillis(v, "stop", defaultHintStopTimeout),
		Grace:   flagMillis(v, "stop_grace", defaultHintStopGrace),
	}
}

// GetPrePauseHintConfig reads the drain budget for useCase ("pause", "build")
// and the shared stop settings.
// Example: {"enabled": true, "pause": 500, "build": 0, "stop": 2000, "stop_grace": 100}
func GetPrePauseHintConfig(ctx context.Context, ff *Client, useCase string, contexts ...ldcontext.Context) PrePauseHintConfig {
	v := ff.JSONFlag(ctx, FreePageHintingConfig, contexts...)

	return PrePauseHintConfig{Timeout: flagMillis(v, useCase, 0), Stop: hintStopConfig(v)}
}

// PeriodicHintingConfig is the "periodic" object of FreePageHintingConfig:
// host-driven free-page-hinting runs that replace continuous free-page
// reporting. Example:
//
//	{"enabled": true, "pause": 500, "stop": 2000, "stop_grace": 100,
//	 "periodic": {"interval": 15000, "timeout": 500, "quiet_after_start": 10000}}
//
// interval <= 0 disables the loop, and so does an interval under a second (the
// field is in milliseconds; a value typed in seconds would be a tight loop
// against every guest); timeout <= 0 falls back to 500 ms; quiet_after_start
// clamps at 0. The stop settings are the shared top-level ones. observe_only
// keeps the loop ticking and recording the interval baseline without ever
// hinting: the control cohort a ramp is read against.
//
// silent_runs is how many runs in a row a guest may sit out (never echoing the
// command, or a start FC refuses) before the loop backs off to
// unresponsive_retry between attempts; 0 never backs off. host_slots bounds the
// runs in flight on one host; 0 is unbounded.
type PeriodicHintingConfig struct {
	Interval        time.Duration
	Timeout         time.Duration
	QuietAfterStart time.Duration
	// ObserveOnly ticks and records the interval baseline but never hints: a
	// control cohort on hinting templates.
	ObserveOnly       bool
	SilentRuns        int
	UnresponsiveRetry time.Duration
	HostSlots         int
	Stop              HintStopConfig
}

func (c PeriodicHintingConfig) Enabled() bool { return c.Interval > 0 }

const (
	minPeriodicHintingInterval = time.Second
	defaultPeriodicHintTimeout = 500 * time.Millisecond
)

// GetPeriodicHintingConfig reads the periodic block; missing fields take the
// defaults above, a missing block or interval <= 0 disables the loop.
func GetPeriodicHintingConfig(ctx context.Context, ff *Client, contexts ...ldcontext.Context) PeriodicHintingConfig {
	top := ff.JSONFlag(ctx, FreePageHintingConfig, contexts...)
	v := top.GetByKey("periodic")
	// A mistyped field silently falling back would disable the loop with
	// nothing to say why; the read path runs per sandbox per tick, so each
	// complaint is made once per process.
	complain := func(field, why string, x ldvalue.Value) {
		if _, dup := periodicHintingComplaints.LoadOrStore(field+":"+why, struct{}{}); !dup {
			logger.L().Warn(ctx, "free-page-hinting-config periodic: "+why, zap.String("field", field), zap.String("value", x.JSONString()))
		}
	}
	if !v.IsNull() && v.Type() != ldvalue.ObjectType {
		complain("periodic", "not an object; periodic hinting off", v)
	}
	num := func(key string, def int64) int64 {
		x := v.GetByKey(key)
		if x.IsNumber() {
			return int64(x.IntValue())
		}
		if !x.IsNull() {
			complain(key, "not a number; using the default", x)
		}

		return def
	}
	ms := func(key string, def int64) time.Duration { return time.Duration(num(key, def)) * time.Millisecond }
	boolean := func(key string) bool {
		x := v.GetByKey(key)
		if x.IsBool() {
			return x.BoolValue()
		}
		if !x.IsNull() {
			complain(key, "not a boolean; using the default", x)
		}

		return false
	}
	cfg := PeriodicHintingConfig{
		Interval:          max(ms("interval", 0), 0),
		Timeout:           ms("timeout", defaultPeriodicHintTimeout.Milliseconds()),
		QuietAfterStart:   max(ms("quiet_after_start", 10000), 0),
		SilentRuns:        int(max(num("silent_runs", 3), 0)),
		UnresponsiveRetry: max(ms("unresponsive_retry", 300000), 0),
		HostSlots:         int(max(num("host_slots", 16), 0)),
		Stop:              hintStopConfig(top),
		ObserveOnly:       boolean("observe_only"),
	}
	if cfg.Interval > 0 && cfg.Interval < minPeriodicHintingInterval {
		complain("interval", "below the one-second floor; periodic hinting off", v.GetByKey("interval"))
		cfg.Interval = 0
	}
	// A non-positive timeout would start guest cycles and abandon them at once.
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultPeriodicHintTimeout
	}

	return cfg
}

var periodicHintingComplaints sync.Map

type ReclaimConfig struct {
	Sync          time.Duration
	DropCaches    time.Duration
	CompactMemory time.Duration
	Fstrim        time.Duration
}

func GetReclaimConfig(ctx context.Context, ff *Client, contexts ...ldcontext.Context) ReclaimConfig {
	v := ff.JSONFlag(ctx, ReclaimConfigFlag, contexts...)
	ms := func(key string) time.Duration {
		return time.Duration(v.GetByKey(key).IntValue()) * time.Millisecond
	}

	return ReclaimConfig{
		Sync:          ms("sync"),
		DropCaches:    ms("drop_caches"),
		CompactMemory: ms("compact_memory"),
		Fstrim:        ms("fstrim"),
	}
}

type StringFlag struct {
	name     string
	fallback string
}

func (f StringFlag) Key() string {
	return f.name
}

func (f StringFlag) String() string {
	return f.name
}

func (f StringFlag) Fallback() string {
	return f.fallback
}

func NewStringFlag(name string, fallback string) StringFlag {
	flag := StringFlag{name: name, fallback: fallback}
	builder := launchDarklyOfflineStore.Flag(flag.name).ValueForAll(ldvalue.String(fallback))
	launchDarklyOfflineStore.Update(builder)

	return flag
}

const (
	DefaultKernelVersion = "vmlinux-6.1.158"

	// DefaultEnvdVersion is the envd new template builds bake when neither the
	// build-envd-version flag nor DEFAULT_ENVD_VERSION says otherwise:
	// "promoted" selects the node-local promoted binary (HOST_ENVD_PATH), the
	// behavior every build has always had, so deployments without
	// LaunchDarkly (dev, self-host) are unaffected.
	DefaultEnvdVersion = "promoted"
)

// The Firecracker version per release line: legacy lines pin
// last-tag_short-SHA dev builds; e2b lines (vX.Y-<e2b-major>) pin releases
// published by the Publish fc-versions workflow.
// TODO: The short tag here has only 7 characters — the one from our build pipeline will likely have exactly 8 so this will break.
const (
	DefaultFirecrackerV1_10Version = "v1.10.1_30cbb07"
	DefaultFirecrackerV1_12Version = "v1.12.1_210cbac"
	DefaultFirecrackerV1_14Version = "v1.14.1_431f1fc"
	// The v1.14-0 release line. 0.2.0 introduces the in-place checkpoint's
	// balloon reporting-pause API; filesystem-only snapshots ship with every
	// e2b release from 0.1.0 — the per-feature floors live in fcversion.
	DefaultFirecrackerV1_14_0Version = "v1.14-0.2.0"
	// The v1.17-0 release line: upstream Firecracker v1.17 with the v1.14-0
	// patches, and it restores snapshots taken by every older line. It starts
	// at 0.4.0 because e2b release numbers rise across lines and v1.14-0
	// already shipped 0.3.x; the version gates key on that number.
	DefaultFirecrackerV1_17_0Version = "v1.17-0.5.0"
	// New template builds get the current release; existing builds keep
	// resolving within their own line below (cross-line upgrades are an
	// operator decision via the firecracker-versions flag, never a baked
	// default — the map invariant key == LDKey(value) enforces it).
	DefaultFirecrackerVersion = DefaultFirecrackerV1_17_0Version
)

var FirecrackerVersionMap = map[string]string{
	"v1.10":   DefaultFirecrackerV1_10Version,
	"v1.12":   DefaultFirecrackerV1_12Version,
	"v1.14":   DefaultFirecrackerV1_14Version,
	"v1.14-0": DefaultFirecrackerV1_14_0Version,
	"v1.17-0": DefaultFirecrackerV1_17_0Version,
}

// FirecrackerVersionsEnv overrides the firecracker-versions fallback where there is no LaunchDarkly: a JSON object of release line to served version, e.g. {"v1.14-0":"v1.14-0.3.1"}.
// Set it identically on every binary that resolves versions (api and orchestrator). Like the flag, an override may move a line onto another release, so one security fix can cover every line: {"v1.10":"v1.14-0.3.1","v1.12":"v1.14-0.3.1","v1.14":"v1.14-0.3.1","v1.14-0":"v1.14-0.3.1"}; the operator owns snapshot compatibility across that move.
const FirecrackerVersionsEnv = "DEFAULT_FIRECRACKER_VERSIONS"

// FirecrackerVersionsFallback merges the FirecrackerVersionsEnv overrides in raw over base; base entries must derive to their key, overrides must parse; on error it returns a copy of base with the error.
func FirecrackerVersionsFallback(base map[string]string, raw string) (map[string]string, error) {
	merged := maps.Clone(base)
	if merged == nil {
		merged = map[string]string{}
	}

	for key, value := range base {
		info, err := fcversion.New(value)
		if err != nil {
			return maps.Clone(base), fmt.Errorf("%s[%q]: %w", FirecrackerVersionsEnv, key, err)
		}

		derived, ok := info.LDKey()
		if !ok || derived != key {
			return maps.Clone(base), fmt.Errorf("%s[%q]: baked default %q does not belong to release line %q", FirecrackerVersionsEnv, key, value, key)
		}
	}

	if strings.TrimSpace(raw) == "" {
		return merged, nil
	}

	var overrides map[string]string
	if err := json.Unmarshal([]byte(raw), &overrides); err != nil {
		return merged, fmt.Errorf("%s: expected a JSON object of release line to version: %w", FirecrackerVersionsEnv, err)
	}

	if overrides == nil {
		return merged, fmt.Errorf("%s: expected a JSON object of release line to version, got null", FirecrackerVersionsEnv)
	}

	for key, value := range overrides {
		if _, err := fcversion.New(value); err != nil {
			return maps.Clone(base), fmt.Errorf("%s[%q]: %w", FirecrackerVersionsEnv, key, err)
		}
	}

	maps.Copy(merged, overrides)

	return merged, nil
}

// A malformed override keeps the baked map here and fails NewClient, so the service stops with the message instead of a package-init panic.
var firecrackerVersionsFallback, firecrackerVersionsEnvErr = FirecrackerVersionsFallback(FirecrackerVersionMap, env.GetEnv(FirecrackerVersionsEnv, ""))

// BuildIoEngine Sync is used by default as there seems to be a bad interaction between Async and a lot of io operations.
var (
	BuildFirecrackerVersion = NewStringFlag("build-firecracker-version", env.GetEnv("DEFAULT_FIRECRACKER_VERSION", DefaultFirecrackerVersion))
	BuildKernelVersion      = NewStringFlag("build-kernel-version", env.GetEnv("DEFAULT_KERNEL_VERSION", DefaultKernelVersion))
	// BuildEnvdVersion selects which staged envd binary a template build bakes
	// into the rootfs — the envd counterpart of BuildKernelVersion /
	// BuildFirecrackerVersion, same default mechanism. "promoted" (the
	// fallback) is the node-local promoted binary; a concrete version id
	// (e.g. v0.7.0, or a git SHA while those age out) selects a staged binary
	// (the flat envd.<id> sibling or the release bucket's <id>/envd layout,
	// see build/core/envd.ResolveBuildBinary). A pinned target that is not
	// staged FAILS the build rather than silently baking a different envd —
	// feature gates key on the baked version, so a silent substitute
	// misgates. The build-site LD context carries template/team, so cohort
	// canaries come for free.
	BuildEnvdVersion = NewStringFlag("build-envd-version", env.GetEnv("DEFAULT_ENVD_VERSION", DefaultEnvdVersion))
	BuildIoEngine    = NewStringFlag("build-io-engine", "Sync")

	// BuildKernelCmdlineArgs supplies extra guest kernel command line parameters at
	// template build time, keyed on team, as a command line fragment:
	//
	//	psi=1
	//	psi=1 nokaslr
	//
	// Empty (the default) is the default command line, so a team that is not targeted is
	// unaffected. Adding a parameter is a flag edit — no
	// orchestrator change and no deploy.
	//
	// Parsed the way the kernel parses a command line: whitespace separates parameters,
	// the first '=' separates a name from its value, and a parameter with no '=' has an
	// empty value. The orchestrator rejects the whole fragment if it sets a parameter it
	// reserves (init, clocksource, root, ip, console, rootflags, panic, reboot, loglevel,
	// quiet, selinux — see packages/orchestrator/pkg/sandbox/fc), falling back to the default
	// command line rather than failing the build. The parsed parameters are recorded in
	// the template's metadata and replayed when a filesystem-only snapshot cold-boots, so
	// a snapshot keeps booting the way it was built even if this flag later changes.
	BuildKernelCmdlineArgs = NewStringFlag("build-kernel-cmdline-args", "")

	// BuildCPUTemplate is the per-team custom Firecracker CPU template every layer of a build
	// boots with, as the PUT /cpu-config body.
	// A template the build's host or Firecracker version cannot apply falls back to none.
	// The applied template is stored in the template's metadata and replayed on cold boot.
	BuildCPUTemplate = NewJSONFlag("build-cpu-template", ldvalue.Null())

	// RebootCPUTemplateOverride replaces the build's CPU template on a filesystem-only cold
	// boot: {"template": <PUT /cpu-config body>}; {"template": {}} boots with none. {} or null
	// (the default) boots the build's template. The applied template is recorded as the
	// running one, so the next pause stores it, while the build's template is kept and
	// returns once the flag clears.
	// A value that does not parse is logged and ignored; one the resolved Firecracker version
	// or host cannot apply fails the boot, like a stored template would.
	RebootCPUTemplateOverride = NewJSONFlag("reboot-cpu-template-override", ldvalue.Null())

	// EnvdUpgradeTargetFlag drives the resume-time envd live-upgrade.
	// Multivariate string:
	//   "off"        (fallback) — no upgrade; dev has no LD so this is inert & safe.
	//   "promoted"   — track the node-local promoted envd (HOST_ENVD_PATH); upgrade
	//                  whenever it differs from the sandbox's built-with version
	//                  (no per-publish flag edits needed).
	//   "<version>"  — pin a specific staged binary, in either layout beside the
	//                  promoted one: the release bucket's /fc-envd/<version>/envd
	//                  directory, or the legacy flat /fc-envd/envd.<version> sibling.
	//                  Release names may carry dots and hyphens (v0.7.0,
	//                  v0.8.0-rc1); legacy git-SHA suffixes keep resolving while
	//                  the old envd.<sha> objects age out.
	// The resume-site LD context carries envd-version/team/template, so %-ramp
	// and cohort canaries come for free. The fallback is env-overridable
	// (ENVD_UPGRADE_TARGET) so it can be exercised where there is no LD (dev),
	// mirroring build-firecracker-version's DEFAULT_FIRECRACKER_VERSION.
	EnvdUpgradeTargetFlag = NewStringFlag("envd-upgrade-target", env.GetEnv("ENVD_UPGRADE_TARGET", "off"))
	// EnvdOfflineUpgradeTargetFlag drives the OFFLINE envd upgrade of a
	// filesystem-only snapshot: at cold-boot resume the rootfs binary is rewritten
	// (jailed debugfs) before the guest boots, reaching envd too old to self-upgrade
	// (< MinEnvdVersionForUpgrade). Same value grammar and resolver as
	// EnvdUpgradeTargetFlag ("off" / "promoted" / "<version>"); a SEPARATE flag so
	// the newer/riskier offline mechanism ramps independently of the live path. The
	// fallback is env-overridable (ENVD_OFFLINE_UPGRADE_TARGET) for dev, where there
	// is no LD. Default off.
	EnvdOfflineUpgradeTargetFlag = NewStringFlag("envd-offline-upgrade-target", env.GetEnv("ENVD_OFFLINE_UPGRADE_TARGET", "off"))

	// EnvdBinaryCacheFlag serves the envd upgrade paths from a node-local copy of
	// the host envd binary instead of re-reading it from the gcsfuse mount: the
	// version probe, the live delivery to a running envd, and the offline rootfs
	// swap's staging copy. Off keeps every one of those reading the source
	// directly, which is the behaviour before this flag existed.
	//
	// It gates a caching optimisation, not a new mechanism, so the risk it
	// isolates is the cache serving a stale binary — an upgrade delivering
	// something other than the version it recorded. That is recoverable (the
	// version arbiter refuses to record a success it cannot confirm) but worth a
	// kill switch that needs no deploy. The cache originally defaulted on only
	// in development, where there is no LaunchDarkly to exercise this path.
	// The fallback is env-overridable (ENVD_BINARY_CACHE) so the cached and
	// uncached paths can be compared on a cluster with no LaunchDarkly, where the
	// alternative is two binary deploys.
	//
	// Ramp it on a NODE-SCOPED key only: deployment (the domain, so effectively the
	// cluster), instance-group, or orchestrator (the node, carrying its build as an
	// attribute). Those are what the orchestrator attaches to every evaluation, so
	// all three read sites agree on them. A sandbox- or team-keyed rule is absent
	// at the startup warm, which runs before any sandbox exists -- such a rule
	// still gates both upgrade paths but silently disables the pre-warm, so every
	// node's first eligible resume defers. A template-keyed rule matches the
	// offline path only, since the live path carries the template as an attribute
	// of the sandbox context rather than as a context of its own. None of that is a
	// limitation worth lifting: the subject of this flag is a cache shared by every
	// sandbox on the node, so the node, its group and its cluster are the cohorts
	// that mean anything.
	EnvdBinaryCacheFlag = NewBoolFlag("envd-binary-cache", envBoolOr("ENVD_BINARY_CACHE", true))
	// FsOnlyResumeCPUModelFlag restricts where a cold boot (a resume of a
	// filesystem-only snapshot, a memory:false resume, or a sandbox created from a
	// memory:false snapshot template) may run: placement keeps only nodes
	// reporting this CPU model, on top of the build-compatibility rule every
	// sandbox is already subject to. The value is a bare CPU model as
	// /proc/cpuinfo reports it; see the machineinfo model constants.
	//
	// Empty (the default) turns the restriction off, leaving cold boots on the
	// cross-generation rule a memory restore uses. A deployment
	// with no LaunchDarkly therefore keeps placing them exactly as before, rather
	// than needing an LD rule to unpin itself. Memory restores never read it.
	FsOnlyResumeCPUModelFlag = NewStringFlag("fs-only-resume-cpu-model", "")

	// ExtraCompatibleNodeModelsFlag adds CPU model pairs to the hardcoded
	// compatibility rule, as a JSON object from build model to node models:
	// {"106": ["173"]} lets n2 builds run on C4 Granite Rapids nodes. Pairs are
	// one-way, and architecture and family must still match.
	//
	// Null (the default) or a malformed value adds nothing. It applies to every
	// placement, and FsOnlyResumeCPUModelFlag still narrows on top of it.
	ExtraCompatibleNodeModelsFlag = NewJSONFlag("extra-compatible-node-models", ldvalue.Null())

	DefaultPersistentVolumeType = NewStringFlag("default-persistent-volume-type", "")
	BuildNodeInfo               = NewJSONFlag("preferred-build-node", ldvalue.Null())
	FirecrackerVersions         = NewJSONFlag("firecracker-versions", ldvalue.FromJSONMarshal(firecrackerVersionsFallback))

	// ClickhouseReadEndpointFlag selects which ClickHouse DSN to use for reads.
	// "" (empty) → singular CLICKHOUSE_CONNECTION_STRING (self-managed default).
	// "0", "1", ... → index into CLICKHOUSE_CONNECTION_STRINGS
	ClickhouseReadEndpointFlag = NewStringFlag("clickhouse-read-endpoint", "")

	// ClickhouseWriteFanoutFlag: when false, drop writes to alternate
	// ClickHouse endpoints (CLICKHOUSE_CONNECTION_STRINGS). Default DSN
	// is unaffected.
	ClickhouseWriteFanoutFlag = NewBoolFlag("clickhouse-write-fanout", false)

	// ClickhouseHostStatsAsyncInsertFlag sets async_insert=1 on every
	// sandbox_host_stats flush. Each orchestrator flushes its own small batch,
	// so without it the server writes one tiny part per node per flush; with
	// it the server buffers those inserts and writes one part per buffer flush.
	// Used as the fallback when the shared async flag cannot be evaluated.
	ClickhouseHostStatsAsyncInsertFlag = NewBoolFlag("clickhouse-host-stats-async-insert", false)

	// ClickhouseAsyncInsertFlag shares the existing async key across named writers.
	// Do not seed the offline store: each writer supplies its own legacy fallback.
	ClickhouseAsyncInsertFlag        = BoolFlag{name: "clickhouse-async-insert", fallback: true}
	ClickhouseWaitForAsyncInsertFlag = NewBoolFlag("clickhouse-wait-for-async-insert", true)

	// ClickhouseAsyncInsertBusyTimeoutMaxMsFlag sets async_insert_busy_timeout_max_ms
	// on a named writer's inserts: the longest the server buffers them before
	// one flush. Zero sends nothing, so the server's value applies.
	ClickhouseAsyncInsertBusyTimeoutMaxMsFlag = NewIntFlag("clickhouse-async-insert-busy-timeout-max-ms", 0)
)

// Named under orchestrator.* (the resolver's sole caller) so it passes the
// otel collector's include-only metric allow-list.
const firecrackerVersionResolutionMetricName = "orchestrator.firecracker.version_resolution"

var firecrackerVersionResolutionMetric = mustLogRoutingCounter(
	firecrackerVersionResolutionMetricName,
	"Number of firecracker version resolutions by outcome, fallback reason, map key and served version",
)

// The version attribute is set only on hits, where it is a flag-map value.
// The raw stored string never becomes a label: it carries per-build entropy
// that LDKey strips to the release line, so fallbacks record only the key.
func recordFirecrackerResolved(ctx context.Context, key, version string) {
	addFirecrackerResolution(ctx, "resolved", "", key, version)
}

func recordFirecrackerFallback(ctx context.Context, reason, key string) {
	addFirecrackerResolution(ctx, "fallback", reason, key, "")
}

func addFirecrackerResolution(ctx context.Context, outcome, reason, key, version string) {
	if firecrackerVersionResolutionMetric == nil {
		return
	}

	firecrackerVersionResolutionMetric.Add(ctx, 1, metric.WithAttributes(
		attribute.String("outcome", outcome),
		attribute.String("reason", reason),
		attribute.String("key", key),
		attribute.String("version", version),
	))
}

// ResolveFirecrackerVersion resolves the firecracker version using the FirecrackerVersions feature flag.
// The stored version's LD key (e.g. "v1.12" for "v1.12.1_210cbac", "v1.14-0"
// for "v1.14-0.1.0") is looked up in the flag map; on parse failure or a
// missing key the stored version is returned unchanged.
func ResolveFirecrackerVersion(ctx context.Context, ff *Client, buildVersion string) string {
	info, err := fcversion.New(buildVersion)
	if err != nil {
		recordFirecrackerFallback(ctx, "parse_error", "")

		return buildVersion
	}

	key, ok := info.LDKey()
	if !ok {
		recordFirecrackerFallback(ctx, "no_ld_key", "")

		return buildVersion
	}

	versions := ff.JSONFlag(ctx, FirecrackerVersions).AsValueMap()

	if resolved, ok := versions.Get(key).AsOptionalString().Get(); ok {
		// An empty map value would blank the binary path fleet-wide; serve
		// the stored version instead and make the misconfiguration loud.
		if resolved == "" {
			recordFirecrackerFallback(ctx, "empty_value", key)

			return buildVersion
		}
		recordFirecrackerResolved(ctx, key, resolved)

		return resolved
	}

	recordFirecrackerFallback(ctx, "key_absent", key)

	return buildVersion
}

// ResolveEnvdUpgrade decides whether a resuming sandbox's envd should be swapped
// for a newer node-local build, per EnvdUpgradeTargetFlag, and returns the local
// path of the target binary ("" = no upgrade). It is the resume-time analog of
// ResolveFirecrackerVersion.
//
// hostEnvdPath is the promoted binary (cfg HostEnvdPath, e.g. /fc-envd/envd);
// versioned binaries live beside it as envd.<version> (legacy uploads:
// envd.<sha>). getVersion resolves a
// binary's baked version (orchestrator's build/core/envd.GetEnvdVersion) — it is
// injected so this shared package does not depend on the orchestrator.
//
// The "should we upgrade?" test compares baked version *strings* (built-with vs
// the target's version). That holds as long as every upgrade target bakes a
// distinct version. A published build does: it bakes its release identity
// (LINK_VERSION), the SemVer of an envd release or the per-commit auto-deploy
// identity of any other main commit. A build without one bakes
// packages/envd/pkg/version.go, which release-please moves only once per envd
// release (nobody bumps it by hand), so two such builds cut between releases
// compare equal and a swap between them would be skipped.
// It returns the target binary's path and baked version ("" path = no upgrade),
// plus a reason for the no-upgrade case — off | not_staged | invalid_target |
// getversion_failed | same_version | downgrade | source_stalled, and "" when an
// upgrade IS returned — so the caller can tell a benign no-op (off / same_version)
// from a misconfigured target (not_staged from a bad SHA, a target that is not a
// bare identifier, getversion_failed, a refused downgrade) and from a mount that
// did not answer in time (source_stalled).
//
// stat is how the candidate paths are checked; nil means os.Stat. The mount can
// stall a metadata lookup indefinitely, so a caller on the resume path passes a
// bounded stat.
func ResolveEnvdUpgrade(
	ctx context.Context,
	target string,
	builtWithVersion string,
	hostEnvdPath string,
	getVersion func(context.Context, string) (string, error),
	stat EnvdStatFunc,
) (path, version, reason string) {
	return resolveEnvdUpgradePath(ctx, target, builtWithVersion, hostEnvdPath, getVersion, stat)
}

// ReasonSourceStalled is the no-upgrade reason for a resume whose candidate on the
// host mount did not answer in time: neither a misconfigured target nor a cold
// cache, but a slow or stuck mount, which clears on its own.
const ReasonSourceStalled = "source_stalled"

// ErrEnvdSourceStalled is what an injected stat or version probe wraps when the
// source did not answer in time. The resolver maps it to ReasonSourceStalled.
var ErrEnvdSourceStalled = errors.New("envd source did not answer in time")

// EnvdStatFunc stats an envd upgrade candidate on the host mount.
type EnvdStatFunc func(ctx context.Context, path string) (os.FileInfo, error)

// sourceStalled reports whether a stat or probe error means the source did not
// answer in time, as opposed to answering that it is missing or unreadable. A
// caller deadline or cancellation counts: the resume was waiting on the mount.
func sourceStalled(err error) bool {
	return errors.Is(err, ErrEnvdSourceStalled) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// EnvdUpgradeTarget reads the live-upgrade target flag. Split from ResolveEnvdUpgrade so a
// caller can test the cheap, in-memory gates before the resolver stats up to three paths and
// execs the candidate binary for its version — work a resume that is going to be gated
// anyway should not pay for.
func EnvdUpgradeTarget(ctx context.Context, ff *Client) string {
	return ff.StringFlag(ctx, EnvdUpgradeTargetFlag)
}

// EnvdUpgradeTargetDisabled reports whether a target value names no target at all. One
// definition, shared with the resolver, so an early-out at the call site and the resolver's
// own "off" answer cannot disagree about which values mean disabled.
func EnvdUpgradeTargetDisabled(target string) bool {
	return target == "" || target == envdUpgradeTargetOff
}

// ResolveEnvdOfflineUpgrade is the offline-swap analog of ResolveEnvdUpgrade
// same pure decision, keyed on EnvdOfflineUpgradeTargetFlag so the
// offline path ramps independently of the live one. builtWithVersion is the
// snapshot's recorded envd version (there is no running envd at cold-boot swap
// time), so — unlike the live path, which keys on the reported LiveEnvdVersion —
// the built-with never advances across an upgrade and this resolver keeps
// returning the same target on every resume until a re-pause re-bakes the
// version (an accepted, idempotent per-resume re-fire).
func ResolveEnvdOfflineUpgrade(
	ctx context.Context,
	ff *Client,
	builtWithVersion string,
	hostEnvdPath string,
	getVersion func(context.Context, string) (string, error),
	stat EnvdStatFunc,
	evalContexts ...ldcontext.Context,
) (path, version, reason string) {
	return resolveEnvdUpgradePath(ctx, ff.StringFlag(ctx, EnvdOfflineUpgradeTargetFlag, evalContexts...), builtWithVersion, hostEnvdPath, getVersion, stat)
}

// resolveEnvdUpgradePath is the pure decision, split out so it can be unit-tested
// without a LaunchDarkly client (the flag value is passed directly). It returns
// the target path and its baked version, or ("", "", <reason>) for no upgrade.
// envdUpgradeTargetRe constrains a concrete EnvdUpgradeTargetFlag value to a
// bare version-ish identifier — a git SHA or a release name like v0.7.0. Dots
// and hyphens are admitted, but no path separators and no leading dot, so the
// value can't traverse out of the envd staging directory when joined into the
// candidate path.
var envdUpgradeTargetRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9.-]*$`)

// envdUpgradeTargetOff is the flag value that names no target.
const envdUpgradeTargetOff = "off"

func resolveEnvdUpgradePath(
	ctx context.Context,
	target string,
	builtWithVersion string,
	hostEnvdPath string,
	getVersion func(context.Context, string) (string, error),
	stat EnvdStatFunc,
) (path, version, reason string) {
	candidate, reason := envdUpgradeCandidate(ctx, target, hostEnvdPath, stat)
	if reason != "" {
		return "", "", reason
	}

	targetVersion, err := getVersion(ctx, candidate)
	if err != nil && sourceStalled(err) {
		return "", "", ReasonSourceStalled
	}
	if err != nil || targetVersion == "" {
		return "", "", "getversion_failed"
	}
	if targetVersion == builtWithVersion {
		return "", "", "same_version" // already on the target (idempotent re-resume)
	}
	// Upgrade only: refuse to swap in an older envd. A staged binary that is not
	// strictly newer than the sandbox's built-with version would otherwise be a
	// live downgrade on resume. (Rollback, if ever needed, must be an explicit
	// separate mechanism.)
	if newer, verr := utils.IsGTEVersion(targetVersion, builtWithVersion); verr != nil || !newer {
		return "", "", "downgrade"
	}

	return candidate, targetVersion, ""
}

// EnvdUpgradeCandidate maps an upgrade-target flag value to the binary it names,
// without probing it. Split out so the node-local binary cache can pre-warm the
// path a resume will actually ask for: a target naming a concrete version resolves
// to a staged sibling, not to hostEnvdPath, so warming hostEnvdPath alone leaves a
// version-pinned ramp with no pre-warm at all while still paying for one.
//
// Returns ("", reason) when no upgrade applies -- the same reason strings
// resolveEnvdUpgradePath reports -- and (candidate, "") when there is a binary to
// probe. Everything past this point costs an exec of that binary, which is what
// the caller may want to keep off its critical path.
func EnvdUpgradeCandidate(ctx context.Context, target, hostEnvdPath string) (candidate, reason string) {
	return envdUpgradeCandidate(ctx, target, hostEnvdPath, nil)
}

// envdUpgradeCandidate is EnvdUpgradeCandidate with the stat injected; nil means
// os.Stat. A stat that did not answer in time yields ReasonSourceStalled.
func envdUpgradeCandidate(ctx context.Context, target, hostEnvdPath string, stat EnvdStatFunc) (candidate, reason string) {
	if stat == nil {
		stat = func(_ context.Context, path string) (os.FileInfo, error) { return os.Stat(path) }
	}

	if EnvdUpgradeTargetDisabled(target) {
		return "", "off"
	}

	switch target {
	case "promoted":
		if _, err := stat(ctx, hostEnvdPath); err != nil {
			if sourceStalled(err) {
				return "", ReasonSourceStalled
			}

			// The promoted binary is absent (e.g. a version-free central mount
			// with no unversioned object).
			return "", "not_staged"
		}
		candidate = hostEnvdPath
	default:
		// A concrete version id -> the staged binary next to the promoted one,
		// in either layout: the release bucket's "<id>/envd" directory, then
		// the legacy flat "envd.<id>" sibling. The release layout goes first
		// because current mounts carry only it, and a FUSE mount does not cache
		// a missing path: checking the flat name first cost a remote lookup on
		// every resume. The flag value becomes both a
		// filesystem path and an exec target (version probing runs
		// `<candidate> -version`), so reject anything that isn't a bare
		// identifier: a value with path separators (e.g. "../../bin/sh") would
		// otherwise escape the staging directory and run an arbitrary host
		// binary.
		if !envdUpgradeTargetRe.MatchString(target) {
			return "", "invalid_target"
		}
		dir := filepath.Dir(hostEnvdPath)
		for _, c := range []string{filepath.Join(dir, target, "envd"), filepath.Join(dir, "envd."+target)} {
			_, err := stat(ctx, c)
			if err == nil {
				candidate = c

				break
			}
			if sourceStalled(err) {
				return "", ReasonSourceStalled
			}
		}
	}

	if candidate == "" {
		// Not staged on this node in either layout — e.g. a bad target /
		// rubbish flag value, or a node that has not fetched the target yet.
		return "", "not_staged"
	}

	return candidate, ""
}

// defaultTrackedTemplates is the default map of template aliases tracked for metrics.
// This is used to reduce metric cardinality.
// JSON format: {"base": true, "code-interpreter-v1": true, ...}
var defaultTrackedTemplates = map[string]bool{
	"base":                  true,
	"code-interpreter-v1":   true,
	"code-interpreter-beta": true,
	"desktop":               true,
}

// TrackedTemplatesForMetrics is a JSON flag that defines which template aliases
// should be tracked in sandbox start time metrics. Templates not in this list
// will be grouped under "other" to reduce metric cardinality.
// JSON format: {"base": true, "code-interpreter-v1": true, ...}
var TrackedTemplatesForMetrics = NewJSONFlag("tracked-templates-for-metrics", ldvalue.FromJSONMarshal(defaultTrackedTemplates))

// GetTrackedTemplatesSet fetches the TrackedTemplatesForMetrics flag and returns it as a set for efficient lookup.
// Only keys with a truthy value are included; keys set to false are ignored.
func GetTrackedTemplatesSet(ctx context.Context, ff *Client) map[string]struct{} {
	value := ff.JSONFlag(ctx, TrackedTemplatesForMetrics)
	valueMap := value.AsValueMap()
	keys := valueMap.Keys(nil)
	result := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		if valueMap.Get(key).BoolValue() {
			result[key] = struct{}{}
		}
	}

	return result
}

// UploadFrameBudgetFlag limits compressed frames per process, e.g.
// {"uploadMiB": 256, "cacheMiB": 32}. Each limit is unlimited when absent or zero.
var UploadFrameBudgetFlag = NewJSONFlag("upload-frame-budget", ldvalue.Null())

// CompressConfigFlag controls compression during template builds.
// When compressBuilds is true, builds upload exclusively compressed data
// (no uncompressed fallback). When false, exclusively uncompressed with V3
// headers (unless V4HeaderForUncompressedFlag is set).
var CompressConfigFlag = NewJSONFlag("compress-config", ldvalue.FromJSONMarshal(map[string]any{
	"compressBuilds":     false,
	"compressionType":    "",
	"compressionLevel":   0,
	"frameSizeKB":        0,
	"minPartSizeMB":      0,
	"frameEncodeWorkers": 0,
	"encoderConcurrency": 0,
}))

// TCPFirewallEgressThrottleConfig controls per-sandbox egress throttling via Firecracker's
// VMM-level token bucket rate limiters on the network interface.
// Structure mirrors the Firecracker RateLimiter API: two independent token buckets.
// Set bucketSize to -1 to disable a bucket.
//
// Ops bucket (packets):    effective rate = ops.bucketSize * 1000 / ops.refillTimeMs ops/s.
// Bandwidth bucket (bytes): effective rate = bandwidth.bucketSize * 1000 / bandwidth.refillTimeMs bytes/s.
var TCPFirewallEgressThrottleConfig = NewJSONFlag("tcpfirewall-egress-throttle-config", ldvalue.FromJSONMarshal(map[string]any{
	"ops":       map[string]any{"bucketSize": -1, "oneTimeBurst": 0, "refillTimeMs": 1000},
	"bandwidth": map[string]any{"bucketSize": -1, "oneTimeBurst": 0, "refillTimeMs": 1000},
}))

// TokenBucketConfig holds parameters for a single Firecracker token bucket.
// BucketSize < 0 disables the bucket.
type TokenBucketConfig struct {
	BucketSize   int64
	OneTimeBurst int64
	RefillTimeMs int64
}

// TCPFirewallEgressThrottleConfigValue holds the parsed values of TCPFirewallEgressThrottleConfig.
type TCPFirewallEgressThrottleConfigValue struct {
	Ops       TokenBucketConfig
	Bandwidth TokenBucketConfig
}

// parseThrottleBuckets parses "ops" and "bandwidth" token bucket configs from a JSON flag value.
func parseThrottleBuckets(value ldvalue.Value) (ops, bandwidth TokenBucketConfig) {
	parseBucket := func(key string) TokenBucketConfig {
		b := value.GetByKey(key)
		if b.IsNull() {
			return TokenBucketConfig{BucketSize: -1} // disabled
		}

		// Validate refill time
		refillTimeMs := int64(b.GetByKey("refillTimeMs").IntValue())
		if refillTimeMs <= 0 {
			return TokenBucketConfig{BucketSize: -1} // disabled — invalid refill time
		}

		return TokenBucketConfig{
			BucketSize:   int64(b.GetByKey("bucketSize").IntValue()),
			OneTimeBurst: int64(b.GetByKey("oneTimeBurst").IntValue()),
			RefillTimeMs: refillTimeMs,
		}
	}

	return parseBucket("ops"), parseBucket("bandwidth")
}

// GetTCPFirewallEgressThrottleConfig fetches and parses the TCPFirewallEgressThrottleConfig flag.
func GetTCPFirewallEgressThrottleConfig(ctx context.Context, ff *Client) TCPFirewallEgressThrottleConfigValue {
	value := ff.JSONFlag(ctx, TCPFirewallEgressThrottleConfig)
	ops, bw := parseThrottleBuckets(value)

	return TCPFirewallEgressThrottleConfigValue{
		Ops:       ops,
		Bandwidth: bw,
	}
}

// EnvdVsockTxThrottleConfig limits what a guest sends over its envd vsock
// device with Firecracker's token buckets, in the same shape as
// TCPFirewallEgressThrottleConfig: ops are packets, bandwidth is bytes. Null
// (the default) or a bucketSize of -1 sets no limit. Firecracker releases
// without the vsock limiter ignore it.
var EnvdVsockTxThrottleConfig = NewJSONFlag("envd-vsock-tx-throttle-config", ldvalue.Null())

// EnvdVsockTxThrottleConfigValue holds the parsed values of EnvdVsockTxThrottleConfig.
type EnvdVsockTxThrottleConfigValue struct {
	Ops       TokenBucketConfig
	Bandwidth TokenBucketConfig
}

// GetEnvdVsockTxThrottleConfig fetches and parses the EnvdVsockTxThrottleConfig flag.
func GetEnvdVsockTxThrottleConfig(ctx context.Context, ff *Client, contexts ...ldcontext.Context) EnvdVsockTxThrottleConfigValue {
	ops, bw := parseThrottleBuckets(ff.JSONFlag(ctx, EnvdVsockTxThrottleConfig, contexts...))

	return EnvdVsockTxThrottleConfigValue{Ops: ops, Bandwidth: bw}
}

// BlockDriveThrottleConfig controls per-sandbox block device (disk) throttling via Firecracker's
// VMM-level token bucket rate limiters on the rootfs drive.
// Structure mirrors the Firecracker RateLimiter API: two independent token buckets.
// Set bucketSize to -1 to disable a bucket.
//
// Ops bucket (IOPS):       effective rate = ops.bucketSize * 1000 / ops.refillTimeMs ops/s.
// Bandwidth bucket (bytes): effective rate = bandwidth.bucketSize * 1000 / bandwidth.refillTimeMs bytes/s.
var BlockDriveThrottleConfig = NewJSONFlag("block-drive-throttle-config", ldvalue.FromJSONMarshal(map[string]any{
	"ops":       map[string]any{"bucketSize": -1, "oneTimeBurst": 0, "refillTimeMs": 1000},
	"bandwidth": map[string]any{"bucketSize": -1, "oneTimeBurst": 0, "refillTimeMs": 1000},
}))

// BlockDriveThrottleConfigValue holds the parsed values of BlockDriveThrottleConfig.
type BlockDriveThrottleConfigValue struct {
	Ops       TokenBucketConfig
	Bandwidth TokenBucketConfig
}

// GetBlockDriveThrottleConfig fetches and parses the BlockDriveThrottleConfig flag.
func GetBlockDriveThrottleConfig(ctx context.Context, ff *Client) BlockDriveThrottleConfigValue {
	value := ff.JSONFlag(ctx, BlockDriveThrottleConfig)
	ops, bw := parseThrottleBuckets(value)

	return BlockDriveThrottleConfigValue{
		Ops:       ops,
		Bandwidth: bw,
	}
}

// IsolatedSchedulingHostsFlag names the cluster hosts on the isolated side of
// the sandbox scheduling partition, as a JSON array of cluster host (node) IDs:
//
//	["node-a", "node-b"]
//
// Null or empty (the default) leaves scheduling unpartitioned. The list is a
// policy, not a view of the fleet: it says nothing about which of those hosts
// are online, and hosts missing from the cluster simply never come up as
// candidates. Target it per cluster.
var IsolatedSchedulingHostsFlag = NewJSONFlag("isolated-scheduling-hosts", ldvalue.Null())

// GetIsolatedSchedulingHosts reads IsolatedSchedulingHostsFlag as a set. A
// value that is not an array of non-empty strings reads as empty, leaving
// scheduling unpartitioned rather than stranding every sandbox on a typo.
func GetIsolatedSchedulingHosts(ctx context.Context, ff *Client, contexts ...ldcontext.Context) map[string]struct{} {
	value := ff.JSONFlag(ctx, IsolatedSchedulingHostsFlag, contexts...)

	hosts := make(map[string]struct{}, value.Count())
	for i := range value.Count() {
		host := value.GetByIndex(i).StringValue()
		if host == "" {
			continue
		}

		hosts[host] = struct{}{}
	}

	return hosts
}

// malformedExtraModels records the malformed values already logged.
var malformedExtraModels sync.Map

// GetExtraCompatibleNodeModels reads ExtraCompatibleNodeModelsFlag. A null or
// malformed value returns nil; a malformed one is logged once per distinct value.
func GetExtraCompatibleNodeModels(ctx context.Context, ff *Client, contexts ...ldcontext.Context) map[string][]string {
	value := ff.JSONFlag(ctx, ExtraCompatibleNodeModelsFlag, contexts...)
	if value.IsNull() {
		return nil
	}

	var extra map[string][]string
	if err := json.Unmarshal([]byte(value.JSONString()), &extra); err != nil {
		// Dedupe on the value with sorted keys: JSONString orders keys randomly.
		var generic any
		_ = json.Unmarshal([]byte(value.JSONString()), &generic)
		canonical, marshalErr := json.Marshal(generic)
		if marshalErr != nil {
			canonical = []byte(value.JSONString())
		}

		if _, dup := malformedExtraModels.LoadOrStore(string(canonical), struct{}{}); !dup {
			targets := make([]string, 0, len(contexts))
			for _, c := range contexts {
				targets = append(targets, string(c.Kind())+":"+c.Key())
			}

			logger.L().Warn(ctx, "malformed feature flag value, ignoring",
				zap.String("flag", ExtraCompatibleNodeModelsFlag.Key()), zap.String("value", value.JSONString()),
				zap.Strings("contexts", targets), zap.Error(err))
		}

		return nil
	}

	return extra
}

// AllowSandboxInternalCIDRsListFlag adds CIDRs to the ALLOW_SANDBOX_INTERNAL_CIDRS
// list, as a JSON array such as ["10.0.0.0/24"]. Every entry must lie inside a
// range of flagPrivateRanges. A value with any other entry
// adds nothing. Sandbox targeting uses its key and template-id, and team
// targeting uses its key. Process contexts, including deployment environment,
// also apply. Other tenant attributes are unavailable on the Router.
var AllowSandboxInternalCIDRsListFlag = NewJSONFlag("allow-sandbox-internal-cidrs-list", ldvalue.ArrayOf())

// flagPrivateRanges are the ranges AllowSandboxInternalCIDRsListFlag may open.
// Link-local, shared address space and loopback stay out. The egress proxy
// separately blocks metadata endpoints inside IPv6 unique-local space.
var flagPrivateRanges = []netip.Prefix{
	netip.MustParsePrefix("10.0.0.0/8"),
	netip.MustParsePrefix("172.16.0.0/12"),
	netip.MustParsePrefix("192.168.0.0/16"),
	netip.MustParsePrefix("fc00::/7"),
	netip.MustParsePrefix("34.118.224.0/20"), // sandbox_network.OperatorOpenableCIDR
}

// malformedInternalCIDRs records the malformed values already logged.
var malformedInternalCIDRs sync.Map

// AllowSandboxInternalCIDRs returns env, the ALLOW_SANDBOX_INTERNAL_CIDRS list,
// followed by the CIDRs AllowSandboxInternalCIDRsListFlag adds for contexts. A
// nil client or a malformed value adds nothing; a malformed value is logged
// once per distinct value. The result may share env's backing array.
func AllowSandboxInternalCIDRs(ctx context.Context, ff *Client, env []string, contexts ...ldcontext.Context) []string {
	if ff == nil {
		return env
	}

	// Admission has more tenant attributes than a Router binding. Evaluate only
	// those both carry, so the same rule grants the same sandbox permissions.
	contexts = mergeContexts(ctx, ff.allContexts(ctx, contexts)).GetAllIndividualContexts(nil)
	for i, c := range contexts {
		switch c.Kind() {
		case SandboxKind:
			contexts[i] = ldcontext.NewBuilder(c.Key()).Kind(SandboxKind).
				SetValue(SandboxTemplateAttribute, c.GetValue(SandboxTemplateAttribute)).Build()
		case TeamKind:
			contexts[i] = TeamContext(c.Key())
		}
	}
	ctx = context.WithValue(ctx, ctxKey{}, ldcontext.Context{})
	value := getFlag(ctx, ff.ld, ff.ld.JSONVariationCtx, AllowSandboxInternalCIDRsListFlag, contexts)
	extra, err := parsePrivateCIDRs(value.JSONString())
	if err != nil {
		if _, dup := malformedInternalCIDRs.LoadOrStore(value.JSONString(), struct{}{}); !dup {
			logger.L().Warn(ctx, "malformed feature flag value, ignoring",
				zap.String("flag", AllowSandboxInternalCIDRsListFlag.Key()), zap.String("value", value.JSONString()), zap.Error(err))
		}

		return env
	}
	if len(extra) == 0 {
		return env
	}

	return slices.Concat(env, extra)
}

// parsePrivateCIDRs parses a JSON array of CIDRs that lie inside
// flagPrivateRanges and returns them masked.
func parsePrivateCIDRs(value string) ([]string, error) {
	var entries []string
	if err := json.Unmarshal([]byte(value), &entries); err != nil {
		return nil, err
	}

	cidrs := make([]string, 0, len(entries))
	for _, entry := range entries {
		prefix, err := netip.ParsePrefix(entry)
		if err != nil {
			return nil, err
		}
		if !slices.ContainsFunc(flagPrivateRanges, func(r netip.Prefix) bool {
			return r.Bits() <= prefix.Bits() && r.Contains(prefix.Addr())
		}) {
			return nil, fmt.Errorf("%q is not inside a private range", entry)
		}
		cidrs = append(cidrs, prefix.Masked().String())
	}

	return cidrs, nil
}

// RemoteClusterConnectionLimits reads RemoteClusterMinConnectionsFlag and
// RemoteClusterInstancesPerConnectionFlag for one cluster on each call, or
// their fallbacks without a client.
func RemoteClusterConnectionLimits(ff *Client, clusterID uuid.UUID) func(ctx context.Context) (minConnections, instancesPerConnection int) {
	return func(ctx context.Context) (int, int) {
		if ff == nil {
			return RemoteClusterMinConnectionsFlag.Fallback(), RemoteClusterInstancesPerConnectionFlag.Fallback()
		}

		cluster := ClusterContext(clusterID)

		return ff.IntFlag(ctx, RemoteClusterMinConnectionsFlag, cluster), ff.IntFlag(ctx, RemoteClusterInstancesPerConnectionFlag, cluster)
	}
}

// memoryShrinkWaitFallbackMs turns shrinking at resume on by default only in development.
func memoryShrinkWaitFallbackMs() int {
	if env.IsDevelopment() {
		return 2000
	}

	return 0
}
