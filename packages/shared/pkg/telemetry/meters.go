package telemetry

import (
	"context"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type (
	CounterType                 string
	ObservableCounterType       string
	GaugeFloatType              string
	GaugeIntType                string
	ObservableUpDownCounterType string
	HistogramType               string
)

const (
	ApiRateLimitRequests     CounterType = "api.rate_limit.requests"
	ApiSandboxPauseRateLimit CounterType = "api.sandbox_pause.rate_limit"
	// ApiTemplateBuildBuilderVersionRejected counts resizable template build
	// starts refused because no template builder in the cluster runs a
	// release that honours maxVCpuCount.
	ApiTemplateBuildBuilderVersionRejected CounterType = "api.template.build.builder_version_rejected"
	// ApiTemplateBuildBuilderPinFallback counts builder lookups that could
	// not honour the pinned machine info at the required version and fell
	// back to any builder at that version.
	ApiTemplateBuildBuilderPinFallback       CounterType = "api.template.build.builder_pin_fallback"
	ApiOrchestratorCreatedSandboxes          CounterType = "api.orchestrator.created_sandboxes"
	ApiOrchestratorResumeOriginNodeRemap     CounterType = "api.orchestrator.resume_origin_node_remapped"
	ApiOrchestratorSandboxFeatureUnsupported CounterType = "api.orchestrator.sandbox_feature_unsupported"
	// ApiOrchestratorPauseRefusalRestore counts what became of a pause the
	// node refused retryably: outcome restored | restore_failed |
	// route_restore_failed | superseded, caller request | eviction.
	// superseded: the ID was reclaimed by a new incarnation meanwhile; nothing
	// was restored, removed, or killed. unsettled: the restore of the record is
	// not confirmed, a late write may still land, and the sandbox, whose disk
	// lost writes, was left running; alert on it. limit_reached: such a sandbox
	// ran past its end time for as long as it may, and was killed with the only
	// copy of its disk.
	ApiOrchestratorPauseRefusalRestore CounterType = "api.orchestrator.pause_refusal_restore"
	// ApiOrchestratorNetworkUpdateUnstored counts network updates a node
	// applied that the store then failed to record: the live egress differs
	// from the stored config until the next update replaces both.
	ApiOrchestratorNetworkUpdateUnstored CounterType = "api.orchestrator.network_update_unstored"
	// ApiOrchestratorCreateRefusals counts creates a node refused before
	// starting them, by cause: status (the node's status admits nothing new) |
	// capacity (the node is full, or its start slots are taken). Placement
	// retries each one.
	ApiOrchestratorCreateRefusals CounterType = "api.orchestrator.create_refusals"
	// ApiOrchestratorPlacementFailures counts sandbox placements that ended
	// without a node, by reason: hugepages (a node's hugepage pool was full) |
	// memory_limit (the placement memory limits turned the nodes with room
	// away) | capacity (any other shortage) | timeout | no_compatible_node |
	// feature_unsupported | create_failed | other.
	ApiOrchestratorPlacementFailures CounterType = "api.orchestrator.placement.failures"
	// ApiOrchestratorPlacementsWithoutHugepageCeiling counts hugepage sandboxes
	// placed under a hugepage limit on a node the limit could not bound, by
	// node.id and reason: no_capacity (the orchestrator reports no pool
	// ceiling) | no_page_size. The limit was a no-op for that placement.
	ApiOrchestratorPlacementsWithoutHugepageCeiling CounterType = "api.orchestrator.placements_without_hugepage_ceiling"
	// ApiSandboxListReads counts sandbox list requests by team and by how the
	// team's store read was served: disabled (no lag allowed, own read) | read
	// (started the shared read) | shared (joined one in flight) | hit (a live
	// snapshot). The read plus disabled rate is the team's store sweeps per
	// second; hit over the total is what the snapshot saves.
	ApiSandboxListReads CounterType = "api.sandbox.list.reads"
	// ApiTemplateListCapExceeded counts unpaginated template list requests
	// refused because the team has more templates than the cap, by team.
	ApiTemplateListCapExceeded CounterType = "api.template.list.cap_exceeded"
	// ApiSandboxPausedExpirySwept counts the expired paused sandboxes the
	// expiry sweep visited, by outcome: deleted | would_delete (dry run) |
	// skipped_live (running, pausing or resuming) | skipped_refreshed (a run
	// ended since the sweep listed it and restarted the clock, or it was
	// deleted meanwhile) | failed.
	ApiSandboxPausedExpirySwept CounterType = "api.sandbox.paused_expiry.swept"
	// ApiEvictorFsOnlyAutoPause counts timeout auto-pauses whose policy asked
	// for a filesystem-only snapshot. Unlabeled since the fs-only version
	// gate was dropped: every counted eviction takes the fs-only path.
	ApiEvictorFsOnlyAutoPause CounterType = "api.evictor.fs_only_auto_pause"
	// ApiEvictorAutoPauseDegraded counts timeout auto-pauses the evictor
	// answered with a degrade after the node refused the memory one, by
	// cause: admission_refused (no retry budget, filesystem-only at the first
	// refusal), overstay_budget (the retry budget since the first refusal ran
	// out, filesystem-only), envd_grace (the guest agent refused for the whole
	// grace, memory pause retried without the probe), envd_grace_withheld
	// (that retry withheld: the record names no execution to pin it to) or
	// envd_grace_fs_only (that retry withheld: the sweep asks for a
	// filesystem-only capture, which needs the guest agent, so the sandbox
	// stays running), envd_fs_only_kill (killed past the kill limit) or
	// disk_writes_lost (the pause withheld: the disk could not store every
	// write, so the sandbox stays running). The filesystem-only causes are a
	// subset of ApiEvictorFsOnlyAutoPause.
	ApiEvictorAutoPauseDegraded CounterType = "api.evictor.auto_pause_degraded"
	SandboxCreateMeterName      CounterType = "api.env.instance.started"

	TeamSandboxCreated CounterType = "e2b.team.sandbox.created"

	EnvdInitCalls CounterType = "orchestrator.sandbox.envd.init.calls"
	// envd's count of /init handlers that thawed inline after their client had gone, read
	// off the served /init of a first customer start that succeeded.
	EnvdInitUnobservedHandlers CounterType = "orchestrator.sandbox.envd.init.unobserved_handlers"
	// Held envd init dials that took over 500 ms on a first customer start, by how that
	// attempt ended.
	EnvdInitSlowDials CounterType = "orchestrator.sandbox.envd.init.slow_dials"
	// Held post-checkpoint envd re-inits stopped before they returned, by what stopped
	// them: a following pause, or the sandbox's Firecracker exiting.
	EnvdReinitCut CounterType = "orchestrator.sandbox.envd.reinit.cut"
	// Redirects envd answered the host with, which the host refused, by status code.
	EnvdRedirectsRefused CounterType = "orchestrator.sandbox.envd.redirects_refused"
	// EnvdCpuReport counts /init responses for VMs with spare vCPUs by the guest's
	// reported capacity outcome and by why the /init was sent (init: first start,
	// reinit after a checkpoint, or repeat). The report is diagnostic, not trusted for CPU limits.
	EnvdCpuReport CounterType = "orchestrator.sandbox.envd.cpu_report"

	// 2 MiB chunks the pre-pause envd heap collapse attempted, split by the
	// result attribute (collapsed|skipped): attempts = total, successful =
	// collapsed.
	EnvdCollapseChunks CounterType = "orchestrator.sandbox.envd.collapse.chunks"
	// Incremented by the balance_dirty_pages thread count at every 200 ms poll
	// for the lifetime of the process. rate() shows dirty-page throttle
	// intensity in real-time; 0 when no stalls are occurring.
	OrchestratorHostBalanceDirtyPagesThreads CounterType = "orchestrator.host.balance_dirty_pages.threads"

	// OrchestratorStatusOverrideRefusedCounterName counts the service status
	// overrides a node refused, by reason.
	OrchestratorStatusOverrideRefusedCounterName CounterType = "orchestrator.status.override.refused"

	OrchestratorSandboxKilledCounterName CounterType = "orchestrator.sandbox.killed"
	// OrchestratorSandboxCrashedCounterName counts sandbox executions that
	// ended with no recorded stop reason, labeled by cause. external_signal,
	// a kill the orchestrator did not send, is the one to alert on.
	// memory_handler_failed is a resumed sandbox whose memory could not be
	// served, hugepage exhaustion included; fault is Firecracker faulting.
	// uffd_copy_error=enomem picks out the crashes hugepage exhaustion
	// caused: the handler found no free hugepage to install a faulted page.
	// The guest causes come from Firecracker's own counters: guest_reset is
	// the guest resetting itself, a reboot or on Linux a kernel panic, which
	// the host cannot tell apart; guest_crash is a reset after a crash the
	// guest reported; guest_poweroff is a power-off, counted only with the
	// ACPI power-off device. clean_exit is the residue: Firecracker exiting 0
	// with none of those counted, such as on a triple fault, or an exit that
	// did not wait for its final counters and so missed one. An exit 0 whose
	// final counters were awaited and not read is unknown instead.
	OrchestratorSandboxCrashedCounterName CounterType = "orchestrator.sandbox.crashed"
	// OrchestratorSandboxGuestRebootsCounterName counts guest resets by what
	// the orchestrator did about them: rebooted in place, refused_loop and
	// refused_timeout (not admitted), reboot_failed, and flag_off, a reset
	// that stopped the sandbox because rebooting it in place is not enabled.
	// path is running for a live sandbox, start for a reset before envd
	// first answered on a create or resume.
	OrchestratorSandboxGuestRebootsCounterName CounterType = "orchestrator.sandbox.guest_reboots"
	// SandboxMemoryHotplugRefused counts starts and in-place reboots refused because their
	// memory hotplug region or memory request cannot run here, by reason and path; reason=firecracker is a
	// firecracker-versions line below the hotplug release.
	SandboxMemoryHotplugRefused CounterType = "orchestrator.sandbox.memory_hotplug.refused"
	// SandboxHugePagesRefused counts sandbox starts the node's hugepage pool
	// could not back, by stage: admission (refused before the start for want
	// of free pages) | guest_memory (mapping the guest memory failed), and
	// retry: true when a sandbox stopping on the node was returning pages, so
	// the start was refused for placement to retry here.
	SandboxHugePagesRefused CounterType = "orchestrator.sandbox.hugepages.refused"
	// SandboxMemoryResize counts starts that changed a sandbox's plugged memory, by how far
	// confirmation got (outcome), start_type and stage: start for the bounded wait inside the
	// start, background for the final outcome of a confirmation the start returned before.
	SandboxMemoryResize CounterType = "orchestrator.sandbox.memory_resize"
	// SandboxMemoryShrink counts starts asked to shrink a sandbox's memory, by outcome and
	// start_type (resume, cold_boot): reached, floor, partial, nothing_to_unplug,
	// envd_unsupported, envd_unavailable, firecracker_error, invalid_target, deadline,
	// cold_boot, and disabled when the node's shrinking is off and it ignored the request.
	SandboxMemoryShrink CounterType = "orchestrator.sandbox.memory_shrink"
	// SandboxMemoryShrinkRelease counts the background releases of unplugged slots' huge
	// pages after a shrink, by outcome: released, skipped, cancelled, unsettled or error.
	SandboxMemoryShrinkRelease CounterType = "orchestrator.sandbox.memory_shrink.release"
	// SandboxMemoryHotplugPluggedAboveRequested counts pauses that found more memory plugged than
	// the sandbox recorded asking for, which a sandbox never does unless that record was lost.
	SandboxMemoryHotplugPluggedAboveRequested CounterType = "orchestrator.sandbox.memory_hotplug.plugged_above_requested"
	// OrchestratorSandboxPauseAdmissionCounterName counts every snapshot-
	// admission decision. refused is the told-the-caller-to-retry rate;
	// ready_after_wait counts the grace paying off — their ratio tunes the
	// grace flag. The envd probe has its own outcomes: envd_healthy,
	// envd_unhealthy (refused) and envd_unhealthy_proceeded (the memory
	// snapshot was taken anyway and recorded as such); the two not-admitted
	// outcomes also carry cause, which envd_healthy never does.
	OrchestratorSandboxPauseAdmissionCounterName CounterType = "orchestrator.sandbox.pause_admission"
	// OrchestratorSandboxCheckpointCounterName counts Checkpoint RPCs by flow —
	// the denominator that makes the in_place-labeled duration histograms
	// cuttable as a ramp (what fraction went in-place, at what success rate).
	OrchestratorSandboxCheckpointCounterName CounterType = "orchestrator.sandbox.checkpoint"
	// OrchestratorFPRResumeCounterName counts free-page-reporting resume
	// outcomes after a CoW window paused reporting. Guest memory is hugetlb
	// with no swap and no memcg reclaim, so FPR discards are the ONLY
	// mechanism returning freed guest pages to the host: outcome="abandoned"
	// is lasting per-sandbox host-memory retention and the alertable signal
	// for a leaked pause.
	OrchestratorFPRResumeCounterName CounterType = "orchestrator.sandbox.fpr_resume"
	// Free-page-hinting drains and runs by phase (pre-pause, periodic) and outcome.
	OrchestratorFPHRunCounterName CounterType = "orchestrator.sandbox.fph.run"
	// Stops of hinting cycles the host stopped waiting for, by outcome.
	OrchestratorFPHStopCounterName CounterType = "orchestrator.sandbox.fph.stop"
	// Bytes FC discarded across completed drains and runs, by phase.
	OrchestratorFPHFreedCounterName CounterType = "orchestrator.sandbox.fph.freed_bytes"
	// Guests the periodic hinter latched as unable to hint, and released.
	OrchestratorFPHLatchCounterName CounterType = "orchestrator.sandbox.fph.latch"
	// OrchestratorEnvdVsockFallbackCounterName counts envd dials that tried vsock
	// and went over TCP instead.
	OrchestratorEnvdVsockFallbackCounterName CounterType = "orchestrator.sandbox.envd.vsock_fallback"
	// OrchestratorEnvdDialRaceCounterName counts envd dials whose vsock had not
	// connected within its head start, so TCP was dialed beside it, by the
	// transport that connected first.
	OrchestratorEnvdDialRaceCounterName CounterType = "orchestrator.sandbox.envd.dial_race"

	// OrchestratorSnapshotUploadFailedCounterName counts pause-snapshot uploads
	// that never landed durably (budget exhausted or a non-retryable error).
	// A non-zero rate means lost snapshots.
	OrchestratorSnapshotUploadFailedCounterName CounterType = "orchestrator.snapshot.upload.failed"

	// OrchestratorCheckpointChangeFootprintCounterName counts each per-pause
	// snapshot diff by file_type (memfile|rootfs) and whether it was clean
	// (dirty bytes at or below a small block-sized threshold). It is the
	// measurement that answers "how often is a checkpoint a no-op?" — the
	// per-dimension clean rate is the filesystem-only-downgrade / skip
	// opportunity on real traffic; the full-skip rate is both dimensions clean
	// on the same pause (join by sandbox/trace in the dashboard).
	OrchestratorCheckpointChangeFootprintCounterName CounterType = "orchestrator.sandbox.checkpoint.change_footprint"

	// OrchestratorTemplateCacheAncestorResolutionsCounterName counts each
	// ancestor build once per ancestor walk, by the path that resolved it
	// (verdict) and what landed in the child header's Builds map (resolution).
	// The memfile and rootfs mappings are walked separately, on each upload
	// attempt that reaches its header stage.
	OrchestratorTemplateCacheAncestorResolutionsCounterName CounterType = "orchestrator.templates.cache.ancestor_resolutions"

	// OrchestratorDeadStructureOutcomeCounterName counts every pass through
	// the drop site of a per-pause structure that outlives its readers, labeled
	// by structure and outcome: dropped (the flag cleared it), flag_off (the
	// flag kept it), none (there was nothing to drop) or, for the upload's
	// provisional header, misordered (the upload was created before the
	// snapshot was cached). Because every pass counts, a site that ran reads
	// nonzero whatever its flag says. The provisional header has two holders,
	// each with its own structure value. Templates and uploads with no
	// provisional header count none too, so none is not a per-pause count.
	OrchestratorDeadStructureOutcomeCounterName CounterType = "orchestrator.sandbox.snapshot.dead_structure_outcome"

	// OrchestratorDeadStructureBytesCounterName adds the size of a dropped
	// per-pause structure, or of one its flag kept, labeled by structure and
	// outcome: removed from its holder on dropped, kept on flag_off. It is not
	// the heap the drop saves, which also depends on how long the holder would
	// have kept it. upload_provisional_header adds none: its allocation is the
	// one template_provisional_header counts.
	OrchestratorDeadStructureBytesCounterName CounterType = "orchestrator.sandbox.snapshot.dead_structure_bytes"

	OrchestratorBlockCachePunchBytes CounterType = "orchestrator.block.cache.punch.bytes"

	OrchestratorBlockReadAheadBytes   CounterType = "orchestrator.block.readahead.bytes"
	OrchestratorBlockReadAheadStreams CounterType = "orchestrator.block.readahead.streams"

	// SandboxPauseFsQuiescedCounterName counts filesystem-only pauses by whether
	// the captured rootfs was frozen (quiesced=true, crash-consistent) vs a plain
	// sync fallback (quiesced=false). quiesced/total is the fraction of newly
	// minted fs-only snapshots that are safe to cold-boot / rewrite — the eligible
	// population for the offline envd upgrade built on top of this flag.
	SandboxPauseFsQuiescedCounterName CounterType = "orchestrator.sandbox.pause.fs_quiesced"

	// SandboxLifecycleUnstoppedCounterName counts sandbox lifecycles whose live-map
	// entry was reclaimed by the teardown cleanup chain rather than by an operation:
	// nobody marked the lifecycle stopping before the chain ran. Three teardowns
	// reach it — a guest exit or Firecracker death with no API teardown, a build
	// layer's bare deferred close, and an in-place checkpoint whose resume failed
	// and tore the sandbox down itself. Split by sandbox_type rather than filtered
	// to sandbox, because every successful build layer takes the same branch and
	// would otherwise dominate the bucket; dropping builds instead would make "the
	// build tree stopped reaching this" indistinguishable from "the build tree is
	// fine". It is a lower bound, never a total: the live map is in-process, so a
	// lifecycle spanning an orchestrator restart is never counted.
	SandboxLifecycleUnstoppedCounterName CounterType = "orchestrator.sandbox.lifecycle.unstopped"

	// SandboxResumeWPModeCounterName counts sandbox resumes by the write-protect
	// tracking mode the resume chose (mode=sync|async, the use-sync-wp flag
	// decision). This is the denominator for every sync-WP burn-in signal:
	// wp_resolve rates and dirty-divergence readings only come from mode=sync
	// sandboxes, so without this counter the fleet's sync coverage — and
	// whether an error rate is "all sync sandboxes" or "one loud one" — is
	// invisible.
	SandboxResumeWPModeCounterName CounterType = "orchestrator.sandbox.resume.wp_mode"

	// OrchestratorEnvdUpgradeAttempts counts resume-time envd live-upgrade
	// attempts, by result (success|delivery_failed|not_ready|panic) and
	// from_version/to_version. success/total is the rollout success rate;
	// attempts/resumes is the fire rate.
	OrchestratorEnvdUpgradeAttempts CounterType = "orchestrator.envd.upgrade.attempts"
	// OrchestratorEnvdUpgradeGated counts resumes the envd-upgrade-target flag
	// targeted but a gate declined, by reason — a silent no-op worth watching during
	// a ramp. The reasons are the resolver's and the gates' own vocabulary; read them
	// off `sum by (reason)` rather than from a list here, which would go stale.
	OrchestratorEnvdUpgradeGated CounterType = "orchestrator.envd.upgrade.gated"
	// OrchestratorEnvdBinaryCacheReads counts LOOKUPS of the host envd binary on
	// the resume path, by what the lookup found (hit|miss) and which upgrade path
	// asked (live|offline). Exactly one per resolution, so hit/total is the cache's
	// effectiveness. A standing "miss" means warms are not landing -- pair it with
	// binary_cache.warms{result="failed"} to see why.
	OrchestratorEnvdBinaryCacheReads CounterType = "orchestrator.envd.binary_cache.reads"
	// OrchestratorEnvdBinaryCacheDeliveries counts what a caller actually read, by
	// outcome (copy|stale). Separate from reads because its denominator is
	// different: only resolutions that go on to read the bytes reach it, and
	// counting both on one series would make hit/total exceed the number of
	// resolutions. "copy" is the cached file, which is the only thing an upgrade
	// ever delivers -- an upgrade whose binary is not cached is deferred rather than
	// served from the mount. "stale" is a refusal: the copy that carried the
	// resolved version was gone by delivery, so the read was skipped rather than
	// satisfied from a source whose bytes were never verified against it.
	OrchestratorEnvdBinaryCacheDeliveries CounterType = "orchestrator.envd.binary_cache.deliveries"
	// OrchestratorEnvdBinaryCacheWarms counts attempts to populate the host envd
	// binary cache, by result. Almost all of them are the background warmer's; the
	// exception is a lookup whose own source stat failed, which is reported here
	// rather than by the warm it makes no sense to spawn. "ok" means the binary is cached afterwards;
	// "superseded" that the warm completed but a promotion during it left nothing to
	// publish, which needs no retry because the next miss warms the new generation;
	// "suppressed" that the post-failure backoff declined to copy, and clears within
	// the minute; "pinned" that these exact bytes have already been judged unusable,
	// which lasts until a promotion changes them; "already_warming" that a warm of
	// the same bytes was already in flight; "bad_target" that the bytes copied but
	// would not run, which is a property of the promoted binary rather than of this
	// node; "failed" that it genuinely could not copy.
	//
	// "already_warming" rising while "ok" stays flat is a source that has stopped
	// answering mid-copy: the slot is held by a read that is not finishing, which no
	// other series can tell apart from a node that has simply not warmed yet.
	//
	// "bad_target" is the one to alert on. With the cache enabled the resolver never
	// probes the source, so a truncated or corrupt promotion is detectable here and
	// nowhere else -- at the upgrade call sites it arrives as the same
	// gated{reason="binary_not_cached"} a node that merely has not warmed yet emits.
	OrchestratorEnvdBinaryCacheWarms CounterType = "orchestrator.envd.binary_cache.warms"
	// OrchestratorEnvdUpgradeHandover counts live-upgrade handover items by item
	// (proc|retained|watcher|env_vars) and result (ok|failed), reported back by the new
	// envd on /init. failed/(ok+failed) is the handover error rate — the
	// fleet-visible signal (otherwise only logged in-guest) that the new envd
	// dropped or degraded something it re-adopted across the swap.
	OrchestratorEnvdUpgradeHandover CounterType = "orchestrator.envd.upgrade.handover"

	// EnvdDefaultsApplied counts MEMORY RESUMES by where the default user the orchestrator
	// sent came from, so the derivation has a positive engagement signal rather than an
	// inferred one: a derivation that produced nothing and one that never ran read
	// identically on a dashboard.
	//
	// Resumes, not starts: the cold-boot path does its own reconstruction and is not
	// counted here. Split by sandbox_type, because a build's own internal resumes go
	// through the same path and are not customer sandbox starts.
	EnvdDefaultsApplied CounterType = "orchestrator.envd.defaults.applied"
	// EnvdDefaultsMismatch counts /init responses where the defaults envd reports as
	// EFFECTIVE differ from what the orchestrator sent, by field. Zero is the only
	// acceptable steady state: a non-zero value means a sandbox is resolving requests
	// against an identity nobody asked for. Note the header is written inside a guest,
	// so a single hostile or broken sandbox can hold this above zero; investigate via
	// the per-sandbox error log rather than treating the aggregate as authoritative.
	EnvdDefaultsMismatch CounterType = "orchestrator.envd.defaults.mismatch"
	// EnvdDefaultsWorkdirWithheld counts MEMORY RESUMES where the template recorded a
	// default workdir the orchestrator could not prove the build sent, so it was not
	// re-sent — the same event EnvdDefaultsApplied counts, so the two divide. An
	// UPPER BOUND on the population that keeps the wrong working directory after a live
	// upgrade: a workdir equal to the resolved user's home is withheld to no effect, and
	// whether it coincides cannot be decided outside the guest.
	EnvdDefaultsWorkdirWithheld CounterType = "orchestrator.envd.defaults.workdir_withheld"
	// EnvdDefaultsBuiltinFallback counts /init responses where envd reports it was never
	// told which user to run as, so it is serving the value it was compiled with. This is
	// the REALIZED loss, and the only signal that can observe one: a mismatch cannot,
	// because envd stores exactly what /init sent it and then reports that field back.
	//
	// Split by whether a user was sent, and by sandbox type. sent=true is a defect at any
	// type, because a delivered user must never read back as never-told. sent=false is only
	// about the population at risk at sandbox_type="sandbox": the build tree starts its own
	// sandboxes with no default user configured, on the host envd, so it lands in
	// sent=false from the first day of the rollout and would otherwise dominate the bucket.
	EnvdDefaultsBuiltinFallback CounterType = "orchestrator.envd.defaults.builtin_fallback"

	// OrchestratorEnvdOfflineUpgradeAttempts counts every OFFLINE envd upgrade
	// OUTCOME on the cold boot of a filesystem-only snapshot — not only the ones that
	// reach the rootfs binary swap — by result and from_version/to_version:
	//
	//	success | swap_failed | unrecoverable | envd_too_large | envd_missing | stat_unparseable
	//	    the swap ran, or the rootfs itself declined it (see rootfs.SwapEnvdBinary)
	//	not_quiesced
	//	    an upgrade was wanted, but the snapshot's rootfs was not frozen at pause,
	//	    so it must not be rewritten
	//	same_version
	//	    already on the target
	//	not_staged | downgrade | invalid_target | getversion_failed | binary_not_cached
	//	    the resolver refused or deferred the configured target
	//	source_stalled
	//	    the host mount did not answer the target's stat in time
	//	copy_vanished
	//	    a version was resolved and the copy carrying it was then retired, before
	//	    anything was written to the rootfs
	//
	// Every no-op except flag-off is counted, so the eligible population adds up.
	// Flag-off is deliberately absent: it is the whole filesystem-only population
	// minus the rest, already available as sandbox.create.duration{fs_only="true"}.
	// to_version is empty on the resolver's refusals — it has no target to name.
	//
	// On result=success a refire label says whether the rootfs ALREADY held the target
	// bytes. from_version cannot answer that on its own: it is a claim read off the
	// snapshot record, and the swap keys on that record without ever advancing it, so
	// an already-upgraded snapshot resolves the same upgrade on every cold boot and
	// rewrites identical bytes while reporting the same from_version as a genuine
	// upgrade. refire="false" is the count that actually moved sandboxes. The label is
	// absent on every other result, where nothing was compared.
	OrchestratorEnvdOfflineUpgradeAttempts CounterType = "orchestrator.envd.offline_upgrade.attempts"

	// OrchestratorFsRecoveryRuns counts every pre-boot filesystem-recovery
	// decision on a cold boot, by result and trigger. Recovery is journal replay
	// only (`e2fsck -p -E journal_only`), so the results are:
	//
	//	skipped_quiesced
	//	    the rootfs was frozen at pause; nothing to replay
	//	replayed
	//	    the journal was replayed (or regenerated, or there was nothing to do);
	//	    the fs is mountable and the boot proceeded — the expected outcome for
	//	    the admitted population, NOT a corruption signal. The reason label
	//	    splits it: journal_replayed (the superblock's needs_recovery bit was
	//	    set before the run, or e2fsck applied a repair), nothing_to_do (the
	//	    bit was clear), replay_unknown (the superblock could not be read).
	//	failed_operational
	//	    the run did not complete a clean replay AND e2fsck may have opened the
	//	    device (an e2fsck non-replay exit, or a timeout that could have killed it
	//	    mid-write). Fail closed — the start failed — but always retryable on
	//	    another node, never a permanent snapshot verdict (its exit codes cannot
	//	    tell an unmountable filesystem apart from a transient fault).
	//	failed_open
	//	    recovery could not run AND e2fsck provably never opened the device (the
	//	    jail could not launch it, or the host cannot exec e2fsck), so the disk is
	//	    what a flag-off cold boot would mount and the guest kernel replays the
	//	    journal itself. The boot proceeded. A host-image signal — a non-trivial
	//	    rate means the recovery tooling is broken fleet-wide (roll back), even
	//	    though sandboxes still boot.
	//
	// A bounded "reason" attribute sub-labels each result so a ramp can act on it
	// from a dashboard instead of grepping create-failure logs:
	//
	//	replayed:         nothing_to_do (no replay needed) | journal_replayed
	//	                  (journal applied) — the efficacy split
	//	failed_operational: timeout (Go deadline fired mid-run) | killed (the unit was
	//	                  signalled mid-run — exit -1 or 128+N; OOM, RuntimeMaxSec,
	//	                  external stop; NOT a tooling failure) | e2fsck_4 | e2fsck_8 |
	//	                  e2fsck_other (e2fsck's
	//	                  own non-replay exits — an unreplayable snapshot, expected and
	//	                  small) | no_sentinel (ran but lost its result, or the pre-launch
	//	                  device guard)
	//	failed_open:      launcher_failure (the unit failed to START — e2fsck never ran) |
	//	                  exec_failure (126/127: the host could not exec e2fsck) —
	//	                  both host-image regressions, roll back
	//	skipped_quiesced: quiesced
	//
	// It never carries a raw exit code or any tenant-influenced bytes.
	//
	// trigger separates the two admitted populations: "rescue" (the request
	// demanded a filesystem boot of a memory snapshot) vs "legacy_fs_only"
	// (a filesystem-only snapshot whose pause fell back to sync).
	OrchestratorFsRecoveryRuns CounterType = "orchestrator.sandbox.fs_recovery.runs"

	// OrchestratorFsRecoveryToolingUnsupported fires once per orchestrator process
	// when the host e2fsck does not accept `-E journal_only` (probed against a
	// nonexistent device, so it reads no filesystem). Expected to be flat zero: node
	// images ship an e2fsprogs that has supported the option for years. A non-zero
	// fleet sum means some node's tooling silently no-ops recovery (the guest kernel
	// still replays at mount, so boots are unaffected) — a signal to fix that image,
	// not a per-sandbox failure.
	OrchestratorFsRecoveryToolingUnsupported CounterType = "orchestrator.sandbox.fs_recovery.tooling_unsupported"

	// TemplateBuildCmdlineArgs counts template builds by the guest kernel command line
	// parameters they actually booted with, after parsing and validation. This is the
	// engagement signal for the per-team cmdline-variant flag: a non-zero rate on a
	// non-empty label is proof builds ran the path, which is what the flag
	// reading "on" in the feature-flag service does not tell you. Zero here while the
	// flag is targeted is the alarm that the opt-in is silently inert. Because it
	// records what was APPLIED, a rejected fragment shows up as the empty label rather
	// than as the parameters that were asked for.
	TemplateBuildCmdlineArgs CounterType = "orchestrator.template.build.cmdline_args"

	// TemplateBuildCPUTemplate counts template builds by the digest of the CPU template
	// applied (empty for none) and by result: applied, rejected (the flag's template was
	// unusable and the build fell back to none) or none (the flag sets no template).
	TemplateBuildCPUTemplate CounterType = "orchestrator.template.build.cpu_template"
	// TemplateBuildVcpuSizing counts the VM sizing builds request, before they run;
	// template.build.result says what they built.
	TemplateBuildVcpuSizing CounterType = "orchestrator.template.build.vcpu_sizing"
	// TemplateBuildMemorySizing counts the memory sizing builds request, once per request before
	// they run; result is absent|equal|resizable|rejected, and a rejection carries its reason.
	TemplateBuildMemorySizing CounterType = "orchestrator.template.build.memory_sizing"

	// PauseResumePrefetchHarvestAttempts counts pause-resume prefetch harvest
	// attempts, by result and path; counterDesc holds the result vocabulary. The
	// throwaway is absent from Prometheus otherwise (registration-skip), so this
	// is the harvest-activity / failure-rate signal.
	PauseResumePrefetchHarvestAttempts CounterType = "orchestrator.sandbox.pause_resume_prefetch.harvest.attempts"
	// Harvest throwaways whose held envd /init was served a 204, by whether envd skipped
	// the thaw.
	PauseResumePrefetchHarvestThaw CounterType = "orchestrator.sandbox.pause_resume_prefetch.harvest.thaw"

	ApiRedisStoragePublisherPublished CounterType = "api.redis_storage.publisher.published"
	ApiRedisStoragePublisherDropped   CounterType = "api.redis_storage.publisher.dropped"

	// ApiRedisStorageExpirationIndexHealed counts sandboxes the healer re-added
	// to the global expiration index. Healthy steady state is zero; a sustained
	// non-zero rate means expiration index writes are being lost and sandboxes
	// would otherwise become invisible to the evictor (immortal).
	ApiRedisStorageExpirationIndexHealed CounterType = "api.redis_storage.expiration_index.healed"
	// ApiRedisStorageExpirationIndexSwept counts members removed from the
	// global expiration index by the evictor scan
	// (reason=orphan|dead_execution|invalid).
	ApiRedisStorageExpirationIndexSwept CounterType = "api.redis_storage.expiration_index.swept"
	// ApiRedisStorageExpirationIndexRescored counts live members whose index
	// score drifted from the stored EndTime and were re-scored by the evictor
	// scan. Sustained non-zero rate means score updates are being lost.
	ApiRedisStorageExpirationIndexRescored CounterType = "api.redis_storage.expiration_index.rescored"
	// ApiRedisStorageExpirationIndexDeferred counts expired members the
	// evictor scan moved out of its window because their sandbox is still in
	// a transition. A sustained high rate means transitions pile up at the
	// front of the index, e.g. evictions near their concurrency limit.
	ApiRedisStorageExpirationIndexDeferred CounterType = "api.redis_storage.expiration_index.deferred"
	// ApiRedisScriptCalls counts the sandbox store's Lua script runs by script
	// and outcome (ok|error). The store's load is mostly EVALSHA, which names
	// no script; this does. A nil reply is a result, so it counts as ok.
	ApiRedisScriptCalls CounterType = "api.redis.script.calls"
	// Sandbox store: the healer's index repairs, writes that gave up after
	// their retries, and the cluster errors the store's commands hit.
	ApiRedisStorageIndexHeal      CounterType = "api.redis_storage.index_heal"
	ApiRedisStorageWriteAnomalies CounterType = "api.redis_storage.write_anomalies"
	ApiRedisStorageErrors         CounterType = "api.redis_storage.errors"

	// ClientProxyResumeFlightCounterName counts callers of the per-sandbox
	// resume flight by role (leader|joiner|none) and result
	// (served|error|canceled); none is a caller that joined no flight.
	ClientProxyResumeFlightCounterName CounterType = "client_proxy.resume.flight.total"
	// ClientProxyResumeParkingRejectedCounterName counts callers shed with a
	// 503 because the parking lot was full when their flight first retried.
	ClientProxyResumeParkingRejectedCounterName CounterType = "client_proxy.resume.parking.rejected"
	// ClientProxyProbeCounterName counts the sandbox probe requests the
	// client proxy answered, by answer
	// (found|claimed|not_found|unknown|canceled).
	ClientProxyProbeCounterName CounterType = "client_proxy.probe.count"
	ClientProxySandboxAbsent    CounterType = "client_proxy.sandbox.absent"
)

const (
	ApiOrchestratorSbxCreateSuccess ObservableCounterType = "api.orchestrator.sandbox.create.success"
	ApiOrchestratorSbxCreateFailure ObservableCounterType = "api.orchestrator.sandbox.create.failure"

	OrchestratorHostPressureStall ObservableCounterType = "orchestrator.host.pressure.stall"
	OrchestratorHostReclaimStalls ObservableCounterType = "orchestrator.host.reclaim.stalls"
	OrchestratorHostReclaimPages  ObservableCounterType = "orchestrator.host.reclaim.pages"
	OrchestratorHostInterrupts    ObservableCounterType = "orchestrator.host.interrupts"
)

const (
	OrchestratorSandboxCountMeterName            ObservableUpDownCounterType = "orchestrator.env.sandbox.running"
	OrchestratorSandboxNetworkModeCountMeterName ObservableUpDownCounterType = "orchestrator.sandbox.running.by_network_mode"

	OrchestratorBlockCachePunchInflight ObservableUpDownCounterType = "orchestrator.block.cache.punch.inflight"
	OrchestratorBlockReadAheadInflight  ObservableUpDownCounterType = "orchestrator.block.readahead.inflight"

	ClientProxyServerConnectionsMeterCounterName ObservableUpDownCounterType = "client_proxy.proxy.server.connections.open"
	ClientProxyPoolConnectionsMeterCounterName   ObservableUpDownCounterType = "client_proxy.proxy.pool.connections.open"
	ClientProxyPoolSizeMeterCounterName          ObservableUpDownCounterType = "client_proxy.proxy.pool.size"
	ClientProxyResumeParkingActiveName           ObservableUpDownCounterType = "client_proxy.resume.parking.active"

	OrchestratorProxyServerConnectionsMeterCounterName ObservableUpDownCounterType = "orchestrator.proxy.server.connections.open"
	OrchestratorProxyPoolConnectionsMeterCounterName   ObservableUpDownCounterType = "orchestrator.proxy.pool.connections.open"
	OrchestratorProxyPoolSizeMeterCounterName          ObservableUpDownCounterType = "orchestrator.proxy.pool.size"

	BuildCounterMeterName       ObservableUpDownCounterType = "api.env.build.running"
	EvictionsRunningCounterName ObservableUpDownCounterType = "api.evictor.evictions.running"

	TCPFirewallActiveConnections ObservableUpDownCounterType = "orchestrator.tcpfirewall.connections.active"

	ApiRedisStoragePublisherQueueDepth ObservableUpDownCounterType = "api.redis_storage.publisher.queue.depth"
)

const (
	SandboxCpuUsedGaugeName GaugeFloatType = "e2b.sandbox.cpu.used"
)

const (
	// Build timing histograms
	FPHRunDurationName              HistogramType = "orchestrator.sandbox.fph.duration"
	FPHStopDurationName             HistogramType = "orchestrator.sandbox.fph.stop.duration"
	FPHRunFaultsName                HistogramType = "orchestrator.sandbox.fph.run.faults"
	BuildDurationHistogramName      HistogramType = "template.build.duration"
	BuildPhaseDurationHistogramName HistogramType = "template.build.phase.duration"
	BuildStepDurationHistogramName  HistogramType = "template.build.step.duration"

	NetworkSlotReturnDurationName       HistogramType = "orchestrator.network.slot.return.duration"
	NetworkEgressRetirementDurationName HistogramType = "orchestrator.network.egress.retirement.duration"

	OrchestratorBlockCachePunchDuration HistogramType = "orchestrator.block.cache.punch.duration"
	OrchestratorBlockCacheCloseDuration HistogramType = "orchestrator.block.cache.close.duration"
	OrchestratorUploadFrameBudgetWait   HistogramType = "orchestrator.storage.upload.frames.wait"

	OrchestratorPrefetchBufferWaitDuration HistogramType = "orchestrator.sandbox.uffd.prefetch.buffers.wait_duration"

	// Sandbox timing histograms
	OrchestratorSandboxCreateDurationName HistogramType = "orchestrator.sandbox.create.duration"
	WaitForEnvdDurationHistogramName      HistogramType = "orchestrator.sandbox.envd.init.duration"
	// SandboxMemoryResizeWaitHistogramName is how long a start that changed its plugged memory
	// waited for it to be confirmed, by outcome and start_type.
	SandboxMemoryResizeWaitHistogramName HistogramType = "orchestrator.sandbox.memory_resize.wait"
	// SandboxMemoryResizePlugHistogramName and SandboxMemoryResizeConfirmHistogramName split that
	// wait: until Firecracker reported the requested memory plugged, and from then until envd
	// confirmed it, by outcome and start_type.
	SandboxMemoryResizePlugHistogramName    HistogramType = "orchestrator.sandbox.memory_resize.plug"
	SandboxMemoryResizeConfirmHistogramName HistogramType = "orchestrator.sandbox.memory_resize.confirm"
	// SandboxMemoryShrinkDurationHistogramName is how long a start's shrink took, by outcome
	// and phase: envd, unplug, settle, limit, and total.
	SandboxMemoryShrinkDurationHistogramName HistogramType = "orchestrator.sandbox.memory_shrink.duration"
	// SandboxMemoryShrinkUnpluggedHistogramName is how much memory a shrink unplugged, and
	// SandboxMemoryShrinkShortfallHistogramName how much it kept above the size asked for,
	// both by outcome.
	SandboxMemoryShrinkUnpluggedHistogramName HistogramType = "orchestrator.sandbox.memory_shrink.unplugged"
	SandboxMemoryShrinkShortfallHistogramName HistogramType = "orchestrator.sandbox.memory_shrink.shortfall"
	// SandboxMemoryShrinkReclaimedHistogramName is how much page cache envd reclaimed for a
	// shrink.
	SandboxMemoryShrinkReclaimedHistogramName HistogramType = "orchestrator.sandbox.memory_shrink.reclaimed"
	// SandboxMemoryShrinkMappedUnfitHistogramName is how much of the guest's mapped page cache a
	// shrink left no room for beside what its workload uses, by outcome; a process touching it
	// faults it back in from disk.
	SandboxMemoryShrinkMappedUnfitHistogramName HistogramType = "orchestrator.sandbox.memory_shrink.mapped_unfit"
	// SandboxMemoryShrinkReleasedHistogramName and SandboxMemoryShrinkReleaseDurationHistogramName
	// are how many bytes of huge pages a release gave back to the node and how long it took,
	// by outcome.
	SandboxMemoryShrinkReleasedHistogramName        HistogramType = "orchestrator.sandbox.memory_shrink.release.size"
	SandboxMemoryShrinkReleaseDurationHistogramName HistogramType = "orchestrator.sandbox.memory_shrink.release.duration"
	EnvdInitTimestampAgeHistogramName               HistogramType = "orchestrator.sandbox.envd.init.timestamp_age"
	EnvdInitClockCorrectionHistogramName            HistogramType = "orchestrator.sandbox.envd.init.clock_correction"
	GuestSyncDurationHistogramName                  HistogramType = "orchestrator.sandbox.guest_sync.duration"
	PauseDurationHistogramName                      HistogramType = "orchestrator.sandbox.pause.duration"
	GuestRebootDurationHistogramName                HistogramType = "orchestrator.sandbox.guest_reboot.duration"
	SnapshotProcessMemoryDurationName               HistogramType = "orchestrator.sandbox.snapshot.process_memory.duration"
	SnapshotProcessRootfsDurationName               HistogramType = "orchestrator.sandbox.snapshot.process_rootfs.duration"
	SnapshotRootfsSealDurationName                  HistogramType = "orchestrator.sandbox.snapshot.rootfs_seal.duration"
	SnapshotGuestFreezeDurationName                 HistogramType = "orchestrator.sandbox.snapshot.guest_freeze.duration"
	CheckpointDurationName                          HistogramType = "orchestrator.sandbox.checkpoint.duration"
	SnapshotMemorySealDurationName                  HistogramType = "orchestrator.sandbox.snapshot.memory_seal.duration"

	// OrchestratorSandboxExecutionDurationName is one sample per Firecracker
	// run, so a sandbox that is paused and resumed records one per run.
	OrchestratorSandboxExecutionDurationName HistogramType = "orchestrator.sandbox.execution.duration"

	// OrchestratorEnvdUpgradeDurationName is the wall-time of a resume-time envd
	// live-upgrade (delivery + trigger + WaitForEnvd) = overhead added to the
	// resume. Labeled by result.
	OrchestratorEnvdUpgradeDurationName HistogramType = "orchestrator.envd.upgrade.duration"
	// OrchestratorEnvdUpgradePhaseDurationName splits that wall-time by phase
	// (resolve|deliver|ready). deliver and ready have INDEPENDENT budgets (30 s
	// and 15 s) and the combined histogram above cannot say which one a slow
	// upgrade is approaching, so a delivery running past its own deadline has to
	// be reconstructed from log timestamps. resolve is not in the combined
	// histogram at all -- it runs before it starts timing -- yet it is the largest
	// cost on a cold node, because probing the target's version execs the binary
	// off a network filesystem, which demand-pages it in small reads. Labeled by
	// phase and result.
	OrchestratorEnvdUpgradePhaseDurationName HistogramType = "orchestrator.envd.upgrade.phase.duration"

	// OrchestratorEnvdOfflineUpgradeDurationName is the wall-time of the offline
	// rootfs envd swap (jailed debugfs), recorded once per swap attempt. Catches
	// pathological rewrites; the swap runs in the cold-boot PreBootFn, so it adds
	// directly to resume latency.
	OrchestratorEnvdOfflineUpgradeDurationName HistogramType = "orchestrator.envd.offline_upgrade.duration"

	// OrchestratorEnvdBinaryCacheSourceStatDurationName is the wall-time of the
	// resume path's stat of the host envd binary on its mount, recorded when the
	// stat returns -- healthy or not, and including stats every lookup had already
	// given up on. Its tail is what the lookup's stat budget is set against.
	OrchestratorEnvdBinaryCacheSourceStatDurationName HistogramType = "orchestrator.envd.binary_cache.source_stat.duration"

	// OrchestratorFsRecoveryDurationName is the wall-time of the jailed pre-boot
	// journal-replay run on a cold boot, recorded for every outcome the run reaches
	// (replayed/failed_operational) — only skipped_quiesced,
	// which never runs e2fsck, has no duration sample. Replay is journal-bounded, so
	// this should stay sub-second even on large filesystems. Labeled like
	// OrchestratorFsRecoveryRuns.
	OrchestratorFsRecoveryDurationName HistogramType = "orchestrator.sandbox.fs_recovery.duration"

	// Pre-pause envd heap collapse round-trip duration (the pause-path cost of
	// POST /collapse: network plus envd's madvise work), recorded once per pause
	// when the collapse-envd-heap flag is on.
	EnvdCollapseDurationHistogramName HistogramType = "orchestrator.sandbox.envd.collapse.duration"

	// Background memfile dedup latency: provisional header creation at pause to
	// the durable-header swap. Recorded once per swap; no attributes.
	OrchestratorSandboxMemfileDedupDurationName HistogramType = "orchestrator.sandbox.memfile_dedup.duration"

	// How long snapshot admission actually waited whenever it waited, labeled
	// by outcome (ready_after_wait/refused only).
	OrchestratorSandboxPauseAdmissionWaitDurationName HistogramType = "orchestrator.sandbox.pause_admission.wait.duration"

	// How long a start waited for one of the node's start slots (the
	// MaxStartingInstancesPerNode semaphore), one sample per acquire attempt,
	// labeled by kind (create|resume|checkpoint|harvest) and outcome
	// (acquired|cancelled|refused). A create never waits -- it takes a slot or
	// is refused at once -- so its samples are zero and only its count reads;
	// the other kinds wait up to the acquire timeout, and cancelled is that
	// timeout or the caller's context ending the wait.
	OrchestratorSandboxStartGateWaitDurationName HistogramType = "orchestrator.sandbox.start_gate.wait.duration"

	// Pause-resume prefetch harvest cost, recorded once per harvest attempt.
	// duration is the SLOT-HOLD cost alone — the throwaway resume, its trace
	// collection and its reap — which is what the harvest-timeout flag caps.
	// persist_wait is the separate, resource-free wait on the in-flight snapshot
	// upload that the mapping has to be written after; keeping it out of duration
	// is what lets "harvests at the timeout" stay a meaningful signal.
	// pages is the harvested trace size (distinct 2 MiB blocks), recorded only on
	// success, so its bottom bucket surfaces the empty-trace (idle-at-pause) rate.
	PauseResumePrefetchHarvestDurationName     HistogramType = "orchestrator.sandbox.pause_resume_prefetch.harvest.duration"
	PauseResumePrefetchHarvestPagesName        HistogramType = "orchestrator.sandbox.pause_resume_prefetch.harvest.pages"
	PauseResumePrefetchSealWaitDurationName    HistogramType = "orchestrator.sandbox.pause_resume_prefetch.seal_wait.duration"
	PauseResumePrefetchPersistWaitDurationName HistogramType = "orchestrator.sandbox.pause_resume_prefetch.persist_wait.duration"

	// Sandbox startup working-set histograms: demand-fault pages/bytes a guest
	// needed to reach a successful envd init, recorded once per start. Sampled
	// per start (not per fault), so histogram_quantile yields per-sandbox
	// percentiles.
	EnvdFreezeDurationHistogramName   HistogramType = "orchestrator.sandbox.envd.freeze.duration"
	EnvdFreezeSweepHistogramName      HistogramType = "orchestrator.sandbox.envd.freeze.sweep"
	EnvdFreezeWaitHistogramName       HistogramType = "orchestrator.sandbox.envd.freeze.wait"
	EnvdFreezeVisitedHistogramName    HistogramType = "orchestrator.sandbox.envd.freeze.visited"
	EnvdFreezeAuditHistogramName      HistogramType = "orchestrator.sandbox.envd.freeze.audit"
	EnvdFreezeCgroupsHistogramName    HistogramType = "orchestrator.sandbox.envd.freeze.cgroups"
	EnvdUnfreezeDurationHistogramName HistogramType = "orchestrator.sandbox.envd.unfreeze.duration"
	// EnvdFsthawDurationHistogramName is one sample per thaw attempt after an
	// in-place resume of a filesystem-only checkpoint; the last failed attempt
	// is followed by the sandbox being torn down.
	EnvdFsthawDurationHistogramName HistogramType = "orchestrator.sandbox.envd.fsthaw.duration"
	// Memory protection configured on the guest envd's cgroup chain, as envd reports it
	// on /init, recorded at most once per start (when the first /init's header decodes):
	// kind=request is envd's own memory.min, kind=floor the minimum over the chain below
	// the root. In MiB, the unit the template renders the protection in, so the two compare
	// without conversion; the truncation that costs is a setting below 1 MiB, which records
	// as 0. Capped at the sandbox's RAM, so that one unbounded request cannot cost the whole
	// series its bucket resolution: the exporter aggregates every histogram as base-2
	// exponential at a scale it lowers only to fit the observed range, and discards
	// per-instrument boundaries, so the range the series spans is the resolution every
	// sample in it gets.
	EnvdMemoryProtectionHistogramName   HistogramType = "orchestrator.sandbox.envd.memory.protection"
	UffdStartupPagesHistogramName       HistogramType = "orchestrator.sandbox.uffd.startup.pages"
	UffdStartupSourcePagesHistogramName HistogramType = "orchestrator.sandbox.uffd.startup.source_pages"
	UffdStartupBytesHistogramName       HistogramType = "orchestrator.sandbox.uffd.startup.bytes"

	// Demand faults a guest needed after its start, per window since envd init.
	UffdPostStartPagesHistogramName           HistogramType = "orchestrator.sandbox.uffd.post_start.pages"
	UffdPostStartSourcePagesHistogramName     HistogramType = "orchestrator.sandbox.uffd.post_start.source_pages"
	UffdPostStartServeTimeHistogramName       HistogramType = "orchestrator.sandbox.uffd.post_start.serve_time"
	UffdPostStartSourceServeTimeHistogramName HistogramType = "orchestrator.sandbox.uffd.post_start.source_serve_time"

	// TCP Firewall histograms
	TCPFirewallConnectionDurationHistogramName    HistogramType = "orchestrator.tcpfirewall.connection.duration"
	TCPFirewallConnectionsPerSandboxHistogramName HistogramType = "orchestrator.tcpfirewall.connections.per_sandbox"

	// Ingress proxy histograms
	IngressProxyConnectionDurationHistogramName    HistogramType = "orchestrator.proxy.connection.duration"
	IngressProxyConnectionsPerSandboxHistogramName HistogramType = "orchestrator.proxy.connections.per_sandbox"

	// ClientProxyResumeParkingWaitDurationName is how long a request waited
	// in the parking lot, labeled by outcome
	// (served|budget_exhausted|canceled|error).
	ClientProxyResumeParkingWaitDurationName HistogramType = "client_proxy.resume.parking.wait.duration"
)

const (
	// Build result counters
	BuildResultCounterName      CounterType = "template.build.result"
	BuildCacheResultCounterName CounterType = "template.build.cache.result"

	// TCP Firewall counters
	TCPFirewallConnectionsTotal CounterType = "orchestrator.tcpfirewall.connections.total"
	TCPFirewallErrorsTotal      CounterType = "orchestrator.tcpfirewall.errors.total"
	TCPFirewallDecisionsTotal   CounterType = "orchestrator.tcpfirewall.decisions.total"

	// Ingress proxy counters
	IngressProxyConnectionsBlockedTotal CounterType = "orchestrator.proxy.connections.blocked.total"
	IngressProxyPortRefused             CounterType = "orchestrator.proxy.port.refused"

	// cmux counters
	CmuxErrorsTotal CounterType = "orchestrator.cmux.errors.total"

	// Sandbox routing record counters (result=ok/error)
	RoutingPublishTotal CounterType = "orchestrator.routing.publish.total"
	RoutingDeleteTotal  CounterType = "orchestrator.routing.delete.total"

	// Firecracker net counters — global totals, no sandbox_id (low cardinality).
	// All carry a direction=tx/rx attribute. Per-sandbox distributions are histograms below.
	SandboxFCNetFails         CounterType = "orchestrator.sandbox.fc.net.fails"
	SandboxFCNetNoAvailBuffer CounterType = "orchestrator.sandbox.fc.net.no_avail_buffer"
	SandboxFCNetTapIOFails    CounterType = "orchestrator.sandbox.fc.net.tap_io_fails"

	// Firecracker block counters — global totals, no sandbox_id (low cardinality).
	// Carry a direction=read/write attribute where applicable.
	SandboxFCBlockFails         CounterType = "orchestrator.sandbox.fc.block.fails"
	SandboxFCBlockNoAvailBuffer CounterType = "orchestrator.sandbox.fc.block.no_avail_buffer"

	// SandboxFCSnapshotLoadFailures counts snapshot loads Firecracker refused,
	// by reason. A refused load makes its template unusable rather than slow:
	// the sandbox cannot start on any host that reads the same snapshot, so
	// every attempt fails and the caller sees an error. Until this counter,
	// such a failure was visible only as success=false on
	// orchestrator.sandbox.create.duration, indistinguishable from an envd
	// timeout, and otherwise only in the Firecracker log line.
	//
	// reason is bounded and never carries the fault text itself, which is
	// influenced by snapshot contents:
	//   vcpu_msr        the snapshot carries an MSR the reading host's kernel
	//                   will not accept — a kernel difference, not a CPU one.
	//   vcpu_other      vCPU restore failed for any other reason.
	//   missing_file    a file the load opens does not exist (ENOENT): the
	//                   snapshot file removed under a starting sandbox, or a
	//                   memory backing file.
	//   bad_request     every other refusal, and where an unclassified fault
	//                   lands: memory backend, snapshot version, a snapshot
	//                   file that exists but cannot be read, or a fault a
	//                   later Firecracker words differently.
	//   unavailable     the API answered a non-400 status, so the load never
	//                   reached the snapshot.
	//   guest_memory    the memory handler exited because the hugepage pool
	//                   could not back the guest: the node is full.
	//   uffd_exited     the memory handler exited for another reason before
	//                   Firecracker answered.
	//   transport       the API socket could not be reached or replied
	//                   unintelligibly; says nothing about the snapshot.
	//   timeout         no answer before the request deadline; the load
	//                   overran and the sandbox never resumed, so it counts.
	//   canceled        the caller went away mid-load; not a broken snapshot.
	//
	// Alert on the total excluding canceled rather than on one reason: a
	// failure mode we have not seen still counts, under bad_request, and the
	// breakdown is for reading afterwards.
	//
	// cpu_template is the digest of the CPU template the snapshot's build booted with,
	// empty for none, so failures split by build cohort.
	SandboxFCSnapshotLoadFailures CounterType = "orchestrator.sandbox.fc.snapshot_load.failures"

	// SandboxVcpuLimit counts starts whose VM has more vCPUs than the sandbox uses, by how the CPU
	// limit was applied (outcome=confined|cgroup_fallback|failed) on which path (path=boot|resume).
	// cgroup_fallback leaves the VMM's own threads sharing the vCPU quota for the sandbox's life.
	SandboxVcpuLimit CounterType = "orchestrator.sandbox.vcpu_limit"

	// SandboxTemplateLegFaults counts a running sandbox's reads and writes that
	// its template's backing device failed, by leg (memfile|rootfs): the
	// memfile's page-fault data fetch, and the rootfs's NBD read, write and
	// punch. Both legs are served for the sandbox's whole life, so a device
	// closed under a live sandbox surfaces here rather than at snapshot load.
	// A failure while the serving context is already done is not counted.
	SandboxTemplateLegFaults CounterType = "orchestrator.sandbox.template_leg_faults"
)

const (
	ApiRedisStoragePublisherPublishDuration HistogramType = "api.redis_storage.publisher.publish.duration"
	// ApiRedisScriptDuration is the round trip of one Lua script run against
	// the sandbox store, by script (see ApiRedisScriptCalls).
	ApiRedisScriptDuration HistogramType = "api.redis.script.duration"
	// ApiSandboxListAge is the age of a served sandbox list, by outcome only
	// (see ApiSandboxListReads; a per-team histogram would multiply the counter's
	// series by its buckets once the flag is fleet-wide), recorded only for teams whose lag
	// flag is set: for a read, the store sweep's duration; for a shared read,
	// the wait from the sweep's start to the joiner's result; for a hit, how
	// far the snapshot lagged the store. Tune the list lag flag against it: hits
	// parked at the allowance mean it decides the team's lifetime; sweeps
	// longer than the lifetime mean the store is being read as fast as the
	// allowance permits. Exported with explicit buckets (metrics.go).
	ApiSandboxListAge HistogramType = "api.sandbox.list.age"
	// ApiSandboxPausedExpiryRunDuration is how long one expiry sweep run took,
	// by result: reached_end | out_of_time (stopped at its time budget; the
	// next run resumes from its cursor) | stopped (cancelled by shutdown) |
	// failed. Runs near the budget mean the sweep is behind.
	ApiSandboxPausedExpiryRunDuration HistogramType = "api.sandbox.paused_expiry.run.duration"
	// ApiSandboxDataDeletionPassDuration is how long one job of the sandbox
	// data deletion pass took, by result: reached_end | stopped (cancelled by
	// shutdown) | stale (the period's work window was over when the job began,
	// or closed while it worked). A read that failed is not a result: the
	// pass's summary line counts it. Every attempt that ends records a sample.
	ApiSandboxDataDeletionPassDuration HistogramType = "api.sandbox.data_deletion.pass.duration"
	// ApiRedisStorageListGets is the commands one bulk record read issued, by
	// the sandbox list, the evictor or the node reconcile: one GET per record
	// on the sandbox-tagged keys.
	ApiRedisStorageListGets        HistogramType = "api.redis_storage.list.gets"
	ApiRedisReservationQuotaExcess HistogramType = "api.redis.reservations.quota_excess"

	// Firecracker net histograms — per-sandbox distribution per metrics flush, no sandbox_id.
	// Firecracker serializes SharedIncMetric as per-flush deltas (default flush interval: 60 s).
	// Symmetric TX/RX metrics carry a direction=tx/rx attribute; TX-only metrics always use direction=tx.
	SandboxFCNetBytes                HistogramType = "orchestrator.sandbox.fc.net.bytes"
	SandboxFCNetPackets              HistogramType = "orchestrator.sandbox.fc.net.packets"
	SandboxFCNetCount                HistogramType = "orchestrator.sandbox.fc.net.count"
	SandboxFCNetRateLimiterThrottled HistogramType = "orchestrator.sandbox.fc.net.rate_limiter_throttled"
	// TX-only: no RX equivalent in Firecracker metrics.
	SandboxFCNetRateLimiterEventCount HistogramType = "orchestrator.sandbox.fc.net.rate_limiter_event_count"
	SandboxFCNetRemainingReqs         HistogramType = "orchestrator.sandbox.fc.net.remaining_reqs"
	// Guest TX packets the envd vsock device's rate limiter held back (direction=tx).
	SandboxFCVsockRateLimiterThrottled HistogramType = "orchestrator.sandbox.fc.vsock.rate_limiter_throttled"

	// Firecracker block histograms — per-sandbox distribution per metrics flush, no sandbox_id.
	// Symmetric read/write metrics carry a direction=read/write attribute.
	SandboxFCBlockBytes                 HistogramType = "orchestrator.sandbox.fc.block.bytes"
	SandboxFCBlockCount                 HistogramType = "orchestrator.sandbox.fc.block.count"
	SandboxFCBlockQueueEventCount       HistogramType = "orchestrator.sandbox.fc.block.queue_event_count"
	SandboxFCBlockRateLimiterThrottled  HistogramType = "orchestrator.sandbox.fc.block.rate_limiter_throttled"
	SandboxFCBlockRateLimiterEventCount HistogramType = "orchestrator.sandbox.fc.block.rate_limiter_event_count"
	SandboxFCBlockIOEngineThrottled     HistogramType = "orchestrator.sandbox.fc.block.io_engine_throttled"
	SandboxFCBlockRemainingReqs         HistogramType = "orchestrator.sandbox.fc.block.remaining_reqs"

	// Cold-boot InstanceStart latency; Firecracker builds the VM before answering.
	SandboxFCInstanceStartDuration HistogramType = "orchestrator.sandbox.fc.instance_start.duration"

	SnapshotDiffBytes  HistogramType = "orchestrator.sandbox.snapshot.diff.bytes"
	SnapshotDiffRatio  HistogramType = "orchestrator.sandbox.snapshot.diff.ratio"
	SnapshotTotalBytes HistogramType = "orchestrator.sandbox.snapshot.total.bytes"

	UploadUncompressedBytes HistogramType = "orchestrator.sandbox.upload.uncompressed.bytes"
	UploadCompressedBytes   HistogramType = "orchestrator.sandbox.upload.compressed.bytes"
	UploadCompressionRatio  HistogramType = "orchestrator.sandbox.upload.compression.ratio"
)

const (
	ApiOrchestratorCountMeterName        GaugeIntType = "api.orchestrator.status"
	OrchestratorStatusGaugeName          GaugeIntType = "orchestrator.status"
	OrchestratorSandboxLimitGaugeName    GaugeIntType = "orchestrator.sandbox.limit"
	FirecrackerProcesses                 GaugeIntType = "orchestrator.firecracker.processes"
	FirecrackerProcessesUntracked        GaugeIntType = "orchestrator.firecracker.processes.untracked"
	FirecrackerProcessesOverMaxLength    GaugeIntType = "orchestrator.firecracker.processes.over_max_length"
	FirecrackerProcessesUnknownMaxLength GaugeIntType = "orchestrator.firecracker.processes.unknown_max_length"
	FirecrackerTrackerSuccess            GaugeIntType = "orchestrator.firecracker.tracker.success"
	FirecrackerTrackerLastSuccessAge     GaugeIntType = "orchestrator.firecracker.tracker.last_success_age"
	// OrchestratorGOGCOutcomeGaugeName reports the GC percent controller's
	// outcome as a state set: every outcome (applied|disabled|refused|error)
	// on every collection, 1 for the current one and 0 for the rest.
	OrchestratorGOGCOutcomeGaugeName GaugeIntType = "orchestrator.go.gogc.outcome"

	// Orchestrator node resources allocated to running sandboxes (sum across running sandboxes)
	OrchestratorCpuAllocatedGaugeName    GaugeIntType = "orchestrator.sandbox.cpu.allocated"
	OrchestratorMemoryAllocatedGaugeName GaugeIntType = "orchestrator.sandbox.memory.allocated"
	OrchestratorDiskAllocatedGaugeName   GaugeIntType = "orchestrator.sandbox.disk.allocated"

	// OrchestratorMemoryGuestGaugeName is the guest memory of running sandboxes
	// by the page_state their memory handler records: not_present (never
	// faulted in), installing (a fault being served), clean and zero (read
	// faults, and pages a checkpoint captured since their last write), dirty
	// (write faults, and reads written since; under async write-protect the
	// handler sees no later write, so those stay clean) and removed (released
	// by the guest). Summed over page_state it is the memory allocated gauge
	// less the guests no handler serves: cold boots, template builds, and
	// starts whose Firecracker has not connected yet. It counts the memory
	// Firecracker registered, not the configured RAM.
	OrchestratorMemoryGuestGaugeName GaugeIntType = "orchestrator.sandbox.memory.guest"

	// OrchestratorHugePagesFreeGaugeName is the host pool ceiling less used and
	// reserved pages, before the admission subtracts its pending starts.
	OrchestratorHugePagesFreeGaugeName GaugeIntType = "orchestrator.hugepages.free"

	// Sandbox metrics
	SandboxRamUsedGaugeName  GaugeIntType = "e2b.sandbox.ram.used"
	SandboxRamTotalGaugeName GaugeIntType = "e2b.sandbox.ram.total"
	SandboxRamCacheGaugeName GaugeIntType = "e2b.sandbox.ram.cache"
	SandboxCpuTotalGaugeName GaugeIntType = "e2b.sandbox.cpu.total"
	// CPU hotplug, reported by envd: how many CPUs the guest can online, how many the orchestrator
	// asked for, how many tries that took, and how long a sysfs online/offline write has been stuck.
	SandboxCpuPossibleGaugeName       GaugeIntType = "e2b.sandbox.cpu.possible"
	SandboxCpuTargetGaugeName         GaugeIntType = "e2b.sandbox.cpu.target"
	SandboxCpuTargetAttemptsGaugeName GaugeIntType = "e2b.sandbox.cpu.target_attempts"
	SandboxCpuWritePendingGaugeName   GaugeIntType = "e2b.sandbox.cpu.write_pending"
	SandboxDiskUsedGaugeName          GaugeIntType = "e2b.sandbox.disk.used"
	SandboxDiskTotalGaugeName         GaugeIntType = "e2b.sandbox.disk.total"

	// Template cache residency. mapping_bytes is the load-bearing one: a
	// Header's compact Mapping is the largest long-lived allocation the
	// orchestrator holds, and entry count alone hides its growth because
	// headers differ in size by orders of magnitude.
	OrchestratorTemplateCacheEntriesGaugeName           GaugeIntType = "orchestrator.templates.cache.entries"
	OrchestratorTemplateCachePinnedGaugeName            GaugeIntType = "orchestrator.templates.cache.pinned"
	OrchestratorTemplateCacheMappingEntriesGaugeName    GaugeIntType = "orchestrator.templates.cache.mapping_entries"
	OrchestratorTemplateCacheMappingBytesGaugeName      GaugeIntType = "orchestrator.templates.cache.mapping_bytes"
	OrchestratorTemplateCachePinnedRefsGaugeName        GaugeIntType = "orchestrator.templates.cache.pinned_refs"
	OrchestratorTemplateCacheOldestPinAgeGaugeName      GaugeIntType = "orchestrator.templates.cache.pinned_oldest_age"
	OrchestratorTemplateCacheLayerEntriesGaugeName      GaugeIntType = "orchestrator.templates.cache.layer_entries"
	OrchestratorTemplateCacheLayerMappingBytesGaugeName GaugeIntType = "orchestrator.templates.cache.layer_mapping_bytes"
	OrchestratorTemplateCacheLayersUnlandedGaugeName    GaugeIntType = "orchestrator.templates.cache.snapshot_layers_unlanded"

	// Team metrics
	TeamSandboxRunningGaugeName GaugeIntType = "e2b.team.sandbox.running"

	SandboxCountGaugeName GaugeIntType = "api.env.instance.running"

	// ApiOrchestratorNodesWithoutHugepageCeiling counts ready nodes the
	// hugepage placement limit cannot bound, by reason: no_capacity (the
	// orchestrator reports no pool ceiling, as builds predating the report
	// do) | no_page_size. Such a node takes hugepage sandboxes unchecked.
	// Every API replica reports the whole fleet, so read the max across
	// replicas, never the sum.
	ApiOrchestratorNodesWithoutHugepageCeiling GaugeIntType = "api.orchestrator.nodes_without_hugepage_ceiling"

	// Sandbox store census, taken by every API replica's healer sweep over
	// the whole store: read the max across replicas, never the sum.
	ApiRedisStorageRecordsForm    GaugeIntType = "api.redis_storage.records.form"
	ApiRedisStorageCensusComplete GaugeIntType = "api.redis_storage.census.complete"
	// The repairs the healer's two most recent sweeps made on one replica, by
	// kind, so a rule can compare consecutive sweeps: the interval is
	// jittered, so counter windows cannot tell sweeps apart.
	ApiRedisStorageIndexHealLastSweep     GaugeIntType = "api.redis_storage.index_heal.last_sweep"
	ApiRedisStorageIndexHealPreviousSweep GaugeIntType = "api.redis_storage.index_heal.previous_sweep"

	// Build resource metrics
	BuildRootfsSizeHistogramName HistogramType = "template.build.rootfs.size"
)

var counterDesc = map[CounterType]string{
	ApiRateLimitRequests:                         "Number of API group rate-limit checks, by team, group, mode, and decision",
	ApiSandboxPauseRateLimit:                     "Pause requests checked against the per-sandbox pause rate limit, by team and decision (allowed|deduplicated|limited|error)",
	ApiTemplateBuildBuilderVersionRejected:       "Resizable template build starts refused because no template builder runs a release that honours maxVCpuCount",
	ApiTemplateBuildBuilderPinFallback:           "Template builder lookups that fell back to any builder because none with the pinned machine info is at the required version",
	SandboxCreateMeterName:                       "Number of currently waiting requests to create a new sandbox",
	ApiOrchestratorCreatedSandboxes:              "Number of successfully created sandboxes",
	ApiEvictorFsOnlyAutoPause:                    "Timeout auto-pauses with a filesystem-only policy.",
	ApiEvictorAutoPauseDegraded:                  "Timeout auto-pauses the evictor answered with a degrade after a node refusal, by cause: filesystem-only for a busy node (admission_refused | overstay_budget), the memory pause retried without requiring a healthy guest agent, so the node takes it and records the miss (envd_grace), or that retry withheld for want of an execution id (envd_grace_withheld) or because the sweep asks for a filesystem-only capture, which needs the guest agent (envd_grace_fs_only), or the sandbox killed past the kill limit (envd_fs_only_kill), or the pause withheld because the sandbox's disk could not store every write (disk_writes_lost).",
	ApiOrchestratorResumeOriginNodeRemap:         "Number of resume snapshots repointed to the fallback node a previous resume timed out on",
	ApiOrchestratorSandboxFeatureUnsupported:     "Sandbox creates refused because no orchestrator in the cluster runs a release implementing a capability the request needs, by feature",
	ApiOrchestratorPauseRefusalRestore:           "Outcomes of restoring a sandbox whose pause the node refused retryably, by outcome (unsettled: the restore of the record is not confirmed, a late write may still land, and the sandbox, the only copy of a disk that lost writes, was left running; limit_reached: such a sandbox was killed because it ran past its end time for as long as it may) and caller.",
	ApiOrchestratorNetworkUpdateUnstored:         "Network updates a node applied that the store failed to record.",
	ApiOrchestratorCreateRefusals:                "Sandbox creates a node refused before starting them, by cause: status | capacity.",
	ApiOrchestratorPlacementFailures:             "Sandbox placements that ended without a node, by reason (hugepages | memory_limit | capacity | timeout | no_compatible_node | feature_unsupported | create_failed | other).",
	ApiSandboxListReads:                          "Sandbox list requests by team and by how the team's store read was served: disabled | read | shared | hit.",
	ApiTemplateListCapExceeded:                   "Unpaginated template list requests refused because the team has more templates than the cap, by team.",
	ApiSandboxPausedExpirySwept:                  "Expired paused sandboxes the expiry sweep visited, by outcome: deleted | would_delete | skipped_live | skipped_refreshed | failed.",
	BuildResultCounterName:                       "Number of template build results, by result, requested vcpu_sizing (absent|equal|resizable) and built (resizable|not_resizable|none)",
	BuildCacheResultCounterName:                  "Number of build cache results",
	TeamSandboxCreated:                           "Counter of started sandboxes for the team in the interval",
	OrchestratorHostBalanceDirtyPagesThreads:     "Cumulative stalled thread-polls during sandbox resume; rate() gives throttle intensity",
	EnvdInitCalls:                                "Number of envd initialization calls",
	EnvdReinitCut:                                "Post-checkpoint envd re-inits stopped before they returned, by what first stopped them, recorded when it did and counted once the re-init returns: pause (a following pause stopped a held one before its pre-pause freeze: cancelled it whatever it had written, or, before its gate chose the held loop, kept it from writing), kill (the sandbox's Firecracker process exited during a held one) or replace (a fresh re-init took its place: cancelled a held one in flight, or kept one from writing on either loop before its gate chose one)",
	EnvdInitSlowDials:                            "Held envd init dials that took over 500 ms on a first customer start, by how that attempt ended: connect, write, response or success",
	EnvdRedirectsRefused:                         "Redirects envd answered a host request with, refused rather than followed, by status_code; envd never redirects, so any is unexpected",
	EnvdInitUnobservedHandlers:                   "Envd /init handlers that thawed the workload inline and completed after their client had gone, as envd counts them on the served /init of a first customer start that succeeded (X-Envd-Init-Unobserved)",
	EnvdCpuReport:                                "Successful /init responses for VMs with spare vCPUs, by sandbox_type, start_type, outcome, and init (why the /init was sent: first, reinit, repeat, or memory_confirm for a start confirming its plugged memory)",
	EnvdCollapseChunks:                           "2 MiB chunks the pre-pause envd heap collapse attempted, by result",
	OrchestratorStatusOverrideRefusedCounterName: "Refused service status overrides, labelled by reason.",
	OrchestratorSandboxKilledCounterName:         "Number of sandboxes killed, labeled by kill reason",
	OrchestratorSandboxCrashedCounterName:        "Sandbox executions that ended without a recorded stop reason, labeled by cause (guest_reset/guest_crash/guest_poweroff/clean_exit/exit_error/external_signal/fault/memory_handler_failed/requested_signal/unknown) and by the memory handler's page-copy failure (uffd_copy_error=none/enomem/other)",
	OrchestratorSandboxGuestRebootsCounterName:   "Guest resets the orchestrator handled, labeled by outcome, guest_os and path",
	SandboxMemoryHotplugRefused:                  "Sandbox starts and in-place reboots refused because their memory hotplug region or memory request cannot run here, by reason (firecracker|kernel|invalid for the platform; shrink|invalid_request for a requested memory size the sandbox cannot take) and path (start|reboot)",
	SandboxHugePagesRefused:                      "Sandbox starts the node's hugepage pool could not back, by stage (admission | guest_memory) and retry (true when a stopping sandbox was returning pages, so placement retries this node).",
	SandboxMemoryHotplugPluggedAboveRequested:    "Pauses that found more memory plugged into a sandbox's hotplug region than it recorded asking for: its recorded size was lost (for example by a rollback to a build that drops memory_hotplug_requested_mb), so the node counts it smaller than it is",
	SandboxMemoryResize:                          "Sandbox starts that changed their plugged memory, by outcome (settled: confirmed, envd_unsupported, firecracker_error for a permanent refusal, aborted when the sandbox stopped or the start ended, superseded when a shrink at the same start lowered the request; unsettled: plug_timeout, device_inactive, firecracker_unavailable, envd_unconfirmed, envd_mismatch), start_type and stage (start for the bounded wait, background for the final outcome of a confirmation the start returned before)",
	SandboxMemoryShrink:                          "Sandbox starts asked to shrink their memory, by outcome (reached, floor, partial, nothing_to_unplug, envd_unsupported, envd_unavailable, firecracker_error, invalid_target, deadline, cold_boot, disabled) and start_type (resume, cold_boot)",
	SandboxMemoryShrinkRelease:                   "Background releases of an unplugged slot's huge pages after a shrink, by outcome (released, skipped, cancelled, unsettled when the guest never settled at the kept size, error)",
	OrchestratorSandboxPauseAdmissionCounterName: "Snapshot-admission decisions, labeled by outcome (ready/ready_after_wait/refused/latched_error/refused_disk for the durable-header and disk checks; source_dependent/fold_pending/fold_failed/fold_grace_expired for the fold of a node-local parent, which also counts refused_disk when the node is short of disk for it; envd_healthy/envd_unhealthy/envd_unhealthy_proceeded for the guest-agent probe, where envd_unhealthy refused the snapshot and envd_unhealthy_proceeded took the memory snapshot anyway and recorded it as taken over an unresponsive agent), rpc (pause/checkpoint) and, on envd_unhealthy and envd_unhealthy_proceeded only, cause (unanswered|powered_off|checkpoint_in_flight|rebooting|superseded|exited|exited_held|not_found; the orchestrator's envdProbeCause constants define them, and unanswered is the only cause a proceeded snapshot carries)",
	OrchestratorSandboxCheckpointCounterName:     "Number of sandbox checkpoints taken, labeled by in_place, fs_only (filesystem-only, no memory export; always in place), route (in_place, or the gate condition that sent it resume-fresh: sync_wp_off, flag_off, fc_unsupported, balloon_reporting, balloon_unknown), balloon_mode, deferred (in-place memory export through the CoW window rather than the synchronous copy; always false on resume-fresh) and success",
	OrchestratorFPRResumeCounterName:             "Free-page-reporting resumes after a CoW window, labeled by outcome (inline, retry, fenced, fc_exited, abandoned); produced only while in-place-checkpoint-reporting admits reporting balloons to the in-place path",
	OrchestratorFPHRunCounterName:                "Free-page-hinting drains and runs, labeled by phase (pre-pause, periodic) and outcome (ok, not-configured, refused, timeout, timeout-guest-silent, failed, cancelled, skipped-<reason> incl. skipped-host-busy)",
	OrchestratorFPHStopCounterName:               "Stops of hinting cycles the host stopped waiting for, labeled by outcome (ok, unacked, failed, skipped-exited, skipped-disabled)",
	OrchestratorFPHFreedCounterName:              "Bytes discarded by completed free-page-hinting drains and runs (FC free_page_hint_freed before the drain and after a metrics flush that follows it), labeled by phase",
	OrchestratorFPHLatchCounterName:              "Guests the periodic hinter latched as unable to hint after consecutive sat-out runs, released by a completed run, or dropped with the loop that held the latch (state: latched, released, dropped)",
	OrchestratorEnvdVsockFallbackCounterName:     "Envd dials that tried vsock and went over TCP instead, labeled by reason (refused, timeout, exited, error, or raced: TCP connected first after vsock did not within its head start)",
	OrchestratorEnvdDialRaceCounterName:          "Envd dials that raced TCP beside a vsock dial that had not connected within its head start, labeled by the transport that connected first (vsock, tcp)",
	OrchestratorSnapshotUploadFailedCounterName:  "Number of pause-snapshot uploads that never landed durably",
	OrchestratorCheckpointChangeFootprintCounterName: "Per-pause snapshot diffs by file_type (memfile|rootfs) and clean (dirty bytes <= one block); the clean rate is the fs-only-downgrade / skip opportunity",
	OrchestratorDeadStructureOutcomeCounterName:  "Passes through a per-pause structure's drop site, by structure and outcome",
	OrchestratorDeadStructureBytesCounterName:    "Bytes of per-pause structures dropped or kept at their drop site, by structure and outcome",
	OrchestratorBlockCachePunchBytes:             "Bytes requested by block cache hole punches, by source (zero_run|zeroes_request|fold|export|grow) and result (removed: MADV_REMOVE; zeroed: refused, so the range was zero-filled instead); not space freed, since a punched range may be a hole already (always for fold, export and grow, and for a discard of never-written blocks)",
	OrchestratorBlockReadAheadBytes:              "Bytes of rootfs chunks fetched ahead of a sequential cold reader, by outcome. issued: the fetch started. Each issued chunk then ends as exactly one of used (read, counted once its fetch succeeded), failed (the fetch failed) or unused (fetched, or cancelled, without a read before the file's cache closed). capped: a chunk not fetched because the node cap was full; file_capped: not fetched because the file already had a window of fetches in flight for every stream slot; a reader's chunk counts once, under the cap that held it first, and may be fetched later. issued - used - failed - unused is what is in flight or fetched and not read yet.",
	OrchestratorBlockReadAheadStreams:            "Cold rootfs reads seen by read-ahead's reader tracking, by event. sequential: the read continued a followed reader in order, so read-ahead can run for it. new: the read started following a reader in a free slot. replaced: the read took the slot of another reader that had not come back, which happens when more readers share a file than the streams field of the rootfs-read-ahead flag allows; a high replaced share means the setting is too low.",
	SandboxPauseFsQuiescedCounterName:            "Filesystem-only pauses by whether the rootfs was frozen (quiesced) vs sync fallback",
	SandboxLifecycleUnstoppedCounterName:         "Sandbox lifecycles whose live-map entry the teardown chain reclaimed because no operation marked them stopping, by sandbox type",
	SandboxResumeWPModeCounterName:               "Sandbox resumes by write-protect tracking mode (sync|async)",
	EnvdDefaultsApplied:                          "Memory resumes by where the envd default user the orchestrator sent was derived from, and sandbox type",
	EnvdDefaultsMismatch:                         "/init responses where envd's effective defaults differ from what was sent, by field",
	EnvdDefaultsWorkdirWithheld:                  "Memory resumes where a recorded default workdir could not be proven and was not re-sent (upper bound on the unrepaired population)",
	EnvdDefaultsBuiltinFallback:                  "/init responses where envd reports it was never told which user to run as, by whether one was sent and sandbox type",
	OrchestratorEnvdUpgradeAttempts:              "Resume-time envd live-upgrade attempts, by result and from/to version",
	OrchestratorEnvdOfflineUpgradeAttempts:       "Cold-boot offline envd rootfs-swap attempts, by result and from/to version",
	OrchestratorFsRecoveryRuns:                   "Pre-boot filesystem-recovery decisions on cold boots, by result and trigger",
	OrchestratorFsRecoveryToolingUnsupported:     "Fires once per process when the host e2fsck rejects -E journal_only",
	TemplateBuildCmdlineArgs:                     "Template builds by the guest kernel cmdline parameters applied",
	TemplateBuildCPUTemplate:                     "Template builds by the digest of the custom Firecracker CPU template applied and by result (result=applied|rejected|none|malformed)",
	TemplateBuildVcpuSizing:                      "Template build VM sizing requested, counted before the build runs, by result (absent|equal|resizable|rejected)",
	TemplateBuildMemorySizing:                    "Template build memory sizing requested, counted once per request when the template-manager accepts or refuses it (a retry of a registered build is not counted again), by result (absent|equal|resizable|rejected) and, for rejected, reason (invalid|ratio|firecracker|kernel|internal); refusals inside the build show on template.build.result",
	OrchestratorEnvdUpgradeGated:                 "Resumes where the envd-upgrade-target flag named a target but a gate declined the upgrade, by reason",
	OrchestratorEnvdBinaryCacheReads:             "Host envd binary cache lookups on the resume path, by what the lookup found (hit|miss), upgrade path, and on a miss its cause (not_warmed|stalled|cancelled|unreadable|no_cache)",
	OrchestratorEnvdBinaryCacheDeliveries:        "Host envd binary reads at delivery time, by outcome (copy|stale) and upgrade path",
	OrchestratorEnvdBinaryCacheWarms:             "Host envd binary cache warms, by result (ok|superseded|suppressed|pinned|already_warming|bad_target|failed)",
	OrchestratorEnvdUpgradeHandover:              "Live-upgrade handover items by item (proc|retained|watcher|env_vars) and result (ok|failed)",
	PauseResumePrefetchHarvestThaw:               "Harvest throwaways whose envd /init took the held request and was served a 204, by skipped: true when envd answered X-Envd-Thaw: skip and left the workload frozen, false when it thawed inline and the workload ran into the trace (an envd version the gate admitted that does not skip); envd_running_version is the version the gate read, kept when the orchestrator holds it, else other",
	PauseResumePrefetchHarvestAttempts:           "Resume prefetch harvest attempts after a pause or an in-place checkpoint, by result (success | resume_failed | collect_failed | skipped = seal did not settle | slot_timeout = no start slot | guest_unresponsive = snapshot taken over a hung guest agent, not harvested | persist_deadline) and path (pause | checkpoint)",
	TCPFirewallConnectionsTotal:                  "Total number of TCP firewall connections processed",
	TCPFirewallErrorsTotal:                       "Total number of TCP firewall errors",
	TCPFirewallDecisionsTotal:                    "Total number of TCP firewall allow/block decisions",

	OrchestratorTemplateCacheAncestorResolutionsCounterName: "Ancestor builds resolved by snapshot uploads, labeled by verdict and resolution",

	IngressProxyConnectionsBlockedTotal: "Total number of ingress proxy connections blocked by connection limit",
	IngressProxyPortRefused:             "502 responses after a sandbox application port refused the connection",
	CmuxErrorsTotal:                     "Total number of cmux connection multiplexer errors",

	RoutingPublishTotal: "Total number of sandbox routing record writes on MarkRunning (result=ok/error)",
	RoutingDeleteTotal:  "Total number of sandbox routing record deletes on MarkStopping (result=ok/error)",

	SandboxFCNetFails:         "Total Firecracker VMM errors transmitting or receiving data (direction=tx/rx)",
	SandboxFCNetNoAvailBuffer: "Total Firecracker VMM events where no virtqueue buffer was available (direction=tx/rx)",
	SandboxFCNetTapIOFails:    "Total Firecracker VMM TAP I/O failures (direction=tx/rx)",

	SandboxFCBlockFails:         "Total Firecracker VMM block device execution/event failures",
	SandboxFCBlockNoAvailBuffer: "Total Firecracker VMM block events where no virtqueue buffer was available",

	SandboxFCSnapshotLoadFailures: "Total snapshot loads refused by Firecracker (reason=vcpu_msr|vcpu_other|missing_file|bad_request|unavailable|guest_memory|uffd_exited|transport|timeout|canceled), by the digest of the CPU template the snapshot was built with (cpu_template)",
	SandboxVcpuLimit:              "Starts whose VM has spare vCPUs, by how the CPU limit was applied (outcome=confined|cgroup_fallback|failed) on which path (path=boot|resume)",
	SandboxTemplateLegFaults:      "Sandbox reads and writes its template's backing device failed (leg=memfile|rootfs)",

	ApiRedisStoragePublisherPublished: "Total Redis PUBLISH calls completed by the storage publisher (result=success|failure)",
	ApiRedisStoragePublisherDropped:   "Total storage notifications dropped before reaching Redis (reason=queue_full|closed)",

	ApiRedisStorageExpirationIndexHealed:   "Sandboxes re-added to the global expiration index by the healer; sustained non-zero rate means index writes are being lost",
	ApiRedisStorageExpirationIndexSwept:    "Members removed from the global expiration index by the evictor scan (reason=orphan|dead_execution|invalid)",
	ApiRedisStorageExpirationIndexRescored: "Live expiration index members re-scored after drifting from the stored EndTime",
	ApiRedisStorageExpirationIndexDeferred: "Expired expiration index members moved out of the evictor scan window while their sandbox is in a transition",
	ApiRedisScriptCalls:                    "Lua script runs against the sandbox store (script=add_sandbox|remove_record|fenced_set|release_lock|start_transition|finish_transition|restore_sandbox|reserve|finish_start|release|claim_kill, outcome=ok|error)",
	ApiRedisStorageIndexHeal:               "Repairs the healer made to sandbox records and their index entries (kind=readded|removed|deleted_stale); healthy steady state is zero",
	ApiRedisStorageWriteAnomalies:          "Sandbox store writes that gave up after their retries (kind=remove_stranded|add_unindexed|add_write_unconfirmed); the healer repairs what they left",
	ApiRedisStorageErrors:                  "Cluster errors the sandbox store's commands returned (kind=crossslot|moved_exhausted|tryagain|other)",

	ClientProxyResumeFlightCounterName:          "Callers of the per-sandbox resume flight at the client proxy (role=leader|joiner|none, result=served|error|canceled)",
	ClientProxyResumeParkingRejectedCounterName: "Requests shed with a 503 because the client proxy parking lot was full at their flight's first retry",
	ClientProxyProbeCounterName:                 "Sandbox probe requests the client proxy answered (answer=found|claimed|not_found|unknown|canceled)",
	ClientProxySandboxAbsent:                    "502 responses for sandboxes confirmed absent by the client proxy",

	ApiOrchestratorPlacementsWithoutHugepageCeiling: "Hugepage sandboxes placed under a hugepage limit on a node the limit could not bound, by node and reason (no_capacity | no_page_size).",
}

var counterUnits = map[CounterType]string{
	ApiRateLimitRequests:                         "{request}",
	ApiSandboxPauseRateLimit:                     "{request}",
	ApiTemplateBuildBuilderVersionRejected:       "{build}",
	ApiTemplateBuildBuilderPinFallback:           "{lookup}",
	SandboxCreateMeterName:                       "{sandbox}",
	ApiOrchestratorCreatedSandboxes:              "{sandbox}",
	ApiEvictorFsOnlyAutoPause:                    "{pause}",
	ApiEvictorAutoPauseDegraded:                  "{pause}",
	ApiOrchestratorResumeOriginNodeRemap:         "{snapshot}",
	ApiOrchestratorSandboxFeatureUnsupported:     "{sandbox}",
	ApiOrchestratorPauseRefusalRestore:           "{pause}",
	ApiOrchestratorNetworkUpdateUnstored:         "{update}",
	ApiOrchestratorCreateRefusals:                "{refusal}",
	ApiOrchestratorPlacementFailures:             "{placement}",
	ApiSandboxListReads:                          "{request}",
	ApiTemplateListCapExceeded:                   "{request}",
	ApiSandboxPausedExpirySwept:                  "{sandbox}",
	BuildResultCounterName:                       "{build}",
	BuildCacheResultCounterName:                  "{layer}",
	TeamSandboxCreated:                           "{sandbox}",
	OrchestratorHostBalanceDirtyPagesThreads:     "{thread}",
	EnvdInitCalls:                                "1",
	EnvdInitUnobservedHandlers:                   "{handler}",
	EnvdInitSlowDials:                            "{dial}",
	EnvdReinitCut:                                "{reinit}",
	EnvdRedirectsRefused:                         "{redirect}",
	EnvdCpuReport:                                "{response}",
	EnvdCollapseChunks:                           "{chunk}",
	OrchestratorStatusOverrideRefusedCounterName: "{override}",
	OrchestratorSandboxKilledCounterName:         "{sandbox}",
	OrchestratorSandboxCrashedCounterName:        "{sandbox}",
	OrchestratorSandboxGuestRebootsCounterName:   "{reset}",
	SandboxMemoryHotplugRefused:                  "{sandbox}",
	SandboxHugePagesRefused:                      "{refusal}",
	SandboxMemoryHotplugPluggedAboveRequested:    "{pause}",
	SandboxMemoryResize:                          "{sandbox}",
	SandboxMemoryShrink:                          "{sandbox}",
	SandboxMemoryShrinkRelease:                   "{sandbox}",
	OrchestratorSandboxPauseAdmissionCounterName: "{decision}",
	OrchestratorSandboxCheckpointCounterName:     "{checkpoint}",
	OrchestratorFPRResumeCounterName:             "{resume}",
	OrchestratorFPHRunCounterName:                "{run}",
	OrchestratorFPHStopCounterName:               "{stop}",
	OrchestratorFPHFreedCounterName:              "By",
	OrchestratorFPHLatchCounterName:              "{transition}",
	OrchestratorEnvdVsockFallbackCounterName:     "{dial}",
	OrchestratorEnvdDialRaceCounterName:          "{dial}",
	OrchestratorSnapshotUploadFailedCounterName:  "{snapshot}",
	OrchestratorCheckpointChangeFootprintCounterName: "{pause}",
	OrchestratorDeadStructureOutcomeCounterName:  "{pass}",
	OrchestratorDeadStructureBytesCounterName:    "By",
	OrchestratorBlockCachePunchBytes:             "By",
	OrchestratorBlockReadAheadBytes:              "By",
	OrchestratorBlockReadAheadStreams:            "{read}",
	SandboxPauseFsQuiescedCounterName:            "{snapshot}",
	SandboxLifecycleUnstoppedCounterName:         "{sandbox}",
	SandboxResumeWPModeCounterName:               "{resume}",
	EnvdDefaultsApplied:                          "{resume}",
	EnvdDefaultsMismatch:                         "{mismatch}",
	EnvdDefaultsWorkdirWithheld:                  "{resume}",
	EnvdDefaultsBuiltinFallback:                  "{response}",
	OrchestratorEnvdUpgradeAttempts:              "{attempt}",
	OrchestratorEnvdOfflineUpgradeAttempts:       "{attempt}",
	OrchestratorFsRecoveryRuns:                   "{run}",
	OrchestratorFsRecoveryToolingUnsupported:     "{probe}",
	TemplateBuildCmdlineArgs:                     "{build}",
	TemplateBuildCPUTemplate:                     "{build}",
	TemplateBuildVcpuSizing:                      "{build}",
	TemplateBuildMemorySizing:                    "{build}",
	OrchestratorEnvdUpgradeGated:                 "{sandbox}",
	OrchestratorEnvdBinaryCacheReads:             "{read}",
	OrchestratorEnvdBinaryCacheWarms:             "{warm}",
	OrchestratorEnvdBinaryCacheDeliveries:        "{read}",
	OrchestratorEnvdUpgradeHandover:              "{item}",
	PauseResumePrefetchHarvestAttempts:           "{attempt}",
	PauseResumePrefetchHarvestThaw:               "{throwaway}",
	TCPFirewallConnectionsTotal:                  "{connection}",
	TCPFirewallErrorsTotal:                       "{error}",
	ClientProxyResumeFlightCounterName:           "{request}",
	ClientProxyResumeParkingRejectedCounterName:  "{request}",
	ClientProxyProbeCounterName:                  "{request}",
	ClientProxySandboxAbsent:                     "{request}",
	TCPFirewallDecisionsTotal:                    "{decision}",

	OrchestratorTemplateCacheAncestorResolutionsCounterName: "{ancestor}",

	IngressProxyConnectionsBlockedTotal: "{connection}",
	IngressProxyPortRefused:             "{request}",
	CmuxErrorsTotal:                     "{error}",

	RoutingPublishTotal: "{record}",
	RoutingDeleteTotal:  "{record}",

	SandboxFCNetFails:         "{error}",
	SandboxFCNetNoAvailBuffer: "{event}",
	SandboxFCNetTapIOFails:    "{error}",

	SandboxFCBlockFails:         "{error}",
	SandboxFCBlockNoAvailBuffer: "{event}",

	SandboxFCSnapshotLoadFailures: "{failure}",
	SandboxVcpuLimit:              "{start}",
	SandboxTemplateLegFaults:      "{fault}",

	ApiRedisStoragePublisherPublished: "{notification}",
	ApiRedisStoragePublisherDropped:   "{notification}",

	ApiRedisStorageExpirationIndexHealed:   "{sandbox}",
	ApiRedisStorageExpirationIndexSwept:    "{member}",
	ApiRedisStorageExpirationIndexRescored: "{member}",
	ApiRedisStorageExpirationIndexDeferred: "{member}",
	ApiRedisScriptCalls:                    "{call}",
	ApiRedisStorageIndexHeal:               "{repair}",
	ApiRedisStorageWriteAnomalies:          "{write}",
	ApiRedisStorageErrors:                  "{error}",

	ApiOrchestratorPlacementsWithoutHugepageCeiling: "{placement}",
}

var observableCounterDesc = map[ObservableCounterType]string{
	ApiOrchestratorSbxCreateSuccess: "Counter of successful sandbox creation requests.",
	ApiOrchestratorSbxCreateFailure: "Counter of failed sandbox creation requests.",
	OrchestratorHostPressureStall:   "Host PSI stall time from /proc/pressure since the first collection, by resource (cpu|memory|io) and scope (some|full); full means every non-idle task was stalled.",
	OrchestratorHostReclaimStalls:   "Host direct-reclaim entries since the first collection (/proc/vmstat allocstall, summed over zones).",
	OrchestratorHostReclaimPages:    "Host pages scanned and reclaimed by direct reclaim since the first collection, by kind (scan|steal; /proc/vmstat pgscan_direct, pgsteal_direct).",
	OrchestratorHostInterrupts:      "Host cross-CPU interrupts since the first collection, summed over CPUs, by kind (tlb_shootdown|function_call; /proc/interrupts TLB, CAL). The kinds overlap: function_call includes the interrupts that deliver TLB shootdowns, so do not sum them.",
}

var observableCounterUnits = map[ObservableCounterType]string{
	ApiOrchestratorSbxCreateSuccess: "{sandbox}",
	ApiOrchestratorSbxCreateFailure: "{sandbox}",
	OrchestratorHostPressureStall:   "us",
	OrchestratorHostReclaimStalls:   "{stall}",
	OrchestratorHostReclaimPages:    "{page}",
	OrchestratorHostInterrupts:      "{interrupt}",
}

var observableUpDownCounterDesc = map[ObservableUpDownCounterType]string{
	OrchestratorSandboxCountMeterName:                  "Counter of running sandboxes on the orchestrator.",
	OrchestratorSandboxNetworkModeCountMeterName:       "Running sandboxes by project, assigned network mode and current BYOP configuration.",
	OrchestratorBlockCachePunchInflight:                "Block cache hole punches in progress, a refused punch's zero-filling included; one that stays above zero is a punch that has not returned.",
	OrchestratorBlockReadAheadInflight:                 "Rootfs read-ahead fetches in progress on the orchestrator, against the node cap (nodeMaxInflight in the rootfs-read-ahead flag).",
	ClientProxyServerConnectionsMeterCounterName:       "Open connections to the client proxy from load balancer.",
	ClientProxyPoolConnectionsMeterCounterName:         "Open connections from the client proxy to the orchestrator proxy.",
	ClientProxyPoolSizeMeterCounterName:                "Size of the client proxy pool.",
	ClientProxyResumeParkingActiveName:                 "Requests parked at the client proxy waiting on a retried resume.",
	OrchestratorProxyServerConnectionsMeterCounterName: "Open connections to the orchestrator proxy from client proxies.",
	OrchestratorProxyPoolConnectionsMeterCounterName:   "Open connections from the orchestrator proxy to sandboxes.",
	OrchestratorProxyPoolSizeMeterCounterName:          "Size of the orchestrator proxy pool.",
	BuildCounterMeterName:                              "Counter of running builds.",
	EvictionsRunningCounterName:                        "Counter of currently running evictions.",

	TCPFirewallActiveConnections: "Number of currently active TCP firewall connections.",

	ApiRedisStoragePublisherQueueDepth: "Current depth of the Redis storage publisher queue (items awaiting PUBLISH).",
}

var observableUpDownCounterUnits = map[ObservableUpDownCounterType]string{
	OrchestratorSandboxCountMeterName:                  "{sandbox}",
	OrchestratorSandboxNetworkModeCountMeterName:       "{sandbox}",
	OrchestratorBlockCachePunchInflight:                "{punch}",
	OrchestratorBlockReadAheadInflight:                 "{fetch}",
	ClientProxyServerConnectionsMeterCounterName:       "{connection}",
	ClientProxyPoolConnectionsMeterCounterName:         "{connection}",
	ClientProxyPoolSizeMeterCounterName:                "{transport}",
	ClientProxyResumeParkingActiveName:                 "{request}",
	OrchestratorProxyServerConnectionsMeterCounterName: "{connection}",
	OrchestratorProxyPoolConnectionsMeterCounterName:   "{connection}",
	OrchestratorProxyPoolSizeMeterCounterName:          "{transport}",
	BuildCounterMeterName:                              "{build}",
	EvictionsRunningCounterName:                        "{eviction}",

	TCPFirewallActiveConnections: "{connection}",

	ApiRedisStoragePublisherQueueDepth: "{notification}",
}

var gaugeFloatDesc = map[GaugeFloatType]string{
	SandboxCpuUsedGaugeName: "Amount of CPU used by the sandbox.",
}

var gaugeFloatUnits = map[GaugeFloatType]string{
	SandboxCpuUsedGaugeName: "{percent}",
}

var gaugeIntDesc = map[GaugeIntType]string{
	OrchestratorGOGCOutcomeGaugeName:     "1 for the GC percent controller's current outcome and 0 for the other three; go.config.gogc is the percent in force.",
	FirecrackerProcesses:                 "Non-exited Firecracker OS processes in the tracker's last complete scan.",
	FirecrackerProcessesUntracked:        "Firecracker processes older than five minutes and absent from lifecycle tracking.",
	FirecrackerProcessesOverMaxLength:    "Customer Firecracker processes beyond their known sandbox start plus maximum length; excludes builds and temporary VMs.",
	FirecrackerProcessesUnknownMaxLength: "Firecracker processes whose customer maximum length cannot be determined; excludes known builds and temporary VMs.",
	FirecrackerTrackerSuccess:            "Whether the latest Firecracker process tracker scan completed successfully (1 or 0).",
	FirecrackerTrackerLastSuccessAge:     "Seconds since the last complete Firecracker tracker scan, computed at collection time; omitted before the first success.",
	ApiOrchestratorCountMeterName:        "Counter of running orchestrators.",
	OrchestratorStatusGaugeName:          "Self-reported orchestrator status (always 1, labelled with status and version).",
	OrchestratorSandboxLimitGaugeName:    "Configured maximum number of running sandboxes on the orchestrator node.",
	OrchestratorCpuAllocatedGaugeName:    "Total vCPUs allocated to running sandboxes on the orchestrator node.",
	OrchestratorMemoryAllocatedGaugeName: "Total memory allocated to running sandboxes on the orchestrator node.",
	OrchestratorDiskAllocatedGaugeName:   "Total disk space allocated to running sandboxes on the orchestrator node.",
	OrchestratorMemoryGuestGaugeName:     "Guest memory of running sandboxes on the orchestrator node, by page state.",
	OrchestratorHugePagesFreeGaugeName:   "Hugepages the orchestrator node can still allocate: the pool ceiling less used and reserved pages.",
	SandboxRamUsedGaugeName:              "Amount of RAM used by the sandbox.",
	SandboxRamTotalGaugeName:             "Amount of RAM available to the sandbox.",
	SandboxRamCacheGaugeName:             "Amount of RAM used by the page cache in the sandbox.",
	SandboxCpuTotalGaugeName:             "Amount of CPU available to the sandbox.",
	SandboxCpuPossibleGaugeName:          "Number of CPUs the sandbox guest can bring online.",
	SandboxCpuTargetGaugeName:            "Number of online CPUs last requested from the sandbox guest, 0 when none was.",
	SandboxCpuTargetAttemptsGaugeName:    "Attempts the sandbox guest made at reaching the requested CPU count.",
	SandboxCpuWritePendingGaugeName:      "How long a CPU online or offline write has been running in the sandbox guest, 0 when none is.",
	SandboxDiskUsedGaugeName:             "Amount of disk space used by the sandbox.",
	SandboxDiskTotalGaugeName:            "Amount of disk space available to the sandbox.",
	TeamSandboxRunningGaugeName:          "The number of sandboxes running for the team in the interval.",
	SandboxCountGaugeName:                "Number of running sandbox instances per team.",

	OrchestratorTemplateCacheEntriesGaugeName:           "Templates currently resident in the orchestrator's template cache.",
	OrchestratorTemplateCachePinnedGaugeName:            "Resident templates pinned by at least one live sandbox, and so exempt from eviction.",
	OrchestratorTemplateCacheMappingEntriesGaugeName:    "Total header mapping entries held by resident templates.",
	OrchestratorTemplateCacheMappingBytesGaugeName:      "Approximate heap bytes held by resident templates' header mappings.",
	OrchestratorTemplateCachePinnedRefsGaugeName:        "Outstanding template pins, one per holder, so shared builds and leak magnitude are visible.",
	OrchestratorTemplateCacheOldestPinAgeGaugeName:      "Age of the oldest outstanding template pin. A pin never ages out on its own.",
	OrchestratorTemplateCacheLayerEntriesGaugeName:      "Templates resident in the template cache, by how they were inserted (kind). Sums to entries.",
	OrchestratorTemplateCacheLayerMappingBytesGaugeName: "Approximate heap bytes held by resident templates' header mappings, by kind and chain generation band. Sums to mapping_bytes.",
	OrchestratorTemplateCacheLayersUnlandedGaugeName:    "Resident pause layers whose own upload failed for good, so this node holds the only copy. Read against orchestrator.snapshot.upload.failed.",

	ApiOrchestratorNodesWithoutHugepageCeiling: "Ready nodes the hugepage placement limit cannot bound, by reason (no_capacity | no_page_size). Every API replica reports the whole fleet: max across replicas, not sum.",

	ApiRedisStorageRecordsForm:            "Sandbox records the healer's last sweep counted (form=sandbox; the team-tagged form is retired and the attribute stays so the series continues). Every API replica reports the whole store: max across replicas, not sum.",
	ApiRedisStorageCensusComplete:         "Whether the healer's last sweep counted every sandbox (1 or 0): 0 when a team's scan failed and was skipped, the expiration walk failed, or a probe was refused; the census authorises nothing unless complete.",
	ApiRedisStorageIndexHealLastSweep:     "Repairs the healer's most recent sweep made on this replica, by kind (readded|removed|deleted_stale); compared with previous_sweep by the rising-drift rule",
	ApiRedisStorageIndexHealPreviousSweep: "Repairs the healer's sweep before the most recent made on this replica, by kind (readded|removed|deleted_stale); absent until the replica's second sweep",
}

var gaugeIntUnits = map[GaugeIntType]string{
	OrchestratorGOGCOutcomeGaugeName:     "1",
	FirecrackerProcesses:                 "{process}",
	FirecrackerProcessesUntracked:        "{process}",
	FirecrackerProcessesOverMaxLength:    "{process}",
	FirecrackerProcessesUnknownMaxLength: "{process}",
	FirecrackerTrackerSuccess:            "1",
	FirecrackerTrackerLastSuccessAge:     "s",
	ApiOrchestratorCountMeterName:        "{orchestrator}",
	OrchestratorStatusGaugeName:          "{orchestrator}",
	OrchestratorSandboxLimitGaugeName:    "{sandbox}",
	OrchestratorCpuAllocatedGaugeName:    "{count}",
	OrchestratorMemoryAllocatedGaugeName: "{By}",
	OrchestratorDiskAllocatedGaugeName:   "{By}",
	OrchestratorMemoryGuestGaugeName:     "{By}",
	OrchestratorHugePagesFreeGaugeName:   "{page}",
	SandboxRamUsedGaugeName:              "{By}",
	SandboxRamTotalGaugeName:             "{By}",
	SandboxRamCacheGaugeName:             "{By}",
	SandboxCpuTotalGaugeName:             "{count}",
	SandboxCpuPossibleGaugeName:          "{count}",
	SandboxCpuTargetGaugeName:            "{count}",
	SandboxCpuTargetAttemptsGaugeName:    "{attempt}",
	SandboxCpuWritePendingGaugeName:      "ms",
	SandboxDiskUsedGaugeName:             "{By}",
	SandboxDiskTotalGaugeName:            "{By}",
	TeamSandboxRunningGaugeName:          "{sandbox}",
	SandboxCountGaugeName:                "{sandbox}",

	OrchestratorTemplateCacheEntriesGaugeName:           "{template}",
	OrchestratorTemplateCachePinnedGaugeName:            "{template}",
	OrchestratorTemplateCacheMappingEntriesGaugeName:    "{entry}",
	OrchestratorTemplateCacheMappingBytesGaugeName:      "{By}",
	OrchestratorTemplateCachePinnedRefsGaugeName:        "{pin}",
	OrchestratorTemplateCacheOldestPinAgeGaugeName:      "s",
	OrchestratorTemplateCacheLayerEntriesGaugeName:      "{template}",
	OrchestratorTemplateCacheLayerMappingBytesGaugeName: "{By}",
	OrchestratorTemplateCacheLayersUnlandedGaugeName:    "{layer}",

	ApiOrchestratorNodesWithoutHugepageCeiling: "{node}",

	ApiRedisStorageRecordsForm:            "{record}",
	ApiRedisStorageCensusComplete:         "1",
	ApiRedisStorageIndexHealLastSweep:     "{repair}",
	ApiRedisStorageIndexHealPreviousSweep: "{repair}",
}

func GetCounter(meter metric.Meter, name CounterType) (metric.Int64Counter, error) {
	desc := counterDesc[name]
	unit := counterUnits[name]

	return meter.Int64Counter(string(name),
		metric.WithDescription(desc),
		metric.WithUnit(unit),
	)
}

// GetObservableCounter creates the counter with the given callbacks; pass none
// to observe it from a meter.RegisterCallback registration instead.
func GetObservableCounter(meter metric.Meter, name ObservableCounterType, callbacks ...metric.Int64Callback) (metric.Int64ObservableCounter, error) {
	opts := []metric.Int64ObservableCounterOption{
		metric.WithDescription(observableCounterDesc[name]),
		metric.WithUnit(observableCounterUnits[name]),
	}
	for _, callback := range callbacks {
		opts = append(opts, metric.WithInt64Callback(callback))
	}

	return meter.Int64ObservableCounter(string(name), opts...)
}

func GetObservableUpDownCounter(meter metric.Meter, name ObservableUpDownCounterType, callback metric.Int64Callback) (metric.Int64ObservableUpDownCounter, error) {
	desc := observableUpDownCounterDesc[name]
	unit := observableUpDownCounterUnits[name]

	return meter.Int64ObservableUpDownCounter(string(name),
		metric.WithDescription(desc),
		metric.WithUnit(unit),
		metric.WithInt64Callback(callback),
	)
}

func GetGaugeFloat(meter metric.Meter, name GaugeFloatType) (metric.Float64ObservableGauge, error) {
	desc := gaugeFloatDesc[name]
	unit := gaugeFloatUnits[name]

	return meter.Float64ObservableGauge(string(name),
		metric.WithDescription(desc),
		metric.WithUnit(unit),
	)
}

func GetGaugeInt(meter metric.Meter, name GaugeIntType) (metric.Int64ObservableGauge, error) {
	desc := gaugeIntDesc[name]
	unit := gaugeIntUnits[name]

	return meter.Int64ObservableGauge(string(name),
		metric.WithDescription(desc),
		metric.WithUnit(unit),
	)
}

var histogramDesc = map[HistogramType]string{
	ApiRedisReservationQuotaExcess:          "Positive excess above the team limit at refresh by basis (running index or running plus pending charges)",
	ApiRedisStoragePublisherPublishDuration: "Duration of a single Redis PUBLISH round-trip from the storage publisher",
	ApiRedisScriptDuration:                  "Round trip of one Lua script run against the sandbox store, by script",
	ApiSandboxListAge:                       "Age of a served sandbox list: the store sweep's duration for a read, the wait from the sweep's start for a joined (shared) read, the snapshot's lag for a hit",
	ApiSandboxPausedExpiryRunDuration:       "Duration of one paused-sandbox expiry sweep run, by result",
	ApiSandboxDataDeletionPassDuration:      "Duration of one job of the sandbox data deletion pass, by result",
	ApiRedisStorageListGets:                 "Commands one bulk record read issued, by the sandbox list, the evictor or the node reconcile: one GET per record on the sandbox-tagged keys",

	FPHRunDurationName:                                "Duration of a completed free-page-hinting drain or run, labeled by phase",
	FPHStopDurationName:                               "Duration of the stop of an abandoned hinting cycle, acknowledgement wait included",
	FPHRunFaultsName:                                  "Demand faults the serve loop resolved for one sandbox across a periodic hinting attempt (window=run) and over the interval that followed a tick (window=interval), labeled by kind (served pages, deferred installs, wp faults, deferred wp resolves) and outcome: the attempt's run outcome, or for a tick that attempted nothing the skip reason or observe-only, which is the baseline an attempt is read against",
	NetworkSlotReturnDurationName:                     "Network slot return attempt duration, by network_version, phase (total including reuse delay or cleanup after it), and result (success, shutdown, retained, error)",
	OrchestratorBlockCachePunchDuration:               "Time inside one block cache hole punch, by source (zero_run|zeroes_request|fold|export|grow) and result (removed: MADV_REMOVE; zeroed: refused, the time includes zero-filling the range)",
	OrchestratorBlockCacheCloseDuration:               "Time of each step of closing a block cache, by op (lease_wait: waiting for a busy mapping; unmap: munmap of the cache mapping; remove: deleting its file) and result (ok|error)",
	OrchestratorUploadFrameBudgetWait:                 "Time blocked waiting for compressed frame memory, by owner (upload or cache)",
	OrchestratorPrefetchBufferWaitDuration:            "Time spent waiting for a prefetch buffer, by mode and result (acquired: got a buffer; timeout: the context deadline passed first; cancelled: the context was cancelled first)",
	NetworkEgressRetirementDurationName:               "Time waiting for execution-owned egress flows to close before other network release subscribers, by result (success, timeout, error)",
	BuildDurationHistogramName:                        "Time taken to build a template",
	BuildPhaseDurationHistogramName:                   "Time taken to build each phase of a template",
	BuildStepDurationHistogramName:                    "Time taken to build each step of a template",
	BuildRootfsSizeHistogramName:                      "Size of the built template rootfs in bytes",
	OrchestratorSandboxCreateDurationName:             "Time taken to create a sandbox",
	OrchestratorSandboxExecutionDurationName:          "Time a single sandbox execution ran, from the guest being ready until it stopped executing, labeled by stop reason",
	OrchestratorEnvdUpgradeDurationName:               "Wall-time of a resume-time envd upgrade (delivery + trigger + WaitForEnvd)",
	OrchestratorEnvdUpgradePhaseDurationName:          "Wall-time of one resume-time envd upgrade phase (resolve|deliver|ready); resolve is absent from the combined histogram",
	WaitForEnvdDurationHistogramName:                  "Time taken for Envd to initialize successfully",
	SandboxMemoryResizeWaitHistogramName:              "Time a start that changed its plugged memory waited for Firecracker and envd to confirm it, by outcome and start_type",
	SandboxMemoryShrinkDurationHistogramName:          "Time a start's memory shrink took, by outcome and phase (envd, unplug, settle, limit, total)",
	SandboxMemoryShrinkUnpluggedHistogramName:         "Memory a start's shrink unplugged from the guest, by outcome",
	SandboxMemoryShrinkShortfallHistogramName:         "Memory a start's shrink kept above the size asked for, by outcome",
	SandboxMemoryShrinkReclaimedHistogramName:         "Page cache envd reclaimed in the guest before a shrink unplugged",
	SandboxMemoryShrinkMappedUnfitHistogramName:       "Mapped page cache a shrink left no room for beside the workload, by outcome",
	SandboxMemoryShrinkReleasedHistogramName:          "Huge pages a release gave back to the node after a shrink, by outcome",
	SandboxMemoryShrinkReleaseDurationHistogramName:   "Time a release of an unplugged slot's huge pages took after a shrink, by outcome",
	SandboxMemoryResizePlugHistogramName:              "Time a start that changed its plugged memory waited for Firecracker to report the requested memory plugged (or gave up), by outcome and start_type",
	SandboxMemoryResizeConfirmHistogramName:           "Time from Firecracker reporting a start's requested memory plugged until envd confirmed it in use (or the start gave up), by outcome and start_type",
	EnvdInitTimestampAgeHistogramName:                 "Age of the host timestamp carried by the served envd /init when its response arrived, on a handle's first customer start that succeeded. envd steps the guest clock to that timestamp, so this bounds how far behind the host the guest clock is left by it: the age also holds the rest of the handler and the response's transit, which come after the step, and an envd that corrects the timestamp (clock_correction) removes its own share before the step",
	EnvdInitClockCorrectionHistogramName:              "Time envd added to the served /init timestamp before its clock rules, its own time from reading the request body to those rules whether or not they stepped the clock, in whole milliseconds as reported on X-Envd-Init-Clock-Correction, on a handle's first customer start that succeeded; absent when the envd sends no such header",
	EnvdCollapseDurationHistogramName:                 "Time taken for the pre-pause envd heap collapse round-trip",
	GuestSyncDurationHistogramName:                    "Time taken for the mandatory pre-pause guest sync (filesystem-only pause)",
	PauseDurationHistogramName:                        "Time taken to pause a sandbox, labeled by fs_only (filesystem-only vs memory) and success",
	GuestRebootDurationHistogramName:                  "Time from a guest reset to envd answering on the sandbox's next boot, labeled by guest_os and path",
	SnapshotProcessMemoryDurationName:                 "Time to export+diff the memory file during a pause snapshot (memory pauses only), labeled by in_place, deferred, frozen, balloon_mode and success",
	SnapshotProcessRootfsDurationName:                 "Time to export+diff the rootfs during a pause snapshot, labeled by fs_only, deferred, frozen, in_place and success",
	SnapshotRootfsSealDurationName:                    "Time for the background deferred rootfs reflink seal (off the pause critical path), labeled by in_place and success",
	SnapshotGuestFreezeDurationName:                   "Wall time the guest is frozen during an in-place checkpoint, from the FC pause call to the in-place resume, labeled by deferred, fs_only (filesystem-only, no memory export), balloon_mode and success; success=false means the resume ran on the pause-failure cleanup path",
	CheckpointDurationName:                            "Wall time of one Checkpoint RPC from the route decision to the reply, labeled by in_place, fs_only, route, balloon_mode, deferred and success: the per-route latency the checkpoint counter only counts, with deferred separating the CoW-window and synchronous-copy arms of an in-place reporting checkpoint",
	SnapshotMemorySealDurationName:                    "Time for the background CoW-window memory capture (off the in-place resume critical path), labeled by success",
	OrchestratorSandboxMemfileDedupDurationName:       "Background memfile dedup latency, from the provisional header's creation at pause to the durable-header swap",
	OrchestratorSandboxPauseAdmissionWaitDurationName: "Time snapshot admission waited on the durable parent header whenever it waited (outcome ready_after_wait/refused), and the guest-agent probe's own round trip under its outcomes (envd_healthy/envd_unhealthy/envd_unhealthy_proceeded)",
	OrchestratorSandboxStartGateWaitDurationName:      "Time a start waited for a per-node start slot, one sample per acquire attempt, labeled by kind (create|resume|checkpoint|harvest) and outcome (acquired|cancelled|refused); a create never waits, so its samples are zero",
	OrchestratorEnvdOfflineUpgradeDurationName:        "Wall-time of the offline cold-boot envd rootfs swap (jailed debugfs)",
	OrchestratorEnvdBinaryCacheSourceStatDurationName: "Wall-time of the resume path's stat of the host envd binary on its mount, by result (ok|error)",
	OrchestratorFsRecoveryDurationName:                "Wall-time of the jailed pre-boot e2fsck run on a cold boot",

	PauseResumePrefetchHarvestDurationName:     "Time the resume prefetch harvest held a start slot (throwaway resume, trace collection, reap), by result and path",
	PauseResumePrefetchHarvestPagesName:        "Harvested resume-prefetch trace size in 2 MiB blocks, per successful harvest, by path (pause | checkpoint)",
	PauseResumePrefetchSealWaitDurationName:    "Time the prefetch harvest waited for the deferred seals (in-place memfile, then rootfs) before its warm resume, by result and path",
	PauseResumePrefetchPersistWaitDurationName: "Time the prefetch harvest waited for the in-flight snapshot upload before persisting the mapping",

	EnvdFreezeDurationHistogramName:     "Round-trip duration of the pre-pause workload freeze call, per pause",
	EnvdFreezeSweepHistogramName:        "Time envd spent issuing cgroup.freeze writes, per pause (scales with cgroup count)",
	EnvdFreezeWaitHistogramName:         "Time envd spent waiting for cgroups to quiesce, per pause (scales with guest I/O depth)",
	EnvdFreezeVisitedHistogramName:      "Cgroups the pre-pause freeze walk examined, per pause. Sizes the walk's bound: the bound should sit an order of magnitude above this",
	EnvdFreezeAuditHistogramName:        "Resume-time audit of the frozen cgroup set, by kind: escaped (ran through the snapshot, whether created after the sweep or missed by a truncated or failed one -- read alongside freeze.truncated and the failed outcome) and violations (a cgroup the resume depends on was frozen -- a bug, expected to be zero)",
	EnvdFreezeCgroupsHistogramName:      "Cgroups affected by a pre-pause freeze, per pause, split by outcome",
	EnvdUnfreezeDurationHistogramName:   "Round-trip duration of the pause-rollback workload thaw call, per rollback",
	EnvdFsthawDurationHistogramName:     "Round-trip duration of a rootfs thaw attempt after an in-place resume of a filesystem-only checkpoint (native /fsthaw or fsfreeze -u via exec), labeled by attempt and success; a final failure tears the sandbox down",
	EnvdMemoryProtectionHistogramName:   "Memory protection configured on envd's cgroup chain as the guest reports it on /init, at most once per start (when the first /init's header decodes), by kind: request (envd's own memory.min) and floor (the minimum of memory.min over the chain below the root, envd's own cgroup included; 0 means some level carries none, there is no level at all because envd is in the root cgroup, or a value could not be read -- the init instruments' protection attribute is what tells the unreadable case apart, as unknown rather than unprotected). Values are truncated to MiB, so a setting below 1 MiB records as 0, and capped at the sandbox's own RAM, since nothing can protect more memory than the guest has: a sample equal to the sandbox's RAM means at least that, and an unbounded request (memory.min = max) is the extreme case that reaches it, though any request above the guest's RAM does; a sandbox whose RAM the recording does not know records the value uncapped. The exact byte count is on the envd-init span",
	UffdStartupPagesHistogramName:       "Demand-fault pages a guest needed to reach a successful envd init, per start",
	UffdStartupSourcePagesHistogramName: "Subset of startup demand-fault pages pulled from the source (e.g. GCS), per start",
	UffdStartupBytesHistogramName:       "Bytes faulted into a guest to reach a successful envd init, per start",

	UffdPostStartPagesHistogramName:           "Demand-fault pages a guest needed after a successful envd init, per start and window (time since that init)",
	UffdPostStartSourcePagesHistogramName:     "Subset of post-start demand-fault pages pulled from the source (e.g. GCS), per start and window",
	UffdPostStartServeTimeHistogramName:       "Time spent serving the guest's demand faults after a successful envd init, summed over faults (concurrent faults overlap, so it can exceed the window). Excludes time a fault waits in the deferred queue after EAGAIN, so it understates the guest's wait during balloon drains and REMOVE batches. Per start and window",
	UffdPostStartSourceServeTimeHistogramName: "Subset of post-start demand-fault serve time spent on pages pulled from the source, per start and window",

	TCPFirewallConnectionDurationHistogramName:    "Duration of TCP firewall proxied connections",
	TCPFirewallConnectionsPerSandboxHistogramName: "Number of active TCP firewall connections per sandbox",

	IngressProxyConnectionDurationHistogramName:    "Duration of ingress proxy connections",
	IngressProxyConnectionsPerSandboxHistogramName: "Number of active ingress proxy connections per sandbox",

	// Firecracker net histograms (direction=tx/rx attribute; TX-only carry direction=tx)
	SandboxFCNetBytes:                 "Distribution of Firecracker VMM bytes per metrics flush",
	SandboxFCNetPackets:               "Distribution of Firecracker VMM packets per metrics flush",
	SandboxFCNetCount:                 "Distribution of Firecracker VMM I/O operations per metrics flush",
	SandboxFCNetRateLimiterThrottled:  "Distribution of Firecracker VMM ops throttled by rate limiter per metrics flush",
	SandboxFCNetRateLimiterEventCount: "Distribution of Firecracker VMM TX rate limiter events per metrics flush",
	SandboxFCNetRemainingReqs:         "Distribution of Firecracker VMM TX queue remaining-request events per metrics flush",

	SandboxFCVsockRateLimiterThrottled: "Distribution of Firecracker vsock TX ops throttled by rate limiter per metrics flush",

	// Firecracker block histograms (direction=read/write attribute)
	SandboxFCBlockBytes:                 "Distribution of Firecracker VMM block bytes per metrics flush",
	SandboxFCBlockCount:                 "Distribution of Firecracker VMM block I/O operations per metrics flush",
	SandboxFCBlockQueueEventCount:       "Distribution of Firecracker VMM block queue notifications per metrics flush",
	SandboxFCBlockRateLimiterThrottled:  "Distribution of Firecracker VMM block ops throttled by rate limiter per metrics flush",
	SandboxFCBlockRateLimiterEventCount: "Distribution of Firecracker VMM block rate limiter events per metrics flush",
	SandboxFCBlockIOEngineThrottled:     "Distribution of Firecracker VMM block ops throttled by io_uring engine per metrics flush",
	SandboxFCBlockRemainingReqs:         "Distribution of Firecracker VMM block queue remaining-request events per metrics flush",
	SandboxFCInstanceStartDuration:      "Time Firecracker took to answer InstanceStart on a cold boot, by success",

	SnapshotDiffBytes:  "Per-snapshot dirty/empty bytes per file",
	SnapshotDiffRatio:  "Per-snapshot dirty/empty as fraction of total mapped size (1.0 = 100%)",
	SnapshotTotalBytes: "Per-snapshot total mapped size of the file",

	UploadUncompressedBytes: "Per-upload uncompressed artifact size",
	UploadCompressedBytes:   "Per-upload compressed artifact size",
	UploadCompressionRatio:  "Per-upload compressed/uncompressed ratio (1.0 = no compression)",

	ClientProxyResumeParkingWaitDurationName: "Time a request waited in the client proxy parking lot, labeled by outcome (served|budget_exhausted|canceled|error)",
}

var histogramUnits = map[HistogramType]string{
	ApiRedisReservationQuotaExcess:          "{sandbox}",
	ApiRedisStoragePublisherPublishDuration: "ms",
	ApiRedisScriptDuration:                  "ms",
	ApiSandboxListAge:                       "ms",
	ApiSandboxPausedExpiryRunDuration:       "ms",
	ApiSandboxDataDeletionPassDuration:      "ms",
	ApiRedisStorageListGets:                 "{command}",

	FPHRunDurationName:                                "ms",
	FPHStopDurationName:                               "ms",
	FPHRunFaultsName:                                  "{fault}",
	NetworkSlotReturnDurationName:                     "ms",
	OrchestratorBlockCachePunchDuration:               "ms",
	OrchestratorBlockCacheCloseDuration:               "ms",
	OrchestratorUploadFrameBudgetWait:                 "ms",
	OrchestratorPrefetchBufferWaitDuration:            "s",
	NetworkEgressRetirementDurationName:               "ms",
	BuildDurationHistogramName:                        "ms",
	BuildPhaseDurationHistogramName:                   "ms",
	BuildStepDurationHistogramName:                    "ms",
	BuildRootfsSizeHistogramName:                      "{By}",
	OrchestratorSandboxCreateDurationName:             "ms",
	OrchestratorSandboxExecutionDurationName:          "ms",
	OrchestratorEnvdUpgradeDurationName:               "ms",
	OrchestratorEnvdUpgradePhaseDurationName:          "ms",
	OrchestratorEnvdOfflineUpgradeDurationName:        "ms",
	OrchestratorEnvdBinaryCacheSourceStatDurationName: "ms",
	OrchestratorFsRecoveryDurationName:                "ms",
	WaitForEnvdDurationHistogramName:                  "ms",
	SandboxMemoryResizeWaitHistogramName:              "ms",
	SandboxMemoryShrinkDurationHistogramName:          "ms",
	SandboxMemoryShrinkUnpluggedHistogramName:         "{By}",
	SandboxMemoryShrinkShortfallHistogramName:         "{By}",
	SandboxMemoryShrinkReclaimedHistogramName:         "{By}",
	SandboxMemoryShrinkMappedUnfitHistogramName:       "{By}",
	SandboxMemoryShrinkReleasedHistogramName:          "{By}",
	SandboxMemoryShrinkReleaseDurationHistogramName:   "ms",
	SandboxMemoryResizePlugHistogramName:              "ms",
	SandboxMemoryResizeConfirmHistogramName:           "ms",
	EnvdInitTimestampAgeHistogramName:                 "ms",
	EnvdInitClockCorrectionHistogramName:              "ms",
	EnvdCollapseDurationHistogramName:                 "ms",
	GuestSyncDurationHistogramName:                    "ms",
	PauseDurationHistogramName:                        "ms",
	GuestRebootDurationHistogramName:                  "ms",
	SnapshotProcessMemoryDurationName:                 "ms",
	SnapshotProcessRootfsDurationName:                 "ms",
	SnapshotRootfsSealDurationName:                    "ms",
	SnapshotGuestFreezeDurationName:                   "ms",
	CheckpointDurationName:                            "ms",
	SnapshotMemorySealDurationName:                    "ms",
	OrchestratorSandboxMemfileDedupDurationName:       "ms",
	OrchestratorSandboxPauseAdmissionWaitDurationName: "ms",
	OrchestratorSandboxStartGateWaitDurationName:      "ms",
	PauseResumePrefetchHarvestDurationName:            "ms",
	PauseResumePrefetchHarvestPagesName:               "{page}",
	PauseResumePrefetchSealWaitDurationName:           "ms",
	PauseResumePrefetchPersistWaitDurationName:        "ms",
	EnvdFreezeDurationHistogramName:                   "ms",
	EnvdFreezeSweepHistogramName:                      "ms",
	EnvdFreezeWaitHistogramName:                       "ms",
	EnvdFreezeVisitedHistogramName:                    "{cgroup}",
	EnvdFreezeAuditHistogramName:                      "{cgroup}",
	EnvdFreezeCgroupsHistogramName:                    "{cgroup}",
	EnvdUnfreezeDurationHistogramName:                 "ms",
	EnvdFsthawDurationHistogramName:                   "ms",
	EnvdMemoryProtectionHistogramName:                 "MiBy",
	UffdStartupPagesHistogramName:                     "{page}",
	UffdStartupSourcePagesHistogramName:               "{page}",
	UffdStartupBytesHistogramName:                     "{By}",
	UffdPostStartPagesHistogramName:                   "{page}",
	UffdPostStartSourcePagesHistogramName:             "{page}",
	UffdPostStartServeTimeHistogramName:               "ms",
	UffdPostStartSourceServeTimeHistogramName:         "ms",
	TCPFirewallConnectionDurationHistogramName:        "ms",
	TCPFirewallConnectionsPerSandboxHistogramName:     "{connection}",

	IngressProxyConnectionDurationHistogramName:    "ms",
	IngressProxyConnectionsPerSandboxHistogramName: "{connection}",

	// Firecracker net histograms
	SandboxFCNetBytes:                 "{By}",
	SandboxFCNetPackets:               "{packet}",
	SandboxFCNetCount:                 "{op}",
	SandboxFCNetRateLimiterThrottled:  "{op}",
	SandboxFCNetRateLimiterEventCount: "{event}",
	SandboxFCNetRemainingReqs:         "{event}",

	SandboxFCVsockRateLimiterThrottled: "{op}",

	// Firecracker block histograms
	SandboxFCBlockBytes:                 "{By}",
	SandboxFCBlockCount:                 "{op}",
	SandboxFCBlockQueueEventCount:       "{event}",
	SandboxFCBlockRateLimiterThrottled:  "{op}",
	SandboxFCBlockRateLimiterEventCount: "{event}",
	SandboxFCBlockIOEngineThrottled:     "{op}",
	SandboxFCBlockRemainingReqs:         "{event}",
	SandboxFCInstanceStartDuration:      "ms",

	SnapshotDiffBytes:  "{By}",
	SnapshotDiffRatio:  "{1}",
	SnapshotTotalBytes: "{By}",

	UploadUncompressedBytes: "{By}",
	UploadCompressedBytes:   "{By}",
	UploadCompressionRatio:  "{1}",

	ClientProxyResumeParkingWaitDurationName: "ms",
}

// GetHistogram returns an Int64 histogram with the registered description and
// unit. It sets no bucket boundaries: histogramAggregation discards them.
func GetHistogram(meter metric.Meter, name HistogramType) (metric.Int64Histogram, error) {
	desc := histogramDesc[name]
	unit := histogramUnits[name]

	return meter.Int64Histogram(string(name),
		metric.WithDescription(desc),
		metric.WithUnit(unit),
	)
}

func GetFloatHistogram(meter metric.Meter, name HistogramType) (metric.Float64Histogram, error) {
	desc := histogramDesc[name]
	unit := histogramUnits[name]

	return meter.Float64Histogram(string(name),
		metric.WithDescription(desc),
		metric.WithUnit(unit),
	)
}

type TimerFactory struct {
	duration metric.Int64Histogram
	bytes    metric.Int64Counter
	count    metric.Int64Counter
}

func NewTimerFactory(
	blocksMeter metric.Meter,
	metricName, durationDescription, bytesDescription, counterDescription string,
) (TimerFactory, error) {
	duration, err := blocksMeter.Int64Histogram(metricName,
		metric.WithDescription(durationDescription),
		metric.WithUnit("ms"),
	)
	if err != nil {
		return TimerFactory{}, fmt.Errorf("failed to get slices metric: %w", err)
	}

	bytes, err := blocksMeter.Int64Counter(metricName,
		metric.WithDescription(bytesDescription),
		metric.WithUnit("By"),
	)
	if err != nil {
		return TimerFactory{}, fmt.Errorf("failed to create total bytes requested metric: %w", err)
	}

	count, err := blocksMeter.Int64Counter(metricName,
		metric.WithDescription(counterDescription),
	)
	if err != nil {
		return TimerFactory{}, fmt.Errorf("failed to create total page faults metric: %w", err)
	}

	return TimerFactory{duration, bytes, count}, nil
}

// FloatTimerFactory records duration as fractional milliseconds so sub-ms
// operations aren't truncated to 0. The duration histogram and event counter
// share <metricName> (rate()-friendly); only the bytes counter splits out to
// <metricName>.size so Grafana's unit detection doesn't conflate ms with By.
type FloatTimerFactory struct {
	duration metric.Float64Histogram
	bytes    metric.Int64Counter
	count    metric.Int64Counter
}

// SubMillisecondMsBuckets resolve sub-ms operations (mmap / cache hits) that the
// default OTEL buckets (first boundary 5ms) collapse into one, while still
// covering remote reads to ~10s.
var SubMillisecondMsBuckets = []float64{
	0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000,
}

func NewFloatTimerFactory(
	meter metric.Meter,
	metricName, durationDescription, bytesDescription string,
) (FloatTimerFactory, error) {
	duration, err := meter.Float64Histogram(metricName,
		metric.WithDescription(durationDescription),
		metric.WithUnit("ms"),
		metric.WithExplicitBucketBoundaries(SubMillisecondMsBuckets...),
	)
	if err != nil {
		return FloatTimerFactory{}, fmt.Errorf("failed to create duration histogram: %w", err)
	}

	bytes, err := meter.Int64Counter(metricName+".size",
		metric.WithDescription(bytesDescription),
		metric.WithUnit("By"),
	)
	if err != nil {
		return FloatTimerFactory{}, fmt.Errorf("failed to create bytes counter: %w", err)
	}

	count, err := meter.Int64Counter(metricName,
		metric.WithDescription("Total "+metricName+" events recorded"),
	)
	if err != nil {
		return FloatTimerFactory{}, fmt.Errorf("failed to create count counter: %w", err)
	}

	return FloatTimerFactory{duration, bytes, count}, nil
}

func (f *FloatTimerFactory) Record(ctx context.Context, dur time.Duration, total int64, attrs metric.MeasurementOption) {
	f.duration.Record(ctx, float64(dur)/float64(time.Millisecond), attrs)
	f.bytes.Add(ctx, total, attrs)
	f.count.Add(ctx, 1, attrs)
}

// Record records one operation that was timed elsewhere: its duration in
// whole milliseconds, the bytes it moved and one count, under precomputed
// attributes. For replaying samples another process measured.
func (f *TimerFactory) Record(ctx context.Context, dur time.Duration, total int64, attrs metric.MeasurementOption) {
	f.duration.Record(ctx, dur.Milliseconds(), attrs)
	f.bytes.Add(ctx, total, attrs)
	f.count.Add(ctx, 1, attrs)
}

func (f *TimerFactory) Begin(kv ...attribute.KeyValue) *Stopwatch {
	return &Stopwatch{
		histogram: f.duration,
		sum:       f.bytes,
		count:     f.count,
		start:     time.Now(),
		kv:        kv,
	}
}

type Stopwatch struct {
	histogram  metric.Int64Histogram
	sum, count metric.Int64Counter
	start      time.Time
	kv         []attribute.KeyValue
}

const (
	resultAttr        = "result"
	resultTypeSuccess = "success"
	resultTypeFailure = "failure"
)

var (
	// Pre-allocated result attributes for use with PrecomputeAttrs.
	Success = attribute.String(resultAttr, resultTypeSuccess)
	Failure = attribute.String(resultAttr, resultTypeFailure)
)

func (t Stopwatch) Success(ctx context.Context, total int64, kv ...attribute.KeyValue) {
	t.end(ctx, resultTypeSuccess, total, kv...)
}

func (t Stopwatch) Failure(ctx context.Context, total int64, kv ...attribute.KeyValue) {
	t.end(ctx, resultTypeFailure, total, kv...)
}

func (t Stopwatch) end(ctx context.Context, result string, total int64, kv ...attribute.KeyValue) {
	kv = append(kv, attribute.KeyValue{Key: resultAttr, Value: attribute.StringValue(result)})
	kv = append(t.kv, kv...)
	opt := metric.WithAttributeSet(attribute.NewSet(kv...))
	t.RecordRaw(ctx, total, opt)
}

// PrecomputeAttrs builds a reusable MeasurementOption from the given attribute
// key-values. The option must include all attributes (including "result").
// Use with Stopwatch.Record to avoid per-call attribute allocation.
func PrecomputeAttrs(kv ...attribute.KeyValue) metric.MeasurementOption {
	return metric.WithAttributeSet(attribute.NewSet(kv...))
}

// RecordRaw records an operation using a precomputed attribute option, it does
// not include any previous attributes passed at Begin(). Zero-allocation
// alternative to Success/Failure for hot paths.
func (t Stopwatch) RecordRaw(ctx context.Context, total int64, allAttrs metric.MeasurementOption) {
	amount := time.Since(t.start).Milliseconds()
	t.histogram.Record(ctx, amount, allAttrs)
	t.sum.Add(ctx, total, allAttrs)
	t.count.Add(ctx, 1, allAttrs)
}
