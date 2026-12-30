package sandboxtypes

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxconfig"
	runtimetypes "github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

func NewSandbox(
	sandboxID string,
	templateID string,
	clientID string,
	alias *string,
	executionID string,
	teamID uuid.UUID,
	buildID uuid.UUID,
	metadata map[string]string,
	maxInstanceLength time.Duration,
	startTime time.Time,
	endTime time.Time,
	vcpu int64,
	totalDiskSizeMB int64,
	ramMB int64,
	kernelVersion string,
	firecrackerVersion string,
	envdVersion string,
	nodeID string,
	clusterID uuid.UUID,
	autoPause bool,
	autoPauseFilesystemOnly bool,
	autoResume *sandboxconfig.SandboxAutoResumeConfig,
	envdAccessToken *string,
	allowInternetAccess *bool,
	baseTemplateID string,
	domain *string,
	network *sandboxconfig.SandboxNetworkConfig,
	trafficAccessToken *string,
	mounts []*sandboxconfig.SandboxVolumeMountConfig,
	iam *sandboxconfig.SandboxIam,
) Sandbox {
	return Sandbox{
		SandboxID:  sandboxID,
		TemplateID: templateID,
		ClientID:   clientID,
		Alias:      alias,
		Domain:     domain,

		ExecutionID:             executionID,
		TeamID:                  teamID,
		BuildID:                 buildID,
		Metadata:                metadata,
		MaxInstanceLength:       maxInstanceLength,
		StartTime:               startTime,
		EndTime:                 endTime,
		VCpu:                    vcpu,
		TotalDiskSizeMB:         totalDiskSizeMB,
		RamMB:                   ramMB,
		KernelVersion:           kernelVersion,
		FirecrackerVersion:      firecrackerVersion,
		EnvdVersion:             envdVersion,
		EnvdAccessToken:         envdAccessToken,
		TrafficAccessToken:      trafficAccessToken,
		AllowInternetAccess:     allowInternetAccess,
		NodeID:                  nodeID,
		ClusterID:               clusterID,
		AutoPause:               autoPause,
		AutoPauseFilesystemOnly: autoPauseFilesystemOnly,
		AutoResume:              autoResume,
		State:                   StateRunning,
		BaseTemplateID:          baseTemplateID,
		Network:                 network,
		VolumeMounts:            mounts,
		Iam:                     iam,
	}
}

type Sandbox struct {
	SandboxID  string  `json:"sandboxID"`
	TemplateID string  `json:"templateID"`
	ClientID   string  `json:"clientID"`
	Alias      *string `json:"alias,omitempty"`
	Domain     *string `json:"domain,omitempty"`

	ExecutionID       string            `json:"executionID"`
	TeamID            uuid.UUID         `json:"teamID"`
	BuildID           uuid.UUID         `json:"buildID"`
	BaseTemplateID    string            `json:"baseTemplateID"`
	Metadata          map[string]string `json:"metadata"`
	MaxInstanceLength time.Duration     `json:"maxInstanceLength"`
	StartTime         time.Time         `json:"startTime"`
	EndTime           time.Time         `json:"endTime"`
	VCpu              int64             `json:"vCpu"`
	TotalDiskSizeMB   int64             `json:"totalDiskSizeMB"`
	RamMB             int64             `json:"ramMB"`
	MemoryMB          int64             `json:"memoryMB,omitempty"`
	// DiskContentMB is the part of the disk its template's own content takes,
	// which the team's free disk allowance comes on top of. It never changes
	// while the sandbox runs; 0 in a record that predates it.
	DiskContentMB int64 `json:"diskContentMB,omitempty"`
	// DiskResizes are the resizes whose outcome is not known, each on record from
	// before the node is asked for it.
	DiskResizes []DiskResize `json:"diskResizes,omitempty"`
	// MaxVCpu and MaxMemoryMB are the build's resize limits; 0 for a fixed size.
	MaxVCpu     int64 `json:"maxVCpu,omitempty"`
	MaxMemoryMB int64 `json:"maxMemoryMB,omitempty"`
	// PlacedMemoryMB is the memory placement charged the node when it was more
	// than TotalMemoryMB: a start whose size the API did not know is charged the
	// template's maximum. Only node accounting reads it, so a kill releases what
	// the start charged; billing and the API's answers keep TotalMemoryMB.
	PlacedMemoryMB int64 `json:"placedMemoryMB,omitempty"`
	// RequiredFeatures names the version-gated orchestrator capabilities the
	// sandbox's start needed, so a move to another node needs them too.
	RequiredFeatures   []string `json:"requiredFeatures,omitempty"`
	KernelVersion      string   `json:"kernelVersion"`
	FirecrackerVersion string   `json:"firecrackerVersion"`
	// FirecrackerVersionResolved records whether FirecrackerVersion is the
	// orchestrator-RESOLVED version the sandbox actually runs (frozen at
	// start, echoed on the create response) rather than the build's declared
	// version. Version-gated features branch on it: a resolved version is
	// checked exactly, an unresolved one is only an approximation of the
	// running binary. False for records predating the echoed field and for
	// sandboxes started by orchestrators that predate it.
	FirecrackerVersionResolved bool      `json:"firecrackerVersionResolved,omitempty"`
	EnvdVersion                string    `json:"envdVersion"`
	EnvdAccessToken            *string   `json:"envdAccessToken,omitempty"`
	TrafficAccessToken         *string   `json:"trafficAccessToken"`
	AllowInternetAccess        *bool     `json:"allowInternetAccess,omitempty"`
	NodeID                     string    `json:"nodeID"`
	ClusterID                  uuid.UUID `json:"clusterID"`
	AutoPause                  bool      `json:"autoPause"`
	// RefusedUntil holds a node-refused, restored auto-pause out of every
	// replica's eviction sweep until it passes.
	RefusedUntil time.Time `json:"refusedUntil,omitzero"`
	// RefusedSince is when the node first refused this sandbox's pause in the
	// current refusal episode (see RefusalEpisodeStart); the evictor's retry
	// budget counts from here.
	RefusedSince time.Time `json:"refusedSince,omitzero"`
	// EnvdRefusedSince and EnvdRefusedUntil are the guest agent's own refusal
	// episode, stamped by envd refusals alone; the evictor's bypass grace is
	// measured against it.
	EnvdRefusedSince time.Time `json:"envdRefusedSince,omitzero"`
	EnvdRefusedUntil time.Time `json:"envdRefusedUntil,omitzero"`
	// DiskRefusedSince is when the node first refused a capture of this disk
	// for lost writes. It stays set, whatever else the node refuses a pause
	// for, until a capture succeeds: see DiskLossUnresolved.
	// DiskRefusedUntil holds the sweep as RefusedUntil does: each retry costs
	// a failed build row.
	DiskRefusedSince time.Time `json:"diskRefusedSince,omitzero"`
	DiskRefusedUntil time.Time `json:"diskRefusedUntil,omitzero"`
	// RanUntil is when the node last answered for this execution, by refusing
	// a pause or completing a capture. It is kept from the first refusal for
	// lost writes to the end of the run, also once the disk is captured: such
	// a run can outlast EndTime, and its usage record then ends here.
	RanUntil time.Time `json:"ranUntil,omitzero"`
	// AutoPauseFilesystemOnly makes a timeout auto-pause take a filesystem-only
	// snapshot (no memory) instead of a full memory snapshot. Only consulted when
	// AutoPause is true; read by the evictor at pause time.
	AutoPauseFilesystemOnly bool                                      `json:"autoPauseFilesystemOnly,omitempty"`
	AutoResume              *sandboxconfig.SandboxAutoResumeConfig    `json:"autoResume,omitempty"`
	Network                 *sandboxconfig.SandboxNetworkConfig       `json:"network"`
	VolumeMounts            []*sandboxconfig.SandboxVolumeMountConfig `json:"volumeMounts"`
	// Iam records the sandbox workload identity configuration. Persisted so it
	// survives re-sync and is carried into the paused snapshot.
	Iam *sandboxconfig.SandboxIam `json:"iam,omitempty"`
	// WorkloadType, WorkloadID and WorkloadRevision are the workload the
	// creator named, empty when it named none. Persisted so they are carried
	// into the paused snapshot.
	WorkloadType     string `json:"workloadType,omitempty"`
	WorkloadID       string `json:"workloadID,omitempty"`
	WorkloadRevision string `json:"workloadRevision,omitempty"`
	// PausedTTL is how long the sandbox may stay paused after this run ends
	// before it expires. Nil means it never expires.
	PausedTTL *time.Duration `json:"pausedTtl,omitempty"`
	// PausedTTLStored records that the snapshot holds a TTL or expiry from
	// this run's resume or from a TTL set during it, so its end must clear the
	// stored expiry even when PausedTTL was removed during the run.
	PausedTTLStored bool `json:"pausedTtlStored,omitempty"`
	// NetworkPlacement is the placement the orchestrator returned for this
	// execution's successful create. Nil means the legacy per-worker network,
	// including records written before orchestrators returned a placement.
	NetworkPlacement *orchestrator.SandboxNetworkPlacement `json:"networkPlacement,omitempty"`

	State State `json:"state"`
	// TransitionID names the transition State comes from, and only a restoration that
	// names the same one puts the record back to running. The transition's owner can
	// rename it, and a restoration sent before that no longer applies. Empty while the
	// sandbox runs, and in a record that a replica without the field wrote.
	TransitionID string `json:"transitionID,omitempty"`

	// LifecycleHold names the operation outside the API's ordinary lifecycle
	// that holds this running execution, until LifecycleHoldUntil in Unix
	// milliseconds. Both are written only by the store's hold operations; an
	// expired hold is treated as released everywhere. While the hold lasts,
	// ordinary transitions, updates and replacements are refused with
	// ErrLifecycleHeld.
	LifecycleHold      string `json:"lifecycleHold,omitempty"`
	LifecycleHoldUntil int64  `json:"lifecycleHoldUntil,omitempty"`

	// RunAnalytics holds what the start of this run would have reported to
	// product analytics, for a run whose start is reported together with its
	// end. Nil means the start was reported when it happened.
	RunAnalytics *RunAnalytics `json:"runAnalytics,omitempty"`
}

// RunAnalytics is the part of a run's start report that the stored record
// does not otherwise keep: the caller's SDK details from the request and the
// start's own measurements. Any API replica may end the run, so it travels
// with the record.
type RunAnalytics struct {
	// ExecutionID is the run these values belong to. A record of a later run
	// that still carries them must not report them as its own.
	ExecutionID string `json:"executionID"`
	// StartedAt is when the start would have been reported, used as the
	// time of the combined report.
	StartedAt time.Time `json:"startedAt"`
	// Properties are the start-only properties, as they would have been sent.
	Properties map[string]any `json:"properties,omitempty"`
}

// TotalMemoryMB is the memory the sandbox runs with. RamMB is boot RAM, and
// MemoryMB the whole memory once the sandbox has grown above it; 0 until then.
func (s Sandbox) TotalMemoryMB() int64 {
	return max(s.RamMB, s.MemoryMB)
}

// Held reports whether the record is held at now: a hold past its deadline
// is released.
func (s Sandbox) Held(now time.Time) bool {
	return s.LifecycleHold != "" && now.UnixMilli() < s.LifecycleHoldUntil
}

func (s Sandbox) LoggerMetadata() sbxlogger.SandboxMetadata {
	workload := runtimetypes.ResolveWorkload(runtimetypes.SandboxTypeSandbox, s.SandboxID, s.BuildID.String(), s.Workload())

	return sbxlogger.SandboxMetadata{
		SandboxID:        s.SandboxID,
		TemplateID:       s.TemplateID,
		TeamID:           s.TeamID.String(),
		WorkloadType:     workload.Type,
		WorkloadID:       workload.ID,
		WorkloadRevision: workload.Revision,
	}
}

// Workload is the workload the creator named.
func (s Sandbox) Workload() runtimetypes.Workload {
	return runtimetypes.Workload{Type: s.WorkloadType, ID: s.WorkloadID, Revision: s.WorkloadRevision}
}

func (s Sandbox) IsExpired(now time.Time) bool {
	return now.After(s.EndTime)
}

// NodeSandbox is a sandbox as reported by an orchestrator node, reduced to the
// fields needed to reconcile the node against the store and to kill a sandbox
// the store does not know about. Redis is the source of truth for everything
// else, so a NodeSandbox is never written back to the store.
type NodeSandbox struct {
	SandboxID   string
	ExecutionID string
	TeamID      uuid.UUID
	NodeID      string
	ClusterID   uuid.UUID
	// StartTime is used to spare freshly started sandboxes from the orphan
	// check, since the store write may not have landed yet.
	StartTime time.Time
	// VCpu, RamMB and HugePages correct the node's optimistic resource
	// accounting after a kill. RamMB is the whole memory the sandbox runs
	// with, boot RAM and any it has grown by.
	VCpu      int64
	RamMB     int64
	HugePages bool
	// Ended is set by the node when the sandbox ended without being asked
	// to; GuestEvent says what the host saw of the guest.
	Ended      bool
	GuestEvent string
	// DiskKept is set with Ended when the guest powered itself off and the
	// node keeps the sandbox for its timeout action.
	DiskKept bool
	// DiskSizeMB is the total size of the root disk; 0 when the node cannot say.
	DiskSizeMB int64
}

// MaxDiskSizeMB is the largest disk the sandbox detail and list can report,
// which carry the size as an int32.
const MaxDiskSizeMB = math.MaxInt32

// ErrDiskSizeRefused is a reported disk size that cannot be the disk's.
var ErrDiskSizeRefused = errors.New("reported disk size refused")

// DiskResize is a request to grow the disk to SizeMB in total.
type DiskResize struct {
	// ID names the request whose answer can still settle the resize. Empty once
	// that answer is lost: another request's refusal says nothing about it.
	ID     string `json:"id,omitempty"`
	SizeMB int64  `json:"sizeMB"`
}

// WithDiskSize returns the record with the total size its node reports for the
// disk while no resize of it runs. A resize to more than that did not happen and
// leaves the record. Of the others the largest stays: the guest may still have
// to grow its filesystem, which only a repeat of the resize settles. A disk only
// grows, so a size below the recorded one is refused, as an impossible one is.
func (s Sandbox) WithDiskSize(sizeMB int64) (Sandbox, error) {
	if sizeMB <= 0 || sizeMB > MaxDiskSizeMB || sizeMB < s.TotalDiskSizeMB {
		return s, fmt.Errorf("%w: %d MiB, with %d MiB on record", ErrDiskSizeRefused, sizeMB, s.TotalDiskSizeMB)
	}

	var unfinished []DiskResize
	for _, resize := range s.DiskResizes {
		if resize.SizeMB <= sizeMB && (unfinished == nil || resize.SizeMB > unfinished[0].SizeMB) {
			unfinished = []DiskResize{{SizeMB: resize.SizeMB}}
		}
	}
	s.TotalDiskSizeMB, s.DiskResizes = sizeMB, unfinished

	return s, nil
}

// WithoutDiskResizes returns the record without the resizes settled reports.
func (s Sandbox) WithoutDiskResizes(settled func(DiskResize) bool) Sandbox {
	var kept []DiskResize
	for _, resize := range s.DiskResizes {
		if !settled(resize) {
			kept = append(kept, resize)
		}
	}
	s.DiskResizes = kept

	return s
}

// DiskSizeInDoubt reports whether the disk may be larger than TotalDiskSizeMB.
func (s Sandbox) DiskSizeInDoubt() bool {
	return slices.ContainsFunc(s.DiskResizes, func(resize DiskResize) bool { return resize.SizeMB > s.TotalDiskSizeMB })
}

// EndedOnNode reports whether the node lists the sandbox as ended with
// nothing kept, so all that is left is to end it in the store.
func (s NodeSandbox) EndedOnNode() bool {
	return s.Ended && !s.DiskKept
}

// ToNodeSandbox reduces a stored sandbox to the node-reported view, so the kill
// path can take the same argument for orphans and for regular removals.
func (s Sandbox) ToNodeSandbox() NodeSandbox {
	return NodeSandbox{
		SandboxID:   s.SandboxID,
		ExecutionID: s.ExecutionID,
		TeamID:      s.TeamID,
		NodeID:      s.NodeID,
		ClusterID:   s.ClusterID,
		StartTime:   s.StartTime,
		VCpu:        s.VCpu,
		RamMB:       max(s.TotalMemoryMB(), s.PlacedMemoryMB),
		HugePages:   true,
	}
}

// RefusalEpisodeGap is how long after a retry window ended a further refusal
// still belongs to the same episode. The evictor retries within seconds of the
// window, so a refusal any later than this is a new episode: a stamp left by
// a refused user pause hours ago must not count against a fresh one.
const RefusalEpisodeGap = 30 * time.Second

// RefusalEpisodeStart is when the current refusal episode began: the stamped
// first refusal while the episode is alive, otherwise now.
func (s Sandbox) RefusalEpisodeStart(now time.Time) time.Time {
	if s.RefusedSince.IsZero() || now.After(s.RefusedUntil.Add(RefusalEpisodeGap)) {
		return now
	}

	return s.RefusedSince
}

// EnvdRefusalEpisodeStart is RefusalEpisodeStart over the envd stamps: the
// first envd refusal while that episode is alive, otherwise now.
func (s Sandbox) EnvdRefusalEpisodeStart(now time.Time) time.Time {
	if s.EnvdRefusedSince.IsZero() || now.After(s.EnvdRefusedUntil.Add(RefusalEpisodeGap)) {
		return now
	}

	return s.EnvdRefusedSince
}

// DiskLossUnresolved reports a disk that lost writes and was not captured
// since. The running VM is then the only copy of the sandbox, so no refused
// pause ends it before it has run past its end time for as long as the API lets
// such a sandbox. A kill still does, a requested one or the timeout of a sandbox
// without an auto-pause, and so does a pause that fails without a refusal. A
// refusal for another reason does not clear it: the node asks about the guest
// agent and its own load before it checks the disk.
func (s Sandbox) DiskLossUnresolved() bool {
	return !s.DiskRefusedSince.IsZero()
}

// DiskRefusalStart is RefusalEpisodeStart over the lost-writes stamps, which
// have no gap that ends the episode.
func (s Sandbox) DiskRefusalStart(now time.Time) time.Time {
	if s.DiskLossUnresolved() {
		return s.DiskRefusedSince
	}

	return now
}

// SweepHeldUntil is when the retry windows of the record's refusals have all
// passed and the eviction sweep may act on it again.
func (s Sandbox) SweepHeldUntil() time.Time {
	if s.DiskRefusedUntil.After(s.RefusedUntil) {
		return s.DiskRefusedUntil
	}

	return s.RefusedUntil
}
