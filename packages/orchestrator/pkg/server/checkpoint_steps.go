package server

import (
	"context"

	"google.golang.org/grpc/codes"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

// resumeFreshSteps are the steps of a resume-fresh checkpoint that act on a
// real Firecracker VM. Tests pass their own to checkpointResumeFreshWith to
// drive the checkpoint without one.
type resumeFreshSteps interface {
	snapshot(ctx context.Context, sbx *sandbox.Sandbox, in *orchestrator.SandboxCheckpointRequest) (*snapshotResult, error)
	template(ctx context.Context, sbx *sandbox.Sandbox, buildID string) (sbxtemplate.Template, func(), error)
	resume(ctx context.Context, template sbxtemplate.Template, sbx *sandbox.Sandbox) (*sandbox.Sandbox, error)
	stopAndClose(ctx context.Context, sbx *sandbox.Sandbox) error
	stopAsync(ctx context.Context, sbx *sandbox.Sandbox) <-chan error
}

type serverResumeFreshSteps struct {
	s *Server
}

func (r serverResumeFreshSteps) snapshot(ctx context.Context, sbx *sandbox.Sandbox, in *orchestrator.SandboxCheckpointRequest) (*snapshotResult, error) {
	// Always a full memory snapshot: the fresh sandbox is resumed from the new
	// build, which a memoryless build could only cold-boot (Checkpoint routes
	// filesystem-only requests to checkpointInPlace instead). The resume is
	// immediate, so the diff must be materialized synchronously — never defer
	// the rootfs export here, and never maintain the paused sandbox.
	return r.s.snapshotAndCacheSandbox(ctx, sbx, in.GetBuildId(), in.GetMetadata(), storage.ObjectOriginSnapshotTemplate, false, false, false, sandboxStops, sandbox.WithMemoryRequired())
}

func (r serverResumeFreshSteps) template(ctx context.Context, sbx *sandbox.Sandbox, buildID string) (sbxtemplate.Template, func(), error) {
	// Pinned for the resumed sandbox's lifetime; see the Create path for why.
	return r.s.templateCache.GetTemplatePinned(ctx, buildID, true, false,
		sbxtemplate.GetTemplateOpts{MaxSandboxLengthHours: sbx.Config.MaxSandboxLengthHours})
}

func (r serverResumeFreshSteps) resume(ctx context.Context, template sbxtemplate.Template, sbx *sandbox.Sandbox) (*sandbox.Sandbox, error) {
	// Resume the sandbox keeping the same ExecutionID (stable identity for
	// the API, routing catalog, and analytics) but with a fresh LifecycleID
	// so the old sandbox's cleanup goroutine won't
	// accidentally evict the resumed sandbox from the map.
	// An unreadable snapshot fails the resume itself; until then the hold counts what the config names.
	meta, _ := template.Metadata()
	releaseHugePages := r.s.holdHugePages(ctx, sbx.Config, meta)
	defer releaseHugePages()

	return r.s.sandboxFactory.ResumeSandbox(
		ctx,
		template,
		sbx.Config,
		sandboxtypes.RuntimeMetadata{
			TemplateID:  sbx.Runtime.TemplateID,
			SandboxID:   sbx.Runtime.SandboxID,
			ExecutionID: sbx.Runtime.ExecutionID,
			TeamID:      sbx.Runtime.TeamID,
			BuildID:     sbx.Runtime.BuildID,
			SandboxType: sbx.Runtime.SandboxType,
			Workload:    sbx.Runtime.Workload,
		},
		sbx.GetStartedAt(),
		sbx.GetEndAt(),
		sbx.StoredAPIConfig(),
		// Defer routing until after the upgrade's post-/init (markSandboxLive).
		sandbox.WithDeferredLiveRegistration(),
		sandbox.WithExecutionStartedAt(sbx.GetExecutionStartedAt()),
		sandbox.WithGuestMemoryReserved(releaseHugePages),
	)
}

func (r serverResumeFreshSteps) stopAndClose(ctx context.Context, sbx *sandbox.Sandbox) error {
	return stopAndCloseSandbox(ctx, sbx)
}

func (r serverResumeFreshSteps) stopAsync(ctx context.Context, sbx *sandbox.Sandbox) <-chan error {
	return r.s.stopSandboxAsync(ctx, sbx)
}

// inPlaceSteps are the steps of an in-place checkpoint that act on a real
// Firecracker VM or on the storage behind it.
type inPlaceSteps interface {
	snapshot(ctx context.Context, sbx *sandbox.Sandbox, in *orchestrator.SandboxCheckpointRequest) (*snapshotResult, error)
	upload(ctx context.Context, sbx *sandbox.Sandbox, res *snapshotResult, in *orchestrator.SandboxCheckpointRequest) error
}

type serverInPlaceSteps struct {
	s *Server
}

func (p serverInPlaceSteps) snapshot(ctx context.Context, sbx *sandbox.Sandbox, in *orchestrator.SandboxCheckpointRequest) (*snapshotResult, error) {
	// Gate the rootfs seal deferral on the existing defer-rootfs-export flag: when
	// on, the rootfs is swapped to a fresh COW cache and sealed (reflinked) in the
	// background after the guest resumes; when off, the in-place export is
	// synchronous.
	deferRootfsExport := p.s.featureFlags.BoolFlag(ctx, featureflags.DeferRootfsExportFlag)

	return p.s.snapshotAndCacheSandbox(ctx, sbx, in.GetBuildId(), in.GetMetadata(), storage.ObjectOriginSnapshotTemplate, in.GetFilesystemOnly(), deferRootfsExport, false, sandboxKeepsRunning)
}

func (p serverInPlaceSteps) upload(ctx context.Context, sbx *sandbox.Sandbox, res *snapshotResult, in *orchestrator.SandboxCheckpointRequest) error {
	return p.s.runCheckpointUpload(ctx, sbx, res, in, codes.FailedPrecondition, nil)
}
