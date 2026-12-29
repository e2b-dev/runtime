//go:build linux

package finalize

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/sync/errgroup"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/proxy"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/guest"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/buildcontext"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/layer"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/phases"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/sandboxtools"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/storage/cache"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

var finalizeTimeout = configurationTimeout + readyCommandTimeout + 5*time.Minute

var tracer = otel.Tracer("github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/phases/finalize")

type PostProcessingBuilder struct {
	buildcontext.BuildContext

	sandboxFactory  *sandbox.Factory
	templateStorage storage.StorageProvider
	proxy           *proxy.SandboxProxy

	layerExecutor *layer.LayerExecutor
	featureFlags  *featureflags.Client

	logger logger.Logger
}

func New(
	buildContext buildcontext.BuildContext,
	sandboxFactory *sandbox.Factory,
	templateStorage storage.StorageProvider,
	proxy *proxy.SandboxProxy,
	layerExecutor *layer.LayerExecutor,
	featureFlags *featureflags.Client,
	logger logger.Logger,
) *PostProcessingBuilder {
	return &PostProcessingBuilder{
		BuildContext: buildContext,

		sandboxFactory:  sandboxFactory,
		templateStorage: templateStorage,
		proxy:           proxy,

		layerExecutor: layerExecutor,
		featureFlags:  featureFlags,

		logger: logger,
	}
}

func (ppb *PostProcessingBuilder) Prefix() string {
	return "finalize"
}

func (ppb *PostProcessingBuilder) String(context.Context) (string, error) {
	return "Finalizing template build", nil
}

func (ppb *PostProcessingBuilder) Metadata() phases.PhaseMeta {
	return phases.PhaseMeta{
		Phase:    metrics.PhaseFinalize,
		StepType: "finalize",
	}
}

func (ppb *PostProcessingBuilder) Hash(_ context.Context, sourceLayer phases.LayerResult) (string, error) {
	// Include the configure script and the cert-bundle command so changes to
	// either invalidate the cached finalize layer, mirroring how the base layer
	// hashes provision.sh.
	return cache.HashKeys(sourceLayer.Hash, "config-run-cmd", configureScriptFile, packCertBundleCmd), nil
}

func (ppb *PostProcessingBuilder) Layer(
	_ context.Context,
	sourceLayer phases.LayerResult,
	hash string,
) (phases.LayerResult, error) {
	result := sourceLayer.Metadata

	// If the start/ready commands are set,
	// use them instead of start metadata from the template it is built from.
	resumes := ppb.Config.GuestTemplate().AlwaysResume
	if resumes && ppb.Config.StartCmd != "" && result.Start != nil && result.Start.StartCmd != "" {
		// The parent's memory is resumed, so the inherited start command is still running.
		return phases.LayerResult{}, phases.NewPhaseBuildError(ppb.Metadata(), errors.New("a template that resumes its parent's memory cannot replace the parent's start command yet: the parent's process keeps running in the resumed snapshot"))
	}

	if ppb.Config.StartCmd != "" || ppb.Config.ReadyCmd != "" {
		start := &metadata.Start{
			StartCmd: ppb.Config.StartCmd,
			ReadyCmd: ppb.Config.ReadyCmd,
			Context:  result.Context,
		}
		if resumes && ppb.Config.StartCmd == "" && result.Start != nil {
			// Still running in the snapshot: kept on record so a descendant's start command is refused too.
			start.StartCmd = result.Start.StartCmd
		}
		result.Start = start
	}

	// The final template is the one from the configuration
	result.Template = metadata.TemplateMetadata{
		BuildID:            ppb.Template.BuildID,
		KernelVersion:      ppb.Config.KernelVersion,
		FirecrackerVersion: ppb.Config.FirecrackerVersion,
	}

	// Stamped from the same config as the kernel version above, because it describes
	// the same thing: how this template's kernel was booted. From here the
	// copy-constructors carry it, so every later pause of this lineage keeps it and a
	// filesystem-only cold boot can re-apply it.
	//
	// Assigned unconditionally, including the empty case. result starts as the source
	// layer's metadata, so leaving the field alone would let a value from elsewhere
	// stand as this build's — recording arguments its kernel never booted with.
	result.CmdlineArgs = nil
	if len(ppb.Config.CmdlineArgs) > 0 {
		result.CmdlineArgs = maps.Clone(ppb.Config.CmdlineArgs)
	}
	// The balloon this build's VM was configured with, for the same reason and
	// with the same unconditional assignment.
	result.Balloon = &metadata.Balloon{Reporting: ppb.Config.FreePageReporting, Hinting: ppb.Config.FreePageHinting}

	// Overwritten even when nil, so an inherited template cannot stand as this build's.
	// Cloned so stored metadata cannot be reached through the build config.
	result.CPUTemplate = nil
	result.BuildCPUTemplate = nil
	if ppb.Config.CPUTemplate != nil && !ppb.Config.CPUTemplate.IsEmpty() {
		tmpl := ppb.Config.CPUTemplate.Clone()
		buildTmpl := ppb.Config.CPUTemplate.Clone()
		result.CPUTemplate = &tmpl
		result.BuildCPUTemplate = &buildTmpl
	}

	return phases.LayerResult{
		Metadata: result,
		Cached:   false,
		Hash:     hash,
	}, nil
}

// Build runs post-processing actions in the sandbox
func (ppb *PostProcessingBuilder) Build(
	ctx context.Context,
	userLogger logger.Logger,
	_ string,
	sourceLayer phases.LayerResult,
	currentLayer phases.LayerResult,
) (phases.LayerResult, error) {
	ctx, span := tracer.Start(ctx, "build final", trace.WithAttributes(
		attribute.String("hash", currentLayer.Hash),
	))
	defer span.End()

	defaultUser := new(currentLayer.Metadata.Context.User)
	defaultWorkdir := currentLayer.Metadata.Context.WorkDir

	ok, err := utils.IsGTEVersion(ppb.Version, templates.TemplateV2ReleaseVersion)
	if err != nil {
		return phases.LayerResult{}, fmt.Errorf("error checking build version: %w", err)
	}
	if !ok {
		// For older builds, always use the template default user
		// and do not set a default workdir (defaults to the user homedir).
		defaultUser = new(consts.TemplateDefaultUser)
		defaultWorkdir = nil
	}

	// Configure sandbox for final layer
	sbxConfig := ppb.sandboxConfig(defaultUser, defaultWorkdir)

	// Select the IO Engine to use for the rootfs drive
	ioEngine := ppb.featureFlags.StringFlag(
		ctx,
		featureflags.BuildIoEngine,
	)

	span.SetAttributes(attribute.String("io_engine", ioEngine))
	ppb.logger.Debug(ctx, "using io engine", zap.String("io_engine", ioEngine))

	// Collect sandbox creation options
	sandboxOptions := []layer.CreateSandboxOption{
		layer.WithIoEngine(ioEngine),
	}
	if sourceLayer.Cached {
		sandboxOptions = append(sandboxOptions, layer.ReservedBlocksOptions(ctx, ppb.featureFlags, ppb.Config.RootfsBlockSize())...)
	}
	sandboxOptions = append(sandboxOptions, layer.BootDiagnosticsOptions(ctx, ppb.featureFlags)...)

	guestTemplate := ppb.Config.GuestTemplate()
	actionExecutor := layer.NewFunctionAction(recordMachineSize(ppb.postProcessingFn(userLogger)))

	templateProvider := layer.NewCacheSourceTemplateProvider(sourceLayer.Metadata.Template.BuildID)

	finalLayer, err := ppb.layerExecutor.BuildLayer(
		ctx,
		userLogger,
		layer.LayerBuildCommand{
			SourceTemplate: templateProvider,
			CurrentLayer:   currentLayer.Metadata,
			Hash:           currentLayer.Hash,
			UpdateEnvd:     sourceLayer.Cached && !guestTemplate.KeepGuestEnvd,
			SandboxCreator: ppb.sandboxCreator(sbxConfig, sandboxOptions...),
			ActionExecutor: actionExecutor,
			BuildOrigin:    storage.ObjectOriginTemplateBuild,
		},
	)
	if err != nil {
		return phases.LayerResult{}, finalizeError(ppb.Metadata(), err)
	}

	ppb.warnInheritedDisk(ctx, finalLayer)

	return phases.LayerResult{
		Metadata: finalLayer,
		Cached:   false,
		Hash:     currentLayer.Hash,
	}, nil
}

func (ppb *PostProcessingBuilder) sandboxCreator(cfg *sandbox.Config, options ...layer.CreateSandboxOption) layer.SandboxCreator {
	if ppb.Source != nil {
		return layer.NewBaseSandbox(cfg, ppb.sandboxFactory, finalizeTimeout, ppb.Source)
	}
	// Resumed layers already carry the served device names. Other guests need a fresh rootfs path.
	if ppb.Config.GuestTemplate().AlwaysResume {
		return layer.NewResumeSandbox(cfg, ppb.sandboxFactory, finalizeTimeout)
	}

	return layer.NewCreateSandbox(cfg, ppb.sandboxFactory, finalizeTimeout, options...)
}

// sandboxConfig is the finalize VM config, sized from the template's vCPU and memory settings.
// Finalize cold-boots a fresh memfile, so it is the first boot that carries the hotplug region:
// base and step layers stay at boot RAM and keep sharing their cache with fixed-size builds.
func (ppb *PostProcessingBuilder) sandboxConfig(defaultUser, defaultWorkdir *string) *sandbox.Config {
	return sandbox.NewConfig(sandbox.Config{
		Vcpu:              ppb.Config.VCpuCount,
		ConfiguredVmVcpus: ppb.Config.MaxVCpuCount,
		RamMB:             ppb.Config.MemoryMB,
		MemoryHotplugMB:   ppb.Config.MemoryHotplugMB(),
		HugePages:         ppb.Config.HugePages,
		FreePageReporting: ppb.Config.FreePageReporting,
		FreePageHinting:   ppb.Config.FreePageHinting,

		Envd: sandbox.EnvdMetadata{
			Version:        ppb.EnvdVersion,
			DefaultUser:    defaultUser,
			DefaultWorkdir: defaultWorkdir,
		},

		FirecrackerConfig: ppb.Config.FirecrackerConfig(),
	})
}

// finalizeError wraps a failed finalize boot. A hotplug region whose size or guest cannot carry
// it is the request's to change, so it is the user's error. A builder whose Firecracker or guest
// kernel is too old is the fleet's to fix, so that stays an internal error.
func finalizeError(meta phases.PhaseMeta, err error) error {
	userCause := errors.Is(err, fc.ErrMemoryHotplugUnsupported) &&
		!errors.Is(err, fc.ErrMemoryHotplugFirecracker) && !errors.Is(err, fc.ErrMemoryHotplugKernel)
	if userCause && phases.UnwrapPhaseBuildError(err) == nil {
		return phases.NewPhaseBuildError(meta, err)
	}

	return fmt.Errorf("error running start and ready commands in sandbox: %w", err)
}

// warnInheritedDisk reports a guest whose disk is not in the mode the build asked for: one that
// was resumed from its parent's memory keeps the mode it was booted with.
func (ppb *PostProcessingBuilder) warnInheritedDisk(ctx context.Context, final metadata.Template) {
	if final.DiskWriteback == ppb.DiskWriteback {
		return
	}
	ppb.logger.Warn(ctx, "the template's disk flush mode is not the one the build asked for",
		zap.Bool("requested_disk_writeback", ppb.DiskWriteback),
		zap.Bool("disk_writeback", final.DiskWriteback),
		logger.WithTemplateID(ppb.Config.TemplateID),
		logger.WithBuildID(ppb.Template.BuildID))
}

// recordMachineSize records the VM that booted: its vCPUs, its hotplug region and its disk's mode,
// as the source layer may be a cached one of another size; optimize re-uploads this metadata.
func recordMachineSize(fn layer.FunctionActionFn) layer.FunctionActionFn {
	return func(ctx context.Context, sbx *sandbox.Sandbox, meta metadata.Template) (metadata.Template, error) {
		meta, err := fn(ctx, sbx, meta)
		if err != nil {
			return meta, err
		}

		return meta.WithVcpuCount(sbx.MachineVcpus()).WithMemoryHotplugMB(sbx.MemoryHotplugMB()).
			WithDiskWriteback(sbx.DiskWriteback(ctx)), nil
	}
}

func (ppb *PostProcessingBuilder) postProcessingFn(userLogger logger.Logger) layer.FunctionActionFn {
	return func(ctx context.Context, sbx *sandbox.Sandbox, meta metadata.Template) (cm metadata.Template, e error) {
		ctx, span := tracer.Start(ctx, "run postprocessing")
		defer span.End()

		guestTemplate := ppb.Config.GuestTemplate()

		defer func() {
			if e != nil {
				return
			}

			// Pack the CA cert bundle as the build's final guest step — after the
			// configuration script, start_cmd, and ready_cmd have all run — so the
			// tar that envd.service seeds the boot-time cert tmpfs from reflects the
			// final trust store. Runs before the sync below so it is flushed to disk.
			if !guestTemplate.Skips(guest.PhaseCertBundle) {
				if err := packCertBundle(ctx, userLogger, ppb.proxy, sbx.Runtime.SandboxID); err != nil {
					// The gate inside packCertBundleCmd fails on user-image state;
					// unwrapped errors surface as internal and page ops.
					e = phases.NewPhaseBuildError(ppb.Metadata(), err)

					return
				}
			}

			// Ensure all changes are synchronized to disk so the sandbox can be restarted
			err := sandboxtools.SyncChangesToDiskWith(
				ctx,
				ppb.proxy,
				sbx.Runtime.SandboxID,
				guestTemplate.SyncCommand,
			)
			if err != nil {
				e = fmt.Errorf("error running sync command: %w", err)

				return
			}
		}()

		if ppb.Source != nil {
			// The platform owns this probe. Its diagnostics must stay out of user errors.
			if err := ppb.Source.Ready(ctx, ppb.proxy, sbx.Runtime.SandboxID, meta.Context); err != nil {
				return metadata.Template{}, fmt.Errorf("wait for base source: %w", err)
			}
		}

		// Run configuration script
		var err error
		if !guestTemplate.Skips(guest.PhaseConfigure) {
			configCtx, configCancel := context.WithTimeout(ctx, configurationTimeout)
			defer configCancel()
			err = runConfiguration(
				configCtx,
				userLogger,
				ppb.BuildContext,
				ppb.proxy,
				sbx.Runtime.SandboxID,
			)
			if err != nil {
				return metadata.Template{}, phases.NewPhaseBuildError(ppb.Metadata(), fmt.Errorf("configuration script failed: %w", err))
			}
		}

		if meta.Start == nil {
			return meta, nil
		}
		if guestTemplate.AlwaysResume && ppb.Config.StartCmd == "" && ppb.Config.ReadyCmd == "" {
			// The parent's start command is still running in the resumed memory.
			userLogger.Info(ctx, "The parent template's start command keeps running in the resumed snapshot")

			return meta, nil
		}

		// Start command
		commandsCtx, commandsCancel := context.WithCancel(ctx)
		defer commandsCancel()

		var startCmdRun errgroup.Group
		startCmdConfirm := make(chan struct{})
		// A resumed parent's inherited start command is already running.
		runStart := meta.Start.StartCmd != "" && (!guestTemplate.AlwaysResume || ppb.Config.StartCmd != "")
		if runStart {
			userLogger.Info(ctx, fmt.Sprintf("Running start command: %s", meta.Start.StartCmd))
			startCmdRun.Go(func() error {
				err := sandboxtools.RunCommandWithConfirmation(
					commandsCtx,
					ppb.proxy,
					userLogger,
					zapcore.InfoLevel,
					"start",
					sbx.Runtime.SandboxID,
					meta.Start.StartCmd,
					meta.Start.Context,
					startCmdConfirm,
				)
				// If the ctx is canceled, the ready command succeeded and no start command await is necessary.
				if err != nil && !errors.Is(err, context.Canceled) {
					// Cancel the ready command context, so the ready command does not wait anymore if an error occurs.
					commandsCancel()

					return fmt.Errorf("error running start command: %w", err)
				}

				return nil
			})
		} else {
			// If no start command is defined, we still need to confirm that the start command has started.
			close(startCmdConfirm)
		}

		// Ready command
		readyCmd := meta.Start.ReadyCmd
		if readyCmd == "" {
			if meta.Start.StartCmd == "" {
				readyCmd = "sleep 0"
			} else {
				readyCmd = GetDefaultReadyCommand()
			}
		}
		err = ppb.runReadyCommand(
			commandsCtx,
			userLogger,
			sbx.Runtime.SandboxID,
			readyCmd,
			meta.Start.Context,
		)
		if err != nil {
			return metadata.Template{}, phases.NewPhaseBuildError(ppb.Metadata(), fmt.Errorf("ready command failed: %w", err))
		}

		// Wait for the start command to start executing.
		select {
		case <-ctx.Done():
			return metadata.Template{}, phases.NewPhaseBuildError(ppb.Metadata(), fmt.Errorf("waiting for start command failed: %w", commandsCtx.Err()))
		case <-startCmdConfirm:
		}
		// Cancel the start command context (it's running in the background anyway).
		// If it has already finished, check the error.
		commandsCancel()
		err = startCmdRun.Wait()
		if err != nil {
			return metadata.Template{}, phases.NewPhaseBuildError(ppb.Metadata(), fmt.Errorf("start command failed: %w", err))
		}

		return meta, nil
	}
}
