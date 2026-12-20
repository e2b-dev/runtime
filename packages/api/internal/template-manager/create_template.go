package template_manager

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/utils"
	"github.com/e2b-dev/infra/packages/shared/pkg/fcversion"
	templatemanagergrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
	sharedutils "github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type FromTemplateError struct {
	err     error
	message string
}

func (e *FromTemplateError) Error() string {
	return e.message
}

func (e *FromTemplateError) Unwrap() error {
	return e.err
}

// BuildSource selects what a template build starts from. Standard builds carry
// OCIImageSource or TemplateParentSource; admin managed-image builds carry
// ManagedImageSource, which cannot represent build steps, commands, or registry
// credentials.
type BuildSource interface {
	buildSource()
}

type OCIImageSource struct {
	Image         string
	ImageRegistry *api.FromImageRegistry
	Steps         *[]api.TemplateStep
	StartCmd      *string
	ReadyCmd      *string
	Force         *bool
}

func (OCIImageSource) buildSource() {}

type TemplateParentSource struct {
	Alias         string
	ImageRegistry *api.FromImageRegistry
	Steps         *[]api.TemplateStep
	StartCmd      *string
	ReadyCmd      *string
	Force         *bool
}

func (TemplateParentSource) buildSource() {}

type ManagedImageSource struct {
	Name     string
	Revision uuid.UUID
}

func (ManagedImageSource) buildSource() {}

func (m ManagedImageSource) Ref() string {
	return templates.ManagedImagePrefix + m.Name + ":" + m.Revision.String()
}

type CreateTemplateInput struct {
	TeamID             uuid.UUID
	TeamSlug           string
	TemplateID         string
	BuildID            uuid.UUID
	KernelVersion      string
	FirecrackerVersion string
	VCpuCount          int64
	DiskSizeMB         int64
	FreeDiskSizeMB     int64
	MemoryMB           int64
	MaxVCpuCount       *int64
	MaxMemoryMB        *int64
	Source             BuildSource
	ClusterID          uuid.UUID
	NodeID             string
	Version            string
}

func (tm *TemplateManager) CreateTemplate(ctx context.Context, input CreateTemplateInput) (_ bool, e error) {
	ctx, span := tracer.Start(ctx, "create-template",
		trace.WithAttributes(
			telemetry.WithTemplateID(input.TemplateID),
		),
	)
	defer span.End()

	defer func() {
		if e == nil {
			return
		}

		// Report build failure status on any error while creating the template
		telemetry.ReportCriticalError(ctx, "build failed", e, telemetry.WithTemplateID(input.TemplateID))
		err := tm.SetStatus(
			ctx,
			input.BuildID,
			types.BuildStatusGroupFailed,
			&templatemanagergrpc.TemplateBuildStatusReason{
				Message: fmt.Sprintf("error when building env: %s", e),
			},
		)
		if err != nil {
			e = errors.Join(e, fmt.Errorf("failed to set build status to failed: %w", err))
		}
	}()

	if _, err := fcversion.New(input.FirecrackerVersion); err != nil {
		return false, fmt.Errorf("failed to get features for firecracker version '%s': %w", input.FirecrackerVersion, err)
	}

	client, err := tm.buildDispatchClient(ctx, input.ClusterID, input.NodeID, clusters.TemplateBuilderMinVersion(input.MaxVCpuCount, input.MaxMemoryMB))
	if err != nil {
		return false, fmt.Errorf("failed to get builder: %w", err)
	}

	// TODO(ENG-3852): Remove later. KernelVersion, FirecrackerVersion and HugePages are
	// deprecated: template-manager selects its own versions and reports the ones it actually
	// used via TemplateBuildMetadata. They are still populated here for
	// backwards compatibility with older template-managers that honor them.
	template := &templatemanagergrpc.TemplateConfig{
		TeamID:             input.TeamID.String(),
		TemplateID:         input.TemplateID,
		BuildID:            input.BuildID.String(),
		VCpuCount:          int32(input.VCpuCount),
		MemoryMB:           int32(input.MemoryMB),
		DiskSizeMB:         int32(input.DiskSizeMB),
		FreeDiskSizeMB:     new(int32(input.FreeDiskSizeMB)),
		KernelVersion:      input.KernelVersion,
		FirecrackerVersion: input.FirecrackerVersion,
		HugePages:          true,
		MaxVCpuCount:       sharedutils.CastPtr(input.MaxVCpuCount, func(v int64) int32 { return int32(v) }),
		MaxMemoryMB:        sharedutils.CastPtr(input.MaxMemoryMB, func(v int64) int32 { return int32(v) }),
	}

	err = applyBuildSource(ctx, tm, input.TeamID, input.TeamSlug, template, input.Source)
	if err != nil {
		// If the error is related to fromTemplate, set the build status to failed with the appropriate message
		// This is to unify the error handling with fromImage errors
		if _, ok := errors.AsType[*FromTemplateError](err); !ok {
			return false, fmt.Errorf("failed to set template source: %w", err)
		}

		err = tm.SetStatus(
			ctx,
			input.BuildID,
			types.BuildStatusGroupFailed,
			&templatemanagergrpc.TemplateBuildStatusReason{
				Message: err.Error(),
				Step:    new("base"),
			},
		)
		if err != nil {
			return false, fmt.Errorf("failed to set build status: %w", err)
		}

		return false, nil
	}

	_, err = client.Template.TemplateCreate(
		ctx, &templatemanagergrpc.TemplateCreateRequest{
			Template:   template,
			CacheScope: new(input.TeamID.String()),
			Version:    &input.Version,
		},
	)

	err = utils.UnwrapGRPCError(err)
	if err != nil {
		return true, fmt.Errorf("failed to create template '%s': %w", input.TemplateID, err)
	}
	telemetry.ReportEvent(ctx, "Template build started")

	// status building must be set after build is triggered because then
	// it's possible build status job will be triggered before build cache on template manager is created and build will fail
	err = tm.SetStatus(
		ctx,
		input.BuildID,
		types.BuildStatusGroupInProgress,
		nil,
	)
	if err != nil {
		return true, fmt.Errorf("failed to set build status to building: %w", err)
	}
	telemetry.ReportEvent(ctx, "created new environment", telemetry.WithTemplateID(input.TemplateID))

	// Do not wait for global build sync trigger it immediately
	go func(ctx context.Context) {
		ctx, span := tracer.Start(ctx, "template-background-build-env")
		defer span.End()

		l := logger.L().With(logger.WithBuildID(input.BuildID.String()), logger.WithTemplateID(input.TemplateID))

		err := tm.BuildStatusSync(ctx, input.BuildID, input.TemplateID, input.ClusterID, &input.NodeID)
		if err != nil {
			l.Error(ctx, "error syncing build status", zap.Error(err))
		}

		telemetry.ReportEvent(ctx, "build status sync completed")
	}(context.WithoutCancel(ctx))

	return true, nil
}

func applyStandardRecipe(
	template *templatemanagergrpc.TemplateConfig,
	fromImageRegistry *api.FromImageRegistry,
	steps *[]api.TemplateStep,
	startCmd *string,
	readyCmd *string,
	force *bool,
) error {
	imageRegistry, err := convertImageRegistry(fromImageRegistry)
	if err != nil {
		return fmt.Errorf("failed to convert image registry: %w", err)
	}

	template.StartCommand = sharedutils.FromPtr(startCmd)
	template.ReadyCommand = sharedutils.FromPtr(readyCmd)
	template.Force = force
	template.Steps = convertTemplateSteps(steps)
	template.FromImageRegistry = imageRegistry

	return nil
}

func applyBuildSource(
	ctx context.Context,
	tm *TemplateManager,
	teamID uuid.UUID,
	teamSlug string,
	template *templatemanagergrpc.TemplateConfig,
	source BuildSource,
) error {
	switch src := source.(type) {
	case ManagedImageSource:
		if src.Name == "" || src.Revision == uuid.Nil {
			return errors.New("invalid managed image source")
		}
		if src.Revision.String() == template.GetBuildID() {
			return errors.New("managed revision and output build IDs must differ")
		}
		if template.MaxVCpuCount != nil || template.MaxMemoryMB != nil {
			return errors.New("managed image builds must be fixed-size")
		}
		template.Source = &templatemanagergrpc.TemplateConfig_ManagedImage{
			ManagedImage: src.Ref(),
		}

		return nil
	case OCIImageSource:
		if src.Image == "" {
			return errors.New("must specify either fromImage or fromTemplate")
		}
		if err := applyStandardRecipe(template, src.ImageRegistry, src.Steps, src.StartCmd, src.ReadyCmd, src.Force); err != nil {
			return err
		}
		template.Source = &templatemanagergrpc.TemplateConfig_FromImage{
			FromImage: src.Image,
		}

		return nil
	case TemplateParentSource:
		if src.Alias == "" {
			return errors.New("must specify either fromImage or fromTemplate")
		}
		if err := applyStandardRecipe(template, src.ImageRegistry, src.Steps, src.StartCmd, src.ReadyCmd, src.Force); err != nil {
			return err
		}

		return resolveTemplateParent(ctx, tm, teamID, teamSlug, template, src.Alias)
	default:
		return errors.New("must specify either fromImage or fromTemplate")
	}
}

func resolveTemplateParent(
	ctx context.Context,
	tm *TemplateManager,
	teamID uuid.UUID,
	teamSlug string,
	template *templatemanagergrpc.TemplateConfig,
	fromTemplate string,
) error {
	identifier, tag, err := id.ParseName(fromTemplate)
	if err != nil {
		return &FromTemplateError{
			err:     err,
			message: fmt.Sprintf("invalid template reference: %s", err),
		}
	}

	aliasInfo, metadata, err := tm.templateCache.ResolveAliasWithMetadata(ctx, identifier, teamSlug)
	if err != nil {
		apiErr := templatecache.ErrorToAPIError(err, identifier)

		return &FromTemplateError{
			err:     err,
			message: apiErr.ClientMsg,
		}
	}

	ref := templatecache.TemplateRef{
		Identifier: aliasInfo.MatchedIdentifier,
		Visible:    aliasInfo.TeamID == teamID || metadata.Public,
	}

	_, build, err := tm.templateCache.Get(ctx, aliasInfo.TemplateID, tag, teamID, metadata.ClusterID)
	if err != nil {
		apiErr := ref.APIError(err)

		return &FromTemplateError{
			err:     err,
			message: apiErr.ClientMsg,
		}
	}

	template.Source = &templatemanagergrpc.TemplateConfig_FromTemplate{
		FromTemplate: &templatemanagergrpc.FromTemplateConfig{
			Alias:   fromTemplate,
			BuildID: build.ID.String(),
		},
	}

	return nil
}

func convertTemplateSteps(steps *[]api.TemplateStep) []*templatemanagergrpc.TemplateStep {
	if steps == nil {
		return nil
	}

	result := make([]*templatemanagergrpc.TemplateStep, len(*steps))
	for i, step := range *steps {
		var args []string
		if step.Args != nil {
			args = *step.Args
		}

		result[i] = &templatemanagergrpc.TemplateStep{
			Type:      step.Type,
			Args:      args,
			FilesHash: step.FilesHash,
			Force:     step.Force,
		}
	}

	return result
}

func convertImageRegistry(registry *api.FromImageRegistry) (*templatemanagergrpc.FromImageRegistry, error) {
	if registry == nil {
		return nil, nil
	}

	// The OpenAPI FromImageRegistry is a union type, so we need to check the discriminator
	discriminator, err := registry.Discriminator()
	if err != nil {
		return nil, err
	}

	switch discriminator {
	case "aws":
		awsReg, err := registry.AsAWSRegistry()
		if err != nil {
			return nil, err
		}

		return &templatemanagergrpc.FromImageRegistry{
			Type: &templatemanagergrpc.FromImageRegistry_Aws{
				Aws: &templatemanagergrpc.AWSRegistry{
					AwsAccessKeyId:     awsReg.AwsAccessKeyId,
					AwsSecretAccessKey: awsReg.AwsSecretAccessKey,
					AwsRegion:          awsReg.AwsRegion,
				},
			},
		}, nil
	case "gcp":
		gcpReg, err := registry.AsGCPRegistry()
		if err != nil {
			return nil, err
		}

		return &templatemanagergrpc.FromImageRegistry{
			Type: &templatemanagergrpc.FromImageRegistry_Gcp{
				Gcp: &templatemanagergrpc.GCPRegistry{
					ServiceAccountJson: gcpReg.ServiceAccountJson,
				},
			},
		}, nil
	case "registry":
		generalReg, err := registry.AsGeneralRegistry()
		if err != nil {
			return nil, err
		}

		return &templatemanagergrpc.FromImageRegistry{
			Type: &templatemanagergrpc.FromImageRegistry_General{
				General: &templatemanagergrpc.GeneralRegistry{
					Username: generalReg.Username,
					Password: generalReg.Password,
				},
			},
		}, nil
	default:
		return nil, fmt.Errorf("unknown registry type: %s", discriminator)
	}
}
