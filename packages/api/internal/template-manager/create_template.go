package template_manager

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Masterminds/semver/v3"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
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
	Version            string
}

func (tm *TemplateManager) PrepareTemplate(ctx context.Context, input CreateTemplateInput) (*templatemanagergrpc.TemplateCreateRequest, error) {
	if _, err := fcversion.New(input.FirecrackerVersion); err != nil {
		return nil, fmt.Errorf("failed to get features for firecracker version '%s': %w", input.FirecrackerVersion, err)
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

	if err := applyBuildSource(ctx, tm, input.TeamID, input.TeamSlug, template, input.Source); err != nil {
		return nil, fmt.Errorf("failed to set template source: %w", err)
	}

	return &templatemanagergrpc.TemplateCreateRequest{
		Template:   template,
		CacheScope: new(input.TeamID.String()),
		Version:    &input.Version,
	}, nil
}

// DispatchOutcome classifies the result of a TemplateCreate dispatch before
// gRPC status codes are unwrapped into display strings.
type DispatchOutcome int

const (
	DispatchNotAttempted DispatchOutcome = iota
	DispatchAccepted
	DispatchRejected
	DispatchAmbiguous
)

const templateCreateTimeout = 15 * time.Second

func (tm *TemplateManager) CreateTemplate(ctx context.Context, clusterID uuid.UUID, nodeID string, minVersion *semver.Version, req *templatemanagergrpc.TemplateCreateRequest) (DispatchOutcome, error) {
	templateID := req.GetTemplate().GetTemplateID()
	ctx, span := tracer.Start(ctx, "create-template", trace.WithAttributes(telemetry.WithTemplateID(templateID)))
	defer span.End()

	client, err := tm.buildDispatchClient(ctx, clusterID, nodeID, minVersion)
	if err != nil {
		return DispatchNotAttempted, fmt.Errorf("failed to get builder: %w", err)
	}

	// Detach from caller cancellation once the build is claimed so a client
	// disconnect mid-RPC does not turn an accepted dispatch into an unknown outcome.
	rpcCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), templateCreateTimeout)
	defer cancel()

	if _, err := client.Template.TemplateCreate(rpcCtx, req); err != nil {
		outcome := DispatchRejected
		if isAmbiguousDispatchError(rpcCtx, err) {
			outcome = DispatchAmbiguous
		}

		return outcome, fmt.Errorf("failed to create template '%s': %w", templateID, utils.UnwrapGRPCError(err))
	}
	telemetry.ReportEvent(ctx, "Template build started")

	return DispatchAccepted, nil
}

func isAmbiguousDispatchError(ctx context.Context, err error) bool {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	st, ok := grpcstatus.FromError(err)
	if !ok {
		return true
	}

	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.Aborted:
		return true
	default:
		return false
	}
}

func (tm *TemplateManager) StartBuildStatusSync(ctx context.Context, buildID uuid.UUID, templateID string, clusterID uuid.UUID, nodeID string) {
	go func(ctx context.Context) {
		ctx, span := tracer.Start(ctx, "template-background-build-env")
		defer span.End()

		l := logger.L().With(logger.WithBuildID(buildID.String()), logger.WithTemplateID(templateID))

		err := tm.BuildStatusSync(ctx, buildID, templateID, clusterID, &nodeID)
		if err != nil {
			l.Error(ctx, "error syncing build status", zap.Error(err))
		}

		telemetry.ReportEvent(ctx, "build status sync completed")
	}(context.WithoutCancel(ctx))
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
