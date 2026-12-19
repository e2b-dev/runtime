//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/proxy"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/envd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/oci"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/cache"
	"github.com/e2b-dev/infra/packages/shared/pkg/dockerhub"
	"github.com/e2b-dev/infra/packages/shared/pkg/env"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

type closeable interface {
	Close() error
}

// consumerStatusCheckGracePeriod is how long the graceful drain waits, after
// in-flight builds finish, for consumers to read the final build status before
// the server shuts down.
const consumerStatusCheckGracePeriod = 15 * time.Second

type ServerStore struct {
	templatemanager.UnimplementedTemplateServiceServer

	logger          logger.Logger
	info            *service.ServiceInfo
	builder         *build.Builder
	buildCache      *cache.BuildCache
	buildLimiter    *utils.AdjustableSemaphore
	buildLogger     logger.Logger
	featureFlags    *featureflags.Client
	templateStorage storage.StorageProvider
	buildStorage    storage.StorageProvider

	// memorySizing replaces the memory_sizing counter in tests; nil is the package's.
	memorySizing metric.Int64Counter

	wg           *sync.WaitGroup // wait group for running builds
	activeBuilds atomic.Int64    // counter for active builds (for debugging)

	closers []closeable
}

func New(
	ctx context.Context,
	config cfg.Config,
	info *service.ServiceInfo,
	featureFlags *featureflags.Client,
	meterProvider metric.MeterProvider,
	logger logger.Logger,
	buildLogger logger.Logger,
	sandboxFactory *sandbox.Factory,
	proxy *proxy.SandboxProxy,
	templateCache *sbxtemplate.Cache,
	templatePersistence storage.StorageProvider,
	buildPersistence storage.StorageProvider,
	uploads *sandbox.Uploads,
	pullerOpts ...oci.PullerOption,
) (s *ServerStore, e error) {
	logger.Info(ctx, "Initializing template manager")

	// Validate the build envd up front: a template-manager whose envd is
	// unresolvable can only produce failed builds. On a build-only node,
	// refuse to start — the deploy's health gate then surfaces a broken
	// /fc-envd mount or a misordered envd-version rollout before the node
	// takes any build. On a node that also serves sandboxes, log loudly and
	// keep running: each build still fails with the same error, but a
	// build-only defect must never cost sandbox capacity. This validates the
	// flag's value at startup; per-build resolution re-reads it, so a flag
	// change after startup is still picked up (and re-validated) per build.
	// Bound the validation: it runs before any listener is up and both calls
	// can exec the envd binary, and the very defect this check exists to
	// surface (a broken /fc-envd mount) can hang the exec on I/O instead of
	// failing fast — an unbounded hang here would block the whole node, not
	// just template builds.
	envdCtx, envdCancel := context.WithTimeout(ctx, 30*time.Second)
	defer envdCancel()
	envdTarget := featureFlags.StringFlag(ctx, featureflags.BuildEnvdVersion)
	envdPath, envdErr := envd.ResolveBuildBinary(envdCtx, envdTarget, config.HostEnvdPath)
	if envdErr == nil {
		var envdVersion string
		if envdVersion, envdErr = envd.GetEnvdVersion(envdCtx, envdPath); envdErr == nil {
			logger.Info(ctx, fmt.Sprintf("Template builds will bake envd v%s", envdVersion),
				zap.String("envd_path", envdPath))
		}
	}
	if envdErr != nil {
		if !cfg.GetServices(config).Has(cfg.Orchestrator) {
			return nil, fmt.Errorf("envd for template builds is unresolvable: %w", envdErr)
		}
		logger.Error(ctx, "envd for template builds is unresolvable — every template build on this node will fail until it is fixed", zap.Error(envdErr))
		telemetry.ReportCriticalError(ctx, "envd for template builds is unresolvable", envdErr)
	}

	closers := make([]closeable, 0)
	defer func() {
		if e == nil {
			return
		}

		for _, closer := range closers {
			if err := closer.Close(); err != nil {
				logger.Error(ctx, "error closing resource", zap.Error(err))
			}
		}
	}()

	proxyTransport := oci.NewPuller(nil, pullerOpts...).Transport()
	// The mirror repository keeps this transport, so a change of the flag takes
	// effect only after a restart.
	mirrorTransport := proxyTransport
	if featureFlags.BoolFlag(ctx, featureflags.BaseImageLayerDownloadResumeFlag) {
		mirrorTransport = oci.NewResumingTransport(proxyTransport)
	}
	dockerhubRepository, err := dockerhub.GetRemoteRepository(ctx, dockerhub.WithTransport(mirrorTransport))
	if err != nil {
		return nil, fmt.Errorf("error getting docker remote repository provider: %w", err)
	}
	closers = append(closers, dockerhubRepository)

	buildCache := cache.NewBuildCache(ctx, meterProvider)
	buildLimiter, err := utils.NewAdjustableSemaphore(int64(featureflags.MaxConcurrentTemplateBuilds.Fallback()))
	if err != nil {
		return nil, fmt.Errorf("create template build limiter: %w", err)
	}
	buildMetrics, err := metrics.NewBuildMetrics(meterProvider)
	if err != nil {
		return nil, fmt.Errorf("failed to create build metrics: %w", err)
	}

	builder := build.NewBuilder(
		config.BuilderConfig,
		logger,
		featureFlags,
		sandboxFactory,
		templatePersistence,
		buildPersistence,
		oci.NewPuller(dockerhubRepository, oci.WithTransport(proxyTransport), oci.WithFeatureFlags(featureFlags)),
		proxy,
		sandboxFactory.Sandboxes,
		templateCache,
		buildMetrics,
		uploads,
	)

	store := &ServerStore{
		logger:          logger,
		info:            info,
		builder:         builder,
		buildCache:      buildCache,
		buildLimiter:    buildLimiter,
		buildLogger:     buildLogger,
		featureFlags:    featureFlags,
		templateStorage: templatePersistence,
		buildStorage:    buildPersistence,
		wg:              &sync.WaitGroup{},
		closers:         closers,
	}

	return store, nil
}

func (s *ServerStore) Close(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return errors.New("force exit, not waiting for builds to finish")
	default:
		var closersErr error
		for _, closer := range s.closers {
			err := closer.Close()
			if err != nil {
				closersErr = errors.Join(closersErr, err)
			}
		}
		if closersErr != nil {
			return fmt.Errorf("failed to close services: %w", closersErr)
		}

		return nil
	}
}

// Wait gracefully drains in-flight template builds during shutdown. It waits
// for running builds to finish, bounded by ctx, then gives consumers a grace
// period to read the final build status. It returns ctx.Err() if ctx is
// cancelled before the drain completes.
func (s *ServerStore) Wait(ctx context.Context) error {
	s.logger.Info(ctx, "Waiting for all build jobs to finish", zap.Int64("active_builds", s.activeBuilds.Load()))
	if err := utils.WaitGroupWait(ctx, s.wg); err != nil {
		return fmt.Errorf("waiting for template builds: %w", err)
	}

	if !env.IsLocal() {
		s.logger.Info(ctx, "Waiting for consumers to check build status")
		select {
		case <-time.After(consumerStatusCheckGracePeriod):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	s.logger.Info(ctx, "Template build queue cleaned")

	return nil
}
