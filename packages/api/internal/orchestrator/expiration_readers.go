package orchestrator

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/kube"
)

func expirationReaders(ctx context.Context, config cfg.Config) servicediscovery.Discoverer {
	if !config.SplitExpirationReaders {
		return servicediscovery.NewStatic(nil, 0)
	}
	if config.PodName == "" || config.PodNamespace == "" {
		logger.L().Warn(ctx, "Falling back to full expiration sweeps without pod identity")

		return servicediscovery.NewStatic(nil, 0)
	}

	// The orchestrator discovery endpoint can point at a different cluster.
	client, err := kube.NewClient(ctx, "")
	if err != nil {
		logger.L().Warn(ctx, "Falling back to full expiration sweeps", zap.Error(err))

		return servicediscovery.NewStatic(nil, 0)
	}

	pods := kube.NewReadyPods(client, config.PodNamespace, "app.kubernetes.io/name=api")

	readers := &readerDiscovery{Discoverer: pods, name: config.PodName, log: logger.L()}

	return servicediscovery.Cached(readers, logger.L(), 2*time.Second)
}

// Observe refreshes before caching so an unsynced cache and repeated polls stay quiet.
type readerDiscovery struct {
	servicediscovery.Discoverer

	name     string
	log      logger.Logger
	fallback atomic.Bool
}

func (d *readerDiscovery) ListInstances(ctx context.Context) ([]servicediscovery.Instance, error) {
	pods, err := d.Discoverer.ListInstances(ctx)
	if errors.Is(err, context.Canceled) {
		return pods, err
	}
	fallback := err != nil || !slices.ContainsFunc(pods, func(p servicediscovery.Instance) bool { return p.WorkloadID == d.name })
	if d.fallback.Swap(fallback) == fallback {
		return pods, err
	}
	if fallback {
		d.log.Warn(ctx, "Falling back to full expiration sweeps", zap.String("pod", d.name), zap.Int("ready_pods", len(pods)), zap.Error(err))
	} else {
		d.log.Info(ctx, "Expiration reader discovery recovered", zap.Int("ready_pods", len(pods)))
	}

	return pods, err
}

func readerPosition(ctx context.Context, readers servicediscovery.Discoverer, name string) (int, int) {
	pods, err := readers.ListInstances(ctx)
	if err != nil {
		return 0, 1
	}

	var index int
	var found bool
	for _, pod := range pods {
		if pod.WorkloadID < name {
			index++
		} else if pod.WorkloadID == name {
			found = true
		}
	}
	if !found {
		return 0, 1
	}

	return index, len(pods)
}
