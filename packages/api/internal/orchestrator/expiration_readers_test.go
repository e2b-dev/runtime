package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
)

type readerList struct {
	servicediscovery.NoSync

	pods []servicediscovery.Instance
	err  error
}

func (l readerList) ListInstances(context.Context) ([]servicediscovery.Instance, error) {
	return l.pods, l.err
}

func TestReaderPosition(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	pods := []servicediscovery.Instance{{WorkloadID: "api-c"}, {WorkloadID: "api-a"}, {WorkloadID: "api-b"}}
	for i, name := range []string{"api-a", "api-b", "api-c"} {
		index, count := readerPosition(ctx, readerList{pods: pods}, name)
		assert.Equal(t, i, index)
		assert.Equal(t, 3, count)
	}

	for name, d := range map[string]servicediscovery.Discoverer{
		"not in roster":    readerList{pods: pods[:2]},
		"stale roster":     readerList{pods: pods, err: context.DeadlineExceeded},
		"disabled":         expirationReaders(ctx, cfg.Config{PodName: "api-b", PodNamespace: "api"}),
		"missing identity": expirationReaders(ctx, cfg.Config{SplitExpirationReaders: true}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			index, count := readerPosition(t.Context(), d, "api-b")
			assert.Zero(t, index)
			assert.Equal(t, 1, count)
		})
	}
}

func TestExpirationReaderFallback(t *testing.T) {
	t.Parallel()

	core, events := observer.New(zap.InfoLevel)
	pods := []servicediscovery.Instance{{WorkloadID: "api-a"}, {WorkloadID: "api-b"}}
	source := &readerList{pods: pods[1:]}
	readers := &readerDiscovery{Discoverer: source, name: "api-b", log: logger.NewTracedLoggerFromCore(core)}
	initial := servicediscovery.Cached(readers, readers.log, time.Second)
	idx, size := readerPosition(t.Context(), initial, "api-b")
	assert.Zero(t, idx)
	assert.Equal(t, 1, size)
	assert.Zero(t, events.Len())
	check := func(index, count, warns, infos int) {
		t.Helper()
		for range 60 {
			i, n := readerPosition(t.Context(), readers, "api-b")
			assert.Equal(t, index, i)
			assert.Equal(t, count, n)
		}
		assert.Equal(t, warns, events.FilterLevelExact(zap.WarnLevel).Len())
		assert.Equal(t, infos, events.FilterLevelExact(zap.InfoLevel).Len())
	}
	check(0, 1, 0, 0)
	source.pods = pods
	check(1, 2, 0, 0)
	source.err = context.DeadlineExceeded
	check(0, 1, 1, 0)
	source.err = nil
	source.pods = pods[:1]
	check(0, 1, 1, 0)
	source.pods = pods
	check(1, 2, 1, 1)
	source.pods = nil
	check(0, 1, 2, 1)
	source.pods = pods[1:]
	check(0, 1, 2, 2)
	source.err = context.Canceled
	check(0, 1, 2, 2)
}
