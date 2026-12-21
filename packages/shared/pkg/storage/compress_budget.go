package storage

import (
	"context"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"golang.org/x/sync/semaphore"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/units"
)

// Cache writes can outlive uploads. They must not wait for capacity from
// the part that is handing them its frames.
var (
	uploadFrameBudget = newFrameBudget("upload")
	cacheFrameBudget  = newFrameBudget("cache")
)

// WatchUploadFrameBudget evaluates the flag with the process identity, never
// the team or sandbox of whichever upload happens to arrive next.
func WatchUploadFrameBudget(ctx context.Context, flags *featureflags.Client) func() {
	flag := featureflags.UploadFrameBudgetFlag
	changes, stop := flags.WatchFlag(flag.Key())
	refresh := func() {
		v := flags.JSONFlag(ctx, flag)
		uploadFrameBudget.setLimit(frameBudgetBytes(ctx, v, "uploadMiB"))
		cacheFrameBudget.setLimit(frameBudgetBytes(ctx, v, "cacheMiB"))
	}

	refresh()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range changes {
			refresh()
		}
	}()

	return func() {
		stop()
		<-done
		uploadFrameBudget.setLimit(0)
		cacheFrameBudget.setLimit(0)
	}
}

func frameBudgetBytes(ctx context.Context, flag ldvalue.Value, field string) int64 {
	v := flag.GetByKey(field)
	mib := v.Float64Value()
	if (!flag.IsNull() && flag.Type() != ldvalue.ObjectType) || (!v.IsNull() && v.Type() != ldvalue.NumberType) ||
		mib < 0 || mib > float64(units.BytesToMB(math.MaxInt64)) || math.Trunc(mib) != mib {
		logger.L().Warn(ctx, "Invalid upload frame budget; leaving limit disabled",
			zap.String("flag", featureflags.UploadFrameBudgetFlag.Key()), zap.String("field", field))

		return 0
	}

	return units.MBToBytes(int64(mib))
}

// Only the first waiter checks capacity. A stream of small frames must not
// starve a large part. Releases and flag changes never wait for admission.
type frameBudget struct {
	owner     string
	attrs     metric.MeasurementOption
	addOpts   []metric.AddOption
	limit     atomic.Int64
	used      atomic.Int64
	admission *semaphore.Weighted
	changed   chan struct{}
}

func newFrameBudget(owner string) *frameBudget {
	attrs := metric.WithAttributes(attribute.String("owner", owner))

	return &frameBudget{
		owner:     owner,
		attrs:     attrs,
		addOpts:   []metric.AddOption{attrs},
		admission: semaphore.NewWeighted(1),
		changed:   make(chan struct{}, 1),
	}
}

func (b *frameBudget) setLimit(limit int64) {
	b.limit.Store(limit)
	b.notify()
}

func (b *frameBudget) notify() {
	select {
	case b.changed <- struct{}{}:
	default:
	}
}

type frameBudgetFailureKey struct{}

type frameBudgetFailure struct {
	owner                  string
	limit, used, requested int64
	waited                 bool
}

func (b *frameBudget) reserve(ctx context.Context, size int64) (reserved int64, err error) {
	if b.limit.Load() == 0 {
		return 0, nil
	}

	start := time.Now()
	waited := false
	defer func() {
		if err != nil {
			if failure, ok := ctx.Value(frameBudgetFailureKey{}).(*atomic.Pointer[frameBudgetFailure]); ok {
				failure.CompareAndSwap(nil, &frameBudgetFailure{
					owner:     b.owner,
					limit:     b.limit.Load(),
					used:      b.used.Load(),
					requested: size,
					waited:    waited,
				})
			}
		}
		if waited {
			frameBudgetWait.Record(ctx, float64(time.Since(start))/float64(time.Millisecond), b.attrs)
		}
		frameBudgetAttempts.Add(ctx, 1, b.addOpts...)
	}()
	if !b.admission.TryAcquire(1) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		waited = true
		if err := b.admission.Acquire(ctx, 1); err != nil {
			return 0, err
		}
	}
	defer b.admission.Release(1)

	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		// Read usage first so a concurrent release cannot be paired with a
		// pre-shrink limit. An encoder can also charge an overage at any time.
		used := b.used.Load()
		limit := b.limit.Load()
		if limit == 0 {
			return 0, nil
		}
		// Charge oversized requests in full so a resize cannot lose their weight.
		if used == 0 || size <= limit-used {
			if !b.used.CompareAndSwap(used, used+size) {
				continue
			}

			return size, nil
		}

		waited = true
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-b.changed:
		}
	}
}

func (b *frameBudget) release(n int64) {
	if n == 0 {
		return
	}
	b.used.Add(-n)
	b.notify()
}

// Each stream needs enough space to finish a part before any upload can free it.
func partReservation(c CompressConfig) int64 {
	// Both codecs can emit the raw input plus headers. Even at the smallest
	// frame size (1 KiB), another frame covers that overhead.
	maxFrame := 2 * int64(c.FrameSize())

	// All workers may still be encoding when the reader sees a size below
	// the threshold. It can submit one more frame before checking again.
	workers := int64(max(c.FrameEncodeWorkers, 1))
	threshold := c.MinPartSize()
	if threshold <= 0 || maxFrame <= 0 || workers >= (math.MaxInt64-threshold)/maxFrame {
		return math.MaxInt64
	}

	return threshold + (workers+1)*maxFrame
}

// A known input can't produce more than the sum of its encoded frames.
// Compute the two possible frame bounds once, not for every frame.
func uploadReservation(in io.Reader, cfg CompressConfig, pool *sync.Pool) int64 {
	limit := partReservation(cfg)
	sized, ok := in.(interface{ Size() int64 })
	if !ok {
		return limit
	}
	size, frameSize := sized.Size(), int64(cfg.FrameSize())
	if size <= 0 || size >= limit || frameSize <= 0 || size > math.MaxInt64/4 {
		return limit
	}

	c := pool.Get().(compressor)
	defer pool.Put(c)
	var bound int64
	if full := size / frameSize; full > 0 {
		bound = full * int64(c.maxEncodedSize(int(frameSize)))
	}
	if tail := size % frameSize; tail > 0 {
		bound += int64(c.maxEncodedSize(int(tail)))
	}

	// Allow 5% headroom without increasing the normal multipart reservation.
	return min(limit, bound+(bound+19)/20)
}
