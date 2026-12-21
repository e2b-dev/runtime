package redis

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/bsm/redislock"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	lockNotificationRetryMinDelay = 5 * time.Millisecond
	lockNotificationRetryMaxDelay = 25 * time.Millisecond
)

type lockObtainer interface {
	Obtain(ctx context.Context, key string, ttl time.Duration, opt *redislock.Options) (*redislock.Lock, error)
}

type storageLocker struct {
	redisClient            redis.UniversalClient
	client                 lockObtainer
	subManager             *subscriptionManager
	notifier               notifier
	notificationRetryDelay func() time.Duration
}

func newStorageLocker(redisClient redis.UniversalClient, subManager *subscriptionManager, n notifier) *storageLocker {
	return &storageLocker{
		redisClient:            redisClient,
		client:                 redislock.New(redisClient),
		subManager:             subManager,
		notifier:               n,
		notificationRetryDelay: sampleLockNotificationRetryDelay,
	}
}

type storageLock struct {
	*redislock.Lock

	redisClient redis.UniversalClient
	notifier    notifier
}

func (l *storageLock) Release(ctx context.Context) error {
	return releaseStorageLock(ctx, l.redisClient, l.notifier, l.Key(), l.Token()+l.Metadata())
}

// releaseStorageLock atomically releases lockKey if it still holds lockValue,
// consumes any same-slot waiter marker, and publishes a wakeup only when a
// waiter was present.
func releaseStorageLock(ctx context.Context, client redis.UniversalClient, n notifier, lockKey, lockValue string) error {
	released, err := RunScript(ctx, client, "release_lock", releaseLockScript, []string{lockKey, lockWaiterKey(lockKey)}, lockValue).Int64()
	if err != nil {
		return err
	}
	if released == 0 {
		return redislock.ErrLockNotHeld
	}
	if released == 2 && n != nil {
		n.Publish(ctx, getLockRoutingKey(lockKey))
	}

	return nil
}

func (l *storageLocker) markWaiter(ctx context.Context, lockKey string, timeout time.Duration) {
	if l.redisClient == nil {
		return
	}
	ttl := max(timeout, time.Second)
	_ = l.redisClient.Set(ctx, lockWaiterKey(lockKey), "1", ttl).Err()
}

func (l *storageLocker) Obtain(ctx context.Context, lockKey string, timeout time.Duration) (*storageLock, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Supply a per-Obtain UUID token so bsm/redislock skips its global
	// randomToken mutex and replays after dropped replies recover ownership.
	opt := &redislock.Options{Token: uuid.NewString()}

	lock, err := l.tryLock(ctx, lockKey, timeout, opt)
	if err == nil {
		return lock, nil
	}
	if !errors.Is(err, redislock.ErrNotObtained) {
		return nil, err
	}

	ch, cleanup := l.subManager.subscribe(getLockRoutingKey(lockKey))
	defer cleanup()

	// Set the same-slot waiter marker before rechecking tryLock so any release
	// that happens after we subscribed sees the marker and publishes.
	l.markWaiter(ctx, lockKey, timeout)

	// Recheck after subscribing so a release between the first attempt and
	// registration cannot be missed.
	lock, err = l.tryLock(ctx, lockKey, timeout, opt)
	if err == nil {
		return lock, nil
	}
	if !errors.Is(err, redislock.ErrNotObtained) {
		return nil, err
	}

	backoff := lockRetryMinInterval
	timer := time.NewTimer(jitterBackoff(backoff))
	defer stopAndDrainLockTimer(timer)

	notificationRetryPending := false
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ch:
			if notificationRetryPending {
				continue
			}

			stopAndDrainLockTimer(timer)
			timer.Reset(l.notificationRetryDelay())
			notificationRetryPending = true
		case <-timer.C:
			retryFromNotification := notificationRetryPending
			notificationRetryPending = false
			if retryFromNotification {
				drainLockNotification(ch)
			} else {
				backoff = min(backoff*2, lockRetryMaxInterval)
			}

			// Cancellation can become ready at the same time as the timer. Avoid
			// starting another Redis operation after the caller's deadline.
			if err := ctx.Err(); err != nil {
				return nil, err
			}

			// Mark before tryLock so a release racing tryLock sees the marker
			// on both notification and fallback-timer retries.
			l.markWaiter(ctx, lockKey, timeout)

			lock, err = l.tryLock(ctx, lockKey, timeout, opt)
			if err == nil {
				return lock, nil
			}
			if !errors.Is(err, redislock.ErrNotObtained) {
				return nil, err
			}

			// Notification retries leave the current fallback base unchanged.
			// Only a fallback timer firing advances the exponential backoff.
			timer.Reset(jitterBackoff(backoff))
		}
	}
}

func (l *storageLocker) tryLock(ctx context.Context, lockKey string, timeout time.Duration, opt *redislock.Options) (*storageLock, error) {
	lock, err := l.client.Obtain(ctx, lockKey, timeout, opt)
	if err != nil {
		return nil, err
	}

	return &storageLock{
		Lock:        lock,
		redisClient: l.redisClient,
		notifier:    l.notifier,
	}, nil
}

func jitterBackoff(backoff time.Duration) time.Duration {
	factor := 1 + lockRetryJitter*(2*rand.Float64()-1)

	return time.Duration(float64(backoff) * factor)
}

func sampleLockNotificationRetryDelay() time.Duration {
	return lockNotificationRetryMinDelay + time.Duration(rand.Int64N(int64(lockNotificationRetryMaxDelay-lockNotificationRetryMinDelay)))
}

func stopAndDrainLockTimer(timer *time.Timer) {
	if timer.Stop() {
		return
	}

	select {
	case <-timer.C:
	default:
	}
}

func drainLockNotification(ch <-chan struct{}) {
	select {
	case <-ch:
	default:
	}
}
