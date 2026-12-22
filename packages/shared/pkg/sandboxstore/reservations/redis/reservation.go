package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jellydator/ttlcache/v3"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/sync/singleflight"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	storage_redis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const (
	resultTTL = 30 * time.Second

	// fallbackPollInterval is how often the waiter re-checks Redis when no
	// PubSub wakeup arrives
	fallbackPollInterval = 1 * time.Second

	// StaleTTL is the maximum age of a pending entry before it is considered stale
	// and can be replaced. This handles an API instance crashing mid-creation.
	// 90 seconds is well beyond any realistic sandbox creation time.
	StaleTTL = 90 * time.Second

	// KillClaimTTL only has to outlive the snapshot delete: once the snapshot
	// is gone, a resume fails on its own.
	KillClaimTTL = 30 * time.Second

	layoutPinTTLSeconds = int((StaleTTL + resultTTL) / time.Second)
)

// ReapableAt is the earliest instant another reserver can replace a pending
// entry reserved at reservedAt: the score and the inclusive stale cutoff are
// whole seconds. Work that runs on for a caller that left (a resume create
// and its bookkeeping) must end before it.
func ReapableAt(reservedAt time.Time) time.Time {
	return reservedAt.Truncate(time.Second).Add(StaleTTL)
}

var _ sandboxtypes.ReservationStorage = (*ReservationStorage)(nil)

// Publish is fire-and-forget — drops on queue saturation are recovered by the waiter's fallback ticker.
type Notifier interface {
	Subscribe(routingKey string) (<-chan struct{}, func())
	Publish(ctx context.Context, routingKey string)
}

func noopTeamSlotSharding(context.Context, uuid.UUID) bool {
	return false
}

// ReservationOption configures optional behavior on ReservationStorage.
type ReservationOption func(*ReservationStorage)

// WithTeamSlotSharding enables 32-bucket CRC16 sharding for teams where enabled returns true.
func WithTeamSlotSharding(enabled func(ctx context.Context, teamID uuid.UUID) bool) ReservationOption {
	return func(s *ReservationStorage) {
		if enabled != nil {
			s.teamSlotSharding = enabled
		}
	}
}

type ReservationStorage struct {
	redisClient redis.UniversalClient
	notifier    Notifier

	// pollInterval is fallbackPollInterval. It is a field so that a test can
	// leave the notifier as a waiter's only wakeup.
	pollInterval time.Duration

	teamSlotSharding     func(ctx context.Context, teamID uuid.UUID) bool
	minShardedLimit      int
	teamCountCacheTTL    time.Duration
	reconcileWaitTimeout time.Duration
	teamCounts           *ttlcache.Cache[string, *teamCountEntry]
	teamShardedMarked    *ttlcache.Cache[string, teamShardedMarker]
	teamCountGroup       singleflight.Group
	quotaExcess          metric.Int64Histogram
}

func NewReservationStorage(redisClient redis.UniversalClient, notifier Notifier, opts ...ReservationOption) *ReservationStorage {
	meter := otel.Meter("github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis")
	s := &ReservationStorage{
		quotaExcess:          utils.Must(telemetry.GetHistogram(meter, telemetry.ApiRedisReservationQuotaExcess)),
		redisClient:          redisClient,
		notifier:             notifier,
		pollInterval:         fallbackPollInterval,
		teamSlotSharding:     noopTeamSlotSharding,
		minShardedLimit:      defaultMinShardedTeamLimit,
		teamCountCacheTTL:    teamCountCacheTTL,
		reconcileWaitTimeout: reconcileWaitTimeout,
		teamCounts: ttlcache.New(
			ttlcache.WithTTL[string, *teamCountEntry](teamCountEntryIdleTTL),
			ttlcache.WithCapacity[string, *teamCountEntry](teamCountCacheCapacity),
		),
		teamShardedMarked: ttlcache.New(
			ttlcache.WithTTL[string, teamShardedMarker](10*time.Minute),
			ttlcache.WithCapacity[string, teamShardedMarker](teamCountCacheCapacity),
		),
	}
	for _, opt := range opts {
		opt(s)
	}

	return s
}

func (s *ReservationStorage) readOrLegacyLayout(ctx context.Context, sandboxID string) (teamindex.Layout, error) {
	layout, ok, err := teamindex.ReadLayout(ctx, s.redisClient, sandboxID)
	if err != nil {
		return "", err
	}
	if ok {
		return layout, nil
	}

	return teamindex.LayoutLegacy, nil
}

func (s *ReservationStorage) hasLegacySandbox(ctx context.Context, teamID, sandboxID string, staleCutoffSec int64) (bool, error) {
	legacy := teamindex.LegacyPrefix(teamID)
	n, err := storage_redis.RunScript(ctx, s.redisClient, "has_legacy_sandbox", hasLegacySandboxScript,
		[]string{legacy.IndexKey(), legacy.PendingKey(), legacy.KillClaimKey(sandboxID), legacy.ResultKey(sandboxID)},
		sandboxID, staleCutoffSec,
	).Int()
	if err != nil {
		return false, fmt.Errorf("failed to check legacy sandbox reservation: %w", err)
	}

	return n > 0, nil
}

func interpretReserveResult(teamID uuid.UUID, result int) (bool, error) {
	switch result {
	case reserveResultReserved:
		return true, nil

	case reserveResultAlreadyInStorage:
		return false, sandboxtypes.ErrAlreadyExists

	case reserveResultAlreadyPending:
		return false, nil

	case reserveResultLimitExceeded:
		return false, &sandboxtypes.LimitExceededError{TeamID: teamID}

	case reserveResultKilled:
		return false, sandboxtypes.ErrSandboxKilled

	default:
		return false, fmt.Errorf("unexpected reserve script result: %d", result)
	}
}

func (s *ReservationStorage) Reserve(ctx context.Context, teamID uuid.UUID, sandboxID, executionID string, limit int) (bool, error) {
	teamIDStr := teamID.String()
	preferSharded := (limit < 0 || limit >= s.minShardedLimit) && s.teamSlotSharding(ctx, teamID)

	runReserve := func(prefix teamindex.TeamPrefix, effectiveLimit int, guardLegacy bool) (int, error) {
		keys := []string{prefix.IndexKey(), prefix.PendingKey(), prefix.PendingOwnersKey(), prefix.KillClaimKey(sandboxID), prefix.ResultKey(sandboxID), prefix.ResultOwnerKey(sandboxID)}
		if guardLegacy {
			keys = append(keys, teamindex.ShardedUsedKey(teamIDStr))
		}

		now := time.Now()

		return storage_redis.RunScript(ctx, s.redisClient, "reserve", reserveScript, keys,
			sandboxID, effectiveLimit, now.Unix(), now.Add(-StaleTTL).Unix(), executionID, int(resultTTL.Seconds()),
		).Int()
	}

	pinSharded := preferSharded
	if preferSharded {
		shardedSince, err := s.ensureTeamShardedUsed(ctx, teamIDStr)
		if err != nil {
			return false, err
		}

		// A previous version may have reserved on the legacy slot without a pin.
		checkLegacy := shardedSince.IsZero() || time.Since(shardedSince) < shardedTransitionWindow
		if !checkLegacy {
			var legacyErr error
			checkLegacy, legacyErr = s.hasLegacyPending(ctx, teamIDStr, limit)
			if legacyErr != nil {
				return false, legacyErr
			}
		}
		if checkLegacy {
			staleCutoffSec := time.Now().Add(-StaleTTL).Unix()
			inLegacy, legacyErr := s.hasLegacySandbox(ctx, teamIDStr, sandboxID, staleCutoffSec)
			if legacyErr != nil {
				return false, legacyErr
			}
			if inLegacy {
				pinSharded = false
			}
		}
	}

	// A restored team slot can lose its marker while the sandbox pin survives.
	// Pin before admission so even a concurrent first writer uses the same slot.
	layout, err := teamindex.PinLayout(ctx, s.redisClient, storage_redis.RunScript, sandboxID, pinSharded, layoutPinTTLSeconds)
	if err != nil {
		return false, err
	}

	if !preferSharded {
		if layout == teamindex.LayoutLegacy && !s.isLocallyMarkedSharded(teamIDStr) {
			result, err := runReserve(teamindex.LegacyPrefix(teamIDStr), limit, true)
			if err != nil {
				return false, fmt.Errorf("failed to run reserve script: %w", err)
			}
			if result != reserveResultShardedUsed {
				return interpretReserveResult(teamID, result)
			}
		}

		if _, err := s.ensureTeamShardedUsed(ctx, teamIDStr); err != nil {
			return false, err
		}
	}

	effectiveLimit, finishAdmission, err := s.beginAdmission(ctx, teamIDStr, layout, limit)
	if err != nil {
		return false, err
	}

	reserved := false
	defer func() {
		finishAdmission(reserved)
	}()

	prefix := teamindex.PrefixForLayout(teamIDStr, sandboxID, layout)
	result, err := runReserve(prefix, effectiveLimit, false)
	if err != nil {
		return false, fmt.Errorf("failed to run reserve script: %w", err)
	}

	reserved = result == reserveResultReserved

	return interpretReserveResult(teamID, result)
}

// ClaimKill blocks new reservations of a paused sandbox while its snapshot is
// deleted. It returns claimed=false when a resume is in flight or the sandbox
// is running again; otherwise claimID is what ReleaseKillClaim takes.
func (s *ReservationStorage) ClaimKill(ctx context.Context, teamID uuid.UUID, sandboxID string) (claimID string, claimed bool, err error) {
	teamIDStr := teamID.String()
	// Only Reserve knows the team's concurrency limit and may create a new
	// sharded layout pin; ClaimKill preserves an existing sharded pin and
	// defaults unpinned paused sandboxes to legacy.
	layout, err := teamindex.PinLayout(ctx, s.redisClient, storage_redis.RunScript, sandboxID, false, layoutPinTTLSeconds)
	if err != nil {
		return "", false, err
	}

	prefix := teamindex.PrefixForLayout(teamIDStr, sandboxID, layout)
	staleCutoffSec := time.Now().Add(-StaleTTL).Unix()
	claimID = uuid.NewString()

	result, err := storage_redis.RunScript(ctx, s.redisClient, "claim_kill", claimKillScript,
		[]string{prefix.IndexKey(), prefix.PendingKey(), prefix.PendingOwnersKey(), prefix.KillClaimKey(sandboxID)},
		sandboxID, int(KillClaimTTL.Seconds()), staleCutoffSec, claimID, int(resultTTL.Seconds()),
	).Int()
	if err != nil {
		return "", false, fmt.Errorf("failed to run claim-kill script: %w", err)
	}

	switch result {
	case claimKillResultClaimed:
		return claimID, true, nil
	case claimKillResultInFlight:
		return "", false, nil
	default:
		return "", false, fmt.Errorf("unexpected claim-kill script result: %d", result)
	}
}

func (s *ReservationStorage) ReleaseKillClaim(ctx context.Context, teamID uuid.UUID, sandboxID, claimID string) error {
	layout, err := s.readOrLegacyLayout(ctx, sandboxID)
	if err != nil {
		return err
	}
	prefix := teamindex.PrefixForLayout(teamID.String(), sandboxID, layout)

	if err := s.redisClient.SRem(ctx, prefix.KillClaimKey(sandboxID), claimID).Err(); err != nil {
		return fmt.Errorf("failed to release kill claim: %w", err)
	}

	return nil
}

func (s *ReservationStorage) Release(ctx context.Context, teamID uuid.UUID, sandboxID, executionID string) error {
	teamIDStr := teamID.String()
	layout, err := s.readOrLegacyLayout(ctx, sandboxID)
	if err != nil {
		return err
	}
	prefix := teamindex.PrefixForLayout(teamIDStr, sandboxID, layout)

	released, err := storage_redis.RunScript(ctx, s.redisClient, "release", releaseScript,
		[]string{prefix.PendingKey(), prefix.PendingOwnersKey(), prefix.ResultKey(sandboxID), prefix.ResultOwnerKey(sandboxID), prefix.WaitersKey(sandboxID)},
		sandboxID, executionID,
	).Int()
	if err != nil {
		return fmt.Errorf("failed to run release script: %w", err)
	}

	if released == 0 {
		logger.L().Debug(ctx, "Ignored sandbox reservation release", logger.WithTeamID(teamIDStr), logger.WithSandboxID(sandboxID), logger.WithExecutionID(executionID))

		return nil
	}

	s.markTeamCountsDirty(teamIDStr)

	if released == 2 {
		s.notifier.Publish(ctx, getReservationRoutingKey(teamIDStr, sandboxID))
	}

	return nil
}

func (s *ReservationStorage) FinishStart(ctx context.Context, teamID uuid.UUID, sandboxID, executionID string, result []byte) error {
	teamIDStr := teamID.String()
	layout, err := teamindex.RenewLayout(ctx, s.redisClient, storage_redis.RunScript, sandboxID, layoutPinTTLSeconds)
	if err != nil {
		return err
	}
	prefix := teamindex.PrefixForLayout(teamIDStr, sandboxID, layout)
	routingKey := getReservationRoutingKey(teamIDStr, sandboxID)

	ttlSeconds := int(resultTTL.Seconds())
	finished, err := storage_redis.RunScript(ctx, s.redisClient, "finish_start", finishStartScript,
		[]string{prefix.PendingKey(), prefix.PendingOwnersKey(), prefix.ResultKey(sandboxID), prefix.ResultOwnerKey(sandboxID), prefix.WaitersKey(sandboxID)},
		sandboxID, result, ttlSeconds, executionID,
	).Int()
	if err != nil {
		return fmt.Errorf("failed to run finish-start script: %w", err)
	}

	if finished == 0 {
		logger.L().Debug(ctx, "Ignored sandbox reservation completion", logger.WithTeamID(teamIDStr), logger.WithSandboxID(sandboxID), logger.WithExecutionID(executionID))

		return nil
	}

	s.markTeamCountsDirty(teamIDStr)

	if finished == 2 {
		s.notifier.Publish(ctx, routingKey)
	}

	return nil
}

func (s *ReservationStorage) WaitForStart(ctx context.Context, teamID uuid.UUID, sandboxID string) ([]byte, error) {
	teamIDStr := teamID.String()
	routingKey := getReservationRoutingKey(teamIDStr, sandboxID)

	ch, cleanup := s.notifier.Subscribe(routingKey)
	defer cleanup()

	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()

	var registeredKey string
	for {
		layout, err := s.readOrLegacyLayout(ctx, sandboxID)
		if err != nil {
			return nil, err
		}
		prefix := teamindex.PrefixForLayout(teamIDStr, sandboxID, layout)
		if done, result, err := s.tryReadResult(ctx, prefix.ResultKey(sandboxID), prefix.PendingKey(), sandboxID); done {
			return result, err
		}

		// A successor can use a different bucket. Register in its slot and
		// probe again in case the owner finished before the marker was set.
		waiterKey := prefix.WaitersKey(sandboxID)
		if waiterKey != registeredKey {
			_ = s.redisClient.Set(ctx, waiterKey, "1", StaleTTL+resultTTL).Err()
			registeredKey = waiterKey

			continue
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ch:
			// The previous owner consumed the marker.
			registeredKey = ""
		case <-ticker.C:
		}
	}
}

// tryReadResult performs a single probe of the reservation state.
//
// Returns done=true when the wait is over:
//   - the result key holds an encoded terminal result, or
//   - the sandbox vanished from the pending set without a result, or
//   - the Redis call itself failed.
//
// Returns done=false when the reservation is still pending and the caller
// should wait for the next wakeup.
func (s *ReservationStorage) tryReadResult(
	ctx context.Context,
	resultKey, pendingSetKey, sandboxID string,
) (done bool, result []byte, err error) {
	data, getErr := s.redisClient.Get(ctx, resultKey).Bytes()
	if getErr == nil {
		return true, data, nil
	}
	if !errors.Is(getErr, redis.Nil) {
		return true, nil, fmt.Errorf("failed to check result key: %w", getErr)
	}

	// No result yet, so check whether another instance is still creating the sandbox.
	scoreErr := s.redisClient.ZScore(ctx, pendingSetKey, sandboxID).Err()
	if errors.Is(scoreErr, redis.Nil) {
		// Re-read the result in case FinishStart or a new Release wrote it
		// between the initial GET and the legacy pending-set check.
		data, getErr = s.redisClient.Get(ctx, resultKey).Bytes()
		if getErr == nil {
			return true, data, nil
		}
		if !errors.Is(getErr, redis.Nil) {
			return true, nil, fmt.Errorf("failed to check result key: %w", getErr)
		}

		return true, nil, &sandboxtypes.StartResultMissingError{SandboxID: sandboxID}
	}
	if scoreErr != nil {
		return true, nil, fmt.Errorf("failed to check pending set: %w", scoreErr)
	}

	// Still pending, no result yet.
	return false, nil, nil
}

// CountActive returns the reported number of running and non-stale pending
// sandboxes for a team across the legacy single-slot layout and all 32 sharded
// buckets, counting each sandbox once even while it appears in both the
// running index and the pending set. Admission still sums SCARD and ZCOUNT
// separately on the hot path, so this reported figure can momentarily be lower
// during the brief window between storage.Add and FinishStart.
func CountActive(ctx context.Context, client redis.UniversalClient, teamID uuid.UUID) (int64, error) {
	if client == nil {
		return 0, errors.New("redis client is not configured")
	}

	teamIDStr := teamID.String()
	staleCutoffStr := fmt.Sprintf("(%d", time.Now().Add(-StaleTTL).Unix())

	var prefixes [teamindex.BucketCount + 1]teamindex.TeamPrefix
	prefixes[0] = teamindex.LegacyPrefix(teamIDStr)
	for i := range teamindex.BucketCount {
		prefixes[i+1] = teamindex.BucketPrefix(teamIDStr, i)
	}

	pipe := client.Pipeline()
	var cmds [teamindex.BucketCount + 1]*redis.Cmd
	for i, p := range prefixes {
		cmds[i] = countPrefixActiveScript.EvalSha(ctx, pipe, prefixKeys(p), staleCutoffStr)
	}
	if _, err := pipe.Exec(ctx); err != nil && !redis.HasErrorPrefix(err, "NOSCRIPT") {
		return 0, fmt.Errorf("count active sandboxes: %w", err)
	}

	var total int64
	for i, cmd := range cmds {
		n, err := cmd.Int64()
		if err == nil {
			total += n

			continue
		}
		if !redis.HasErrorPrefix(err, "NOSCRIPT") {
			return 0, fmt.Errorf("count active sandboxes: %w", err)
		}

		n, err = storage_redis.RunScript(ctx, client, "count_prefix_active", countPrefixActiveScript, prefixKeys(prefixes[i]), staleCutoffStr).Int64()
		if err != nil {
			return 0, fmt.Errorf("count active sandboxes: %w", err)
		}
		total += n
	}

	return total, nil
}

func prefixKeys(p teamindex.TeamPrefix) []string {
	return []string{p.IndexKey(), p.PendingKey()}
}
