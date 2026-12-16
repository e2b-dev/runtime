package redis

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

type noopNotifier struct{}

func (noopNotifier) Subscribe(string) (<-chan struct{}, func()) {
	return make(chan struct{}), func() {}
}

func (noopNotifier) Publish(context.Context, string) {}

func primaryForSlot(slot uint16, numPrimaries int) int {
	const totalSlots = 16384
	q := totalSlots / numPrimaries
	r := totalSlots % numPrimaries
	s := int(slot)
	if s < r*(q+1) {
		return s / (q + 1)
	}

	return r + (s-r*(q+1))/q
}

func seedShardedIndex(t *testing.T, client redis.UniversalClient, teamID uuid.UUID, count int, prefix string) {
	t.Helper()

	ctx := t.Context()
	pipe := client.Pipeline()
	for i := range count {
		id := fmt.Sprintf("%s-%04d", prefix, i)
		pipe.SAdd(ctx, teamindex.PrefixForLayout(teamID.String(), id, teamindex.LayoutSharded).IndexKey(), id)
	}
	_, err := pipe.Exec(ctx)
	require.NoError(t, err)
}

func TestShardedReservations_OnlyOwnerWakesParkedWaiter(t *testing.T) {
	t.Parallel()

	for _, action := range []string{"FinishStart", "Release"} {
		t.Run(action, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			reader, counter := setupParkingReservationStorage(t)
			client := reader.redisClient
			owner := NewReservationStorage(client, reader.notifier, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool { return true }))
			team := uuid.New()
			id := "sharded-waiter"
			reserved, err := owner.Reserve(ctx, team, id, testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.True(t, reserved)

			counter.Reset()
			waiter := startWaiter(ctx, reader, team, id)
			waitForParkedWaiters(t, counter, 1)
			key := teamindex.PrefixForLayout(team.String(), id, teamindex.LayoutSharded).WaitersKey(id)
			require.Equal(t, int64(1), client.Exists(ctx, key).Val())

			notifications := &countingNotifier{}
			stale := NewReservationStorage(client, notifications)
			require.NoError(t, stale.FinishStart(ctx, team, id, "previous", []byte("stale")))
			require.NoError(t, stale.Release(ctx, team, id, "previous"))
			require.Zero(t, notifications.published)
			require.Equal(t, int64(1), client.Exists(ctx, key).Val())

			if action == "FinishStart" {
				require.NoError(t, owner.FinishStart(ctx, team, id, testExecutionID, testResult))
				got := requireOutcome(t, waiter)
				require.NoError(t, got.err)
				require.Equal(t, testResult, got.result)
			} else {
				require.NoError(t, owner.Release(ctx, team, id, testExecutionID))
				require.ErrorAs(t, requireOutcome(t, waiter).err, new(*sandboxtypes.StartResultMissingError))
			}
			require.Zero(t, client.Exists(ctx, key).Val())
		})
	}
}

func TestShardedReservations_SameSlotAndPrimarySpread(t *testing.T) {
	t.Parallel()

	teamID := uuid.NewString()
	for i := range 64 {
		sandboxID := fmt.Sprintf("sbx-slot-check-%03d", i)
		prefix := teamindex.PrefixForLayout(teamID, sandboxID, teamindex.LayoutSharded)
		keys := []string{
			prefix.IndexKey(),
			prefix.PendingKey(),
			prefix.PendingOwnersKey(),
			prefix.ResultKey(sandboxID),
			prefix.ResultOwnerKey(sandboxID),
			prefix.KillClaimKey(sandboxID),
			prefix.WaitersKey(sandboxID),
		}
		assert.True(t, redis_utils.AllSameSlot(keys...), "keys for %s must share one cluster slot: %v", sandboxID, keys)
	}

	cases := []struct {
		name         string
		numPrimaries int
		wantMin      int
		wantMax      int
	}{
		{name: "32 primaries", numPrimaries: 32, wantMin: 1, wantMax: 1},
		{name: "16 primaries", numPrimaries: 16, wantMin: 2, wantMax: 2},
		{name: "12 primaries", numPrimaries: 12, wantMin: 2, wantMax: 3},
		{name: "6 primaries", numPrimaries: 6, wantMin: 5, wantMax: 6},
		{name: "3 primaries", numPrimaries: 3, wantMin: 10, wantMax: 11},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			counts := make([]int, tc.numPrimaries)
			for b := range teamindex.BucketCount {
				key := teamindex.BucketPrefix(teamID, b).IndexKey()
				counts[primaryForSlot(redis_utils.HashSlot(key), tc.numPrimaries)]++
			}
			for p, c := range counts {
				assert.GreaterOrEqual(t, c, tc.wantMin, "primary %d got %d buckets", p, c)
				assert.LessOrEqual(t, c, tc.wantMax, "primary %d got %d buckets", p, c)
			}
		})
	}
}

func TestShardedReservations_RejectedRetryPreservesLegacyResult(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	legacy := NewReservationStorage(client, noopNotifier{})
	team := uuid.New()
	id := uuid.NewString()
	won, err := legacy.Reserve(ctx, team, id, "first", 1)
	require.NoError(t, err)
	require.True(t, won)
	won, err = legacy.Reserve(ctx, team, id, "waiter", 1)
	require.NoError(t, err)
	require.False(t, won)
	require.NoError(t, legacy.FinishStart(ctx, team, id, "first", testResult))
	// An older writer left the result on the team slot without a layout pin.
	require.NoError(t, client.Del(ctx, teamindex.LayoutKey(id)).Err())

	// Use the last slot before a retry on a newly enabled replica.
	won, err = legacy.Reserve(ctx, team, uuid.NewString(), "other", 1)
	require.NoError(t, err)
	require.True(t, won)
	sharded := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool { return true }))
	sharded.minShardedLimit = 1
	_, err = sharded.Reserve(ctx, team, id, "retry", 1)
	require.ErrorAs(t, err, new(*sandboxtypes.LimitExceededError))

	got, err := legacy.WaitForStart(ctx, team, id)
	require.NoError(t, err)
	require.Equal(t, testResult, got)
}

func TestShardedReservations_AdmissionAtCapacity(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		limit int
	}{
		{name: "limit 100", limit: 100},
		{name: "limit 1600", limit: 1600},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			notifier := noopNotifier{}
			rs := NewReservationStorage(client, notifier, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
				return true
			}))
			rs.minShardedLimit = 0

			teamID := uuid.New()
			for i := range tc.limit {
				reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-seq-%d-%04d", tc.limit, i), testExecutionID, tc.limit)
				require.NoError(t, err, "must not reject below limit at %d/%d", i, tc.limit)
				require.True(t, reserved)
			}

			reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-seq-%d-over", tc.limit), testExecutionID, tc.limit)
			var limitErr *sandboxtypes.LimitExceededError
			require.ErrorAs(t, err, &limitErr)
			assert.False(t, reserved)
		})
	}

	t.Run("concurrent two-pod burst reaches cap and both pods reject after refresh", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		notifier := noopNotifier{}
		alwaysSharded := WithTeamSlotSharding(func(context.Context, uuid.UUID) bool { return true })
		podA := NewReservationStorage(client, notifier, alwaysSharded)
		podB := NewReservationStorage(client, notifier, alwaysSharded)

		teamID := uuid.New()
		const limit = defaultMinShardedTeamLimit
		const freeSlots = 200
		const attempts = 2*freeSlots + 60
		seedShardedIndex(t, client, teamID, limit-freeSlots, "sbx-burst-seed")

		var admitted atomic.Int64
		var eg errgroup.Group
		for i := range attempts {
			pod := podA
			if i%2 == 1 {
				pod = podB
			}
			eg.Go(func() error {
				reserved, err := pod.Reserve(ctx, teamID, fmt.Sprintf("sbx-burst-%04d", i), testExecutionID, limit)
				if err != nil {
					var limitErr *sandboxtypes.LimitExceededError
					if assert.ErrorAs(t, err, &limitErr) {
						return nil
					}

					return err
				}
				if reserved {
					admitted.Add(1)
				}

				return nil
			})
		}
		require.NoError(t, eg.Wait())

		assert.GreaterOrEqual(t, admitted.Load(), int64(freeSlots), "must not reject below limit")
		assert.LessOrEqual(t, admitted.Load(), int64(2*freeSlots), "each replica can spend the initial free slots once without releases")

		podA.teamCountCacheTTL = 0
		podB.teamCountCacheTTL = 0

		var limitErr *sandboxtypes.LimitExceededError
		reserved, err := podA.Reserve(ctx, teamID, "sbx-burst-after-a", testExecutionID, limit)
		require.ErrorAs(t, err, &limitErr)
		assert.False(t, reserved)

		reserved, err = podB.Reserve(ctx, teamID, "sbx-burst-after-b", testExecutionID, limit)
		require.ErrorAs(t, err, &limitErr)
		assert.False(t, reserved)
	})
}

type readerSCardHook struct {
	teamID       string
	armed        atomic.Bool
	scards       atomic.Int64
	buckets      atomic.Int64
	legacyChecks atomic.Int64
}

func (h *readerSCardHook) inspect(cmd redis.Cmder) {
	if !h.armed.Load() {
		return
	}
	if cmd.Name() == "evalsha" && cmd.Args()[1] == hasLegacySandboxScript.Hash() {
		h.legacyChecks.Add(1)
	}
	if cmd.Name() == "scard" {
		h.scards.Add(1)
	}
	for _, arg := range cmd.Args()[1:] {
		key, ok := arg.(string)
		if !ok {
			continue
		}
		for b := range teamindex.BucketCount {
			if strings.Contains(key, teamindex.BucketPrefix(h.teamID, b).String()) {
				h.buckets.Add(1)

				return
			}
		}
	}
}

func (h *readerSCardHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *readerSCardHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.inspect(cmd)

		return next(ctx, cmd)
	}
}

func (h *readerSCardHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			h.inspect(cmd)
		}

		return next(ctx, cmds)
	}
}
