package redis

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

func TestShardedReservations_StalePendingIgnoredByCachedTotal(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	notifier := noopNotifier{}
	rs := NewReservationStorage(client, notifier, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	rs.minShardedLimit = 0

	teamID := uuid.New()
	staleScore := float64(time.Now().Add(-StaleTTL - 5*time.Second).Unix())
	for i := range 10 {
		sbxID := fmt.Sprintf("sbx-stale-%02d", i)
		require.NoError(t, client.ZAdd(ctx, teamindex.PrefixForLayout(teamID.String(), sbxID, teamindex.LayoutSharded).PendingKey(), redis.Z{
			Score:  staleScore,
			Member: sbxID,
		}).Err())
	}
	require.NoError(t, client.ZAdd(ctx, getPendingSetKey(teamID.String()), redis.Z{
		Score:  staleScore,
		Member: "sbx-stale-legacy",
	}).Err())

	reserved, err := rs.Reserve(ctx, teamID, "sbx-fresh-1", testExecutionID, 1)
	require.NoError(t, err)
	assert.True(t, reserved)
}

func TestShardedReservations_SinglePodParallelBurstAdmitsExactLimit(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))
	rs.minShardedLimit = 0

	teamID := uuid.New()
	const limit = 20
	const attempts = 200

	var admitted atomic.Int64
	var rejected atomic.Int64
	start := make(chan struct{})
	var eg errgroup.Group
	for i := range attempts {
		eg.Go(func() error {
			<-start
			reserved, err := rs.Reserve(ctx, teamID, fmt.Sprintf("sbx-exact-burst-%04d", i), testExecutionID, limit)
			if err != nil {
				if _, ok := errors.AsType[*sandboxtypes.LimitExceededError](err); ok {
					rejected.Add(1)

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
	close(start)
	require.NoError(t, eg.Wait())

	assert.Equal(t, int64(limit), admitted.Load())
	assert.Equal(t, int64(attempts-limit), rejected.Load())
}

func TestShardedReservations_CountReadFailureFailsClosed(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		sharded     bool
		markSharded bool
	}{
		{name: "sharded mode fails closed", sharded: true},
		{name: "marked legacy mode fails closed", sharded: false, markSharded: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			teamID := uuid.New()
			if tc.markSharded {
				require.NoError(t, client.Set(ctx, teamindex.ShardedUsedKey(teamID.String()), "1", 0).Err())
			}
			const id = "sbx-fail-closed"
			otherBucket := (teamindex.BucketForSandbox(id) + 1) % teamindex.BucketCount
			broken := teamindex.BucketPrefix(teamID.String(), otherBucket).IndexKey()
			require.NoError(t, client.Set(ctx, broken, "wrong-type", 0).Err())

			rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
				return tc.sharded
			}))
			reserved, err := rs.Reserve(ctx, teamID, id, testExecutionID, defaultMinShardedTeamLimit)
			require.ErrorContains(t, err, "failed to fetch team sandbox total")
			require.ErrorContains(t, err, "WRONGTYPE")
			require.False(t, reserved)

			require.NoError(t, client.Del(ctx, broken).Err())
			reserved, err = rs.Reserve(ctx, teamID, id, testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.True(t, reserved)
		})
	}
}

func TestShardedReservations_DoubleReleaseDoesNotUnderCount(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	teamID := uuid.New()
	const limit = 1600
	seedShardedIndex(t, client, teamID, limit-2, "sbx-dblrel-seed")

	reserved, err := rs.Reserve(ctx, teamID, "sbx-dblrel-0", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-dblrel-1", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	require.NoError(t, rs.Release(ctx, teamID, "sbx-dblrel-1", testExecutionID))
	require.NoError(t, rs.Release(ctx, teamID, "sbx-dblrel-1", testExecutionID))

	reserved, err = rs.Reserve(ctx, teamID, "sbx-dblrel-2", testExecutionID, limit)
	require.NoError(t, err)
	assert.True(t, reserved)

	reserved, err = rs.Reserve(ctx, teamID, "sbx-dblrel-3", testExecutionID, limit)
	var limitErr *sandboxtypes.LimitExceededError
	require.ErrorAs(t, err, &limitErr)
	assert.False(t, reserved)
}

func TestShardedReservations_FailedFinishStartAllowsImmediateRetryAtCap(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	rs := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
		return true
	}))

	teamID := uuid.New()
	const limit = 1600
	seedShardedIndex(t, client, teamID, limit-1, "sbx-retrycap-seed")

	reserved, err := rs.Reserve(ctx, teamID, "sbx-retrycap-0", testExecutionID, limit)
	require.NoError(t, err)
	require.True(t, reserved)

	require.NoError(t, rs.FinishStart(ctx, teamID, "sbx-retrycap-0", testExecutionID, []byte(`{"error":"failed"}`)))

	reserved, err = rs.Reserve(ctx, teamID, "sbx-retrycap-0", "retry", limit)
	require.NoError(t, err)
	assert.True(t, reserved)
}
