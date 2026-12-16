package redis

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jellydator/ttlcache/v3"
	"github.com/stretchr/testify/require"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
)

func TestShardedReservations_RestoreLostMarker(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		enabled bool
	}{
		{name: "still enabled", enabled: true},
		{name: "after rollback", enabled: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			team := uuid.New()
			key := teamindex.ShardedUsedKey(team.String())
			enabled := true
			store := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool {
				return enabled
			}))
			won, err := store.Reserve(ctx, team, "pending", testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.True(t, won)

			// Simulate recovery of the team slot without losing the pending bucket.
			require.NoError(t, client.Del(ctx, key).Err())
			cached := store.teamShardedMarked.Get(team.String()).Value()
			cached.checkedAt = time.Now().Add(-teamMarkerRefreshInterval)
			store.teamShardedMarked.Set(team.String(), cached, ttlcache.DefaultTTL)
			enabled = tc.enabled
			won, err = store.Reserve(ctx, team, "next", testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.True(t, won)

			peer := NewReservationStorage(client, noopNotifier{})
			won, err = peer.Reserve(ctx, team, "pending", "retry", defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.False(t, won, "a new replica must join the existing sharded start")
			ttl, err := client.TTL(ctx, key).Result()
			require.NoError(t, err)
			require.Equal(t, time.Duration(-1), ttl)
		})
	}
}

func TestShardedReservations_LostMarkerKeepsOneOwner(t *testing.T) {
	t.Parallel()

	for _, first := range []teamindex.Layout{teamindex.LayoutSharded, teamindex.LayoutLegacy} {
		t.Run(string(first), func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			team := uuid.New()
			marker := teamindex.ShardedUsedKey(team.String())
			warm := NewReservationStorage(client, noopNotifier{}, WithTeamSlotSharding(func(context.Context, uuid.UUID) bool { return true }))
			cold := NewReservationStorage(client, noopNotifier{})
			warm.teamCountCacheTTL = time.Hour

			// The warm replica is past the transition and sees no legacy starts.
			require.NoError(t, client.Set(ctx, marker, time.Now().Add(-time.Hour).UnixMilli(), 0).Err())
			won, err := warm.Reserve(ctx, team, "warmup", testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.True(t, won)

			id := uuid.NewString()
			owner, peer := warm, cold
			if first == teamindex.LayoutLegacy {
				// A cold replica starts after marker loss. A read alone cannot
				// tell the warm replica to stay on the legacy slot.
				require.NoError(t, client.Del(ctx, marker).Err())
				owner, peer = cold, warm
			}
			won, err = owner.Reserve(ctx, team, id, testExecutionID, defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.True(t, won)
			if first == teamindex.LayoutSharded {
				require.NoError(t, client.Del(ctx, marker).Err())
			}

			won, err = peer.Reserve(ctx, team, id, "retry", defaultMinShardedTeamLimit)
			require.NoError(t, err)
			require.False(t, won, "a retry must join the existing start")
			if first == teamindex.LayoutSharded {
				require.Equal(t, int64(1), client.Exists(ctx, marker).Val())
			}
			require.NoError(t, owner.FinishStart(ctx, team, id, testExecutionID, testResult))
			got, err := peer.WaitForStart(ctx, team, id)
			require.NoError(t, err)
			require.Equal(t, testResult, got)
		})
	}
}
