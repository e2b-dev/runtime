package teamindex

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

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

func TestTeamPrefix_WireCompatibilityAndSameSlot(t *testing.T) {
	t.Parallel()

	teamID := "11111111-1111-1111-1111-111111111111"
	sandboxID := "sbx-wire-check"

	legacy := LegacyPrefix(teamID)
	assert.Equal(t, "sandbox:storage:{11111111-1111-1111-1111-111111111111}", legacy.String())
	assert.Equal(t, "sandbox:storage:{11111111-1111-1111-1111-111111111111}:index", legacy.IndexKey())
	assert.Equal(t, "sandbox:storage:{11111111-1111-1111-1111-111111111111}:reservations:pending", legacy.PendingKey())
	assert.Equal(t, "sandbox:storage:{11111111-1111-1111-1111-111111111111}:reservations:sbx-wire-check:result", legacy.ResultKey(sandboxID))
	assert.Equal(t, "sandbox:storage:{11111111-1111-1111-1111-111111111111}:reservations:sbx-wire-check:killed", legacy.KillClaimKey(sandboxID))
	assert.Equal(t, "sandbox:storage:{11111111-1111-1111-1111-111111111111}:reservations:sbx-wire-check:waiters", legacy.WaitersKey(sandboxID))
	assert.Equal(t, "sandbox:storage:{11111111-1111-1111-1111-111111111111}:reservations:sbx-wire-check:notify", ReservationRoutingKey(teamID, sandboxID))
	assert.Equal(t, "sandbox:storage:{11111111-1111-1111-1111-111111111111}:sharded_used", ShardedUsedKey(teamID))
	assert.Equal(t, "sandbox:storage:{sbx-wire-check}:slot_mode", LayoutKey(sandboxID))
	assert.Equal(t, "sandbox:storage:{sbx-wire-check}:record", RecordKey(sandboxID))
	assert.Equal(t, "legacy", string(LayoutLegacy))
	assert.Equal(t, "sharded", string(LayoutSharded))

	assert.Equal(t, legacy.PendingKey()+"-owners", legacy.PendingOwnersKey())
	assert.Equal(t, legacy.ResultKey(sandboxID)+"-owner", legacy.ResultOwnerKey(sandboxID))

	for _, layout := range []Layout{LayoutLegacy, LayoutSharded} {
		prefix := PrefixForLayout(teamID, sandboxID, layout)
		keys := []string{
			prefix.IndexKey(),
			prefix.PendingKey(),
			prefix.PendingOwnersKey(),
			prefix.ResultOwnerKey(sandboxID),
			prefix.ResultKey(sandboxID),
			prefix.KillClaimKey(sandboxID),
			prefix.WaitersKey(sandboxID),
		}
		assert.True(t, redis_utils.AllSameSlot(keys...), "layout %s keys must share one slot: %v", layout, keys)
	}
}

func TestTeamIndexBucketTagsV1_SlotSpread(t *testing.T) {
	t.Parallel()

	teamA := uuid.NewString()
	teamB := uuid.NewString()
	const slotsPerBucket = 16384 / BucketCount

	for b := range BucketCount {
		keyA := BucketPrefix(teamA, b).IndexKey()
		keyB := BucketPrefix(teamB, b).IndexKey()
		assert.NotEqual(t, keyA, keyB)

		slot := redis_utils.HashSlot(keyA)
		assert.Equal(t, slot, redis_utils.HashSlot(keyB))
		assert.GreaterOrEqual(t, slot, uint16(b*slotsPerBucket))
		assert.LessOrEqual(t, slot, uint16((b+1)*slotsPerBucket-1))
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
			for b := range BucketCount {
				slot := redis_utils.HashSlot(BucketPrefix(teamA, b).IndexKey())
				counts[primaryForSlot(slot, tc.numPrimaries)]++
			}
			for p, c := range counts {
				assert.GreaterOrEqual(t, c, tc.wantMin, "primary %d got %d buckets", p, c)
				assert.LessOrEqual(t, c, tc.wantMax, "primary %d got %d buckets", p, c)
			}
		})
	}
}

type scardCountHook struct {
	scards atomic.Int64
}

func (h *scardCountHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *scardCountHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "scard" {
			h.scards.Add(1)
		}

		return next(ctx, cmd)
	}
}

func (h *scardCountHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			if cmd.Name() == "scard" {
				h.scards.Add(1)
			}
		}

		return next(ctx, cmds)
	}
}

func TestDiscovery_UnmarkedTeamIssuesSingleSCard(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	hook := &scardCountHook{}
	client.AddHook(hook)

	teamID := uuid.NewString()
	require.NoError(t, client.SAdd(ctx, LegacyPrefix(teamID).IndexKey(), "sbx-1").Err())

	hook.scards.Store(0)
	keys, err := DiscoverActiveIndexKeys(ctx, client, teamID)
	require.NoError(t, err)
	assert.Equal(t, []string{LegacyPrefix(teamID).IndexKey()}, keys)
	assert.Equal(t, int64(1), hook.scards.Load())

	hook.scards.Store(0)
	counts, err := CountTeams(ctx, client, []string{teamID})
	require.NoError(t, err)
	assert.Equal(t, int64(1), counts[teamID])
	assert.Equal(t, int64(1), hook.scards.Load())

	require.NoError(t, client.Set(ctx, ShardedUsedKey(teamID), "1", 0).Err())
	shardedID := fmt.Sprintf("sbx-sharded-%s", teamID[:8])
	bucketKey := PrefixForLayout(teamID, shardedID, LayoutSharded).IndexKey()
	require.NoError(t, client.SAdd(ctx, bucketKey, shardedID).Err())

	hook.scards.Store(0)
	keys, err = DiscoverActiveIndexKeys(ctx, client, teamID)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{LegacyPrefix(teamID).IndexKey(), bucketKey}, keys)
	assert.Equal(t, int64(1+BucketCount), hook.scards.Load())

	hook.scards.Store(0)
	counts, err = CountTeams(ctx, client, []string{teamID})
	require.NoError(t, err)
	assert.Equal(t, int64(2), counts[teamID])
	assert.Equal(t, int64(1+BucketCount), hook.scards.Load())
}
