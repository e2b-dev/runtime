package redis

import (
	"context"
	"encoding/json"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
)

func TestTeamSharding_BucketSlotSpread(t *testing.T) {
	t.Parallel()

	teamA := uuid.NewString()
	teamB := uuid.NewString()
	const slotsPerBucket = 16384 / teamindex.BucketCount

	for i := range teamindex.BucketCount {
		keyA := teamindex.BucketPrefix(teamA, i).IndexKey()
		keyB := teamindex.BucketPrefix(teamB, i).IndexKey()
		assert.NotEqual(t, keyA, keyB)

		slot := redis_utils.HashSlot(keyA)
		assert.Equal(t, slot, redis_utils.HashSlot(keyB))
		assert.GreaterOrEqual(t, slot, uint16(i*slotsPerBucket))
		assert.LessOrEqual(t, slot, uint16((i+1)*slotsPerBucket-1))
	}

	cases := []struct {
		name         string
		numPrimaries int
		wantMin      int
		wantMax      int
	}{
		{name: "32 equal contiguous primaries", numPrimaries: 32, wantMin: 1, wantMax: 1},
		{name: "16 equal contiguous primaries", numPrimaries: 16, wantMin: 2, wantMax: 2},
		{name: "12 equal contiguous primaries", numPrimaries: 12, wantMin: 2, wantMax: 3},
		{name: "6 equal contiguous primaries", numPrimaries: 6, wantMin: 5, wantMax: 6},
		{name: "3 equal contiguous primaries", numPrimaries: 3, wantMin: 10, wantMax: 11},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			counts := make([]int, tc.numPrimaries)
			for i := range teamindex.BucketCount {
				key := teamindex.BucketPrefix(teamA, i).IndexKey()
				counts[primaryForSlot(redis_utils.HashSlot(key), tc.numPrimaries)]++
			}
			for p, c := range counts {
				assert.GreaterOrEqual(t, c, tc.wantMin, "primary %d got %d buckets", p, c)
				assert.LessOrEqual(t, c, tc.wantMax, "primary %d got %d buckets", p, c)
			}
		})
	}
}

func TestTeamSharding_RemoveExpiresPersistedLayout(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)

	storage, err := NewStorage(client, noop.NewMeterProvider())
	require.NoError(t, err)
	t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })

	teamID := uuid.New()
	now := time.Now()

	preRollout := makeIndexedSandbox(teamID, "sbx-pre-rollout", uuid.NewString(), now.Add(-2*healGracePeriod), now.Add(time.Hour))
	rawPre, err := json.Marshal(preRollout)
	require.NoError(t, err)
	require.NoError(t, client.Set(ctx, recordKey(preRollout.SandboxID), rawPre, 0).Err())
	require.NoError(t, client.SAdd(ctx, GetSandboxStorageTeamIndexKey(teamID.String()), preRollout.SandboxID).Err())

	layout, err := teamindex.PinLayout(ctx, client, RunScript, preRollout.SandboxID, true, 120)
	require.NoError(t, err)
	assert.Equal(t, teamindex.LayoutLegacy, layout)
	assert.Equal(t, time.Duration(-1), client.TTL(ctx, teamindex.LayoutKey(preRollout.SandboxID)).Val())

	require.NoError(t, storage.Remove(ctx, teamID, preRollout.SandboxID, ""))
	inLegacy, err := client.SIsMember(ctx, GetSandboxStorageTeamIndexKey(teamID.String()), preRollout.SandboxID).Result()
	require.NoError(t, err)
	assert.False(t, inLegacy)
	pinned, ok, err := teamindex.ReadLayout(ctx, client, preRollout.SandboxID)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, teamindex.LayoutLegacy, pinned)
	ttl := client.TTL(ctx, teamindex.LayoutKey(preRollout.SandboxID)).Val()
	assert.Greater(t, ttl, time.Duration(0))
	assert.LessOrEqual(t, ttl, time.Duration(slotModeTransientTTLSeconds)*time.Second)
}

func TestTeamSharding_NonShardedTeamTouchesOnlyLegacySlot(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)

	storage, err := NewStorage(client, noop.NewMeterProvider())
	require.NoError(t, err)
	t.Cleanup(func() { storage.Close(context.WithoutCancel(ctx)) })

	legacyTeam := uuid.New()
	now := time.Now()
	require.NoError(t, storage.Add(ctx, makeIndexedSandbox(legacyTeam, "sbx-legacy-only", uuid.NewString(), now, now.Add(time.Hour))))

	var recording atomic.Bool
	var scardCount atomic.Int64
	var touchedBucketKeys atomic.Int64
	isBucketKey := func(cmd redis.Cmder) bool {
		for _, arg := range cmd.Args()[1:] {
			key, ok := arg.(string)
			if !ok {
				continue
			}
			for b := range teamindex.BucketCount {
				if strings.HasSuffix(key, teamindex.BucketPrefix(legacyTeam.String(), b).IndexKey()) {
					return true
				}
			}
		}

		return false
	}
	client.AddHook(commandHook{
		single: func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
			if recording.Load() {
				if cmd.Name() == "scard" {
					scardCount.Add(1)
				}
				if isBucketKey(cmd) {
					touchedBucketKeys.Add(1)
				}
			}

			return next(ctx, cmd)
		},
		pipeline: func(ctx context.Context, cmds []redis.Cmder, next redis.ProcessPipelineHook) error {
			if recording.Load() {
				for _, cmd := range cmds {
					if cmd.Name() == "scard" {
						scardCount.Add(1)
					}
					if isBucketKey(cmd) {
						touchedBucketKeys.Add(1)
					}
				}
			}

			return next(ctx, cmds)
		},
	})

	recording.Store(true)
	scardCount.Store(0)
	items, err := storage.TeamItems(ctx, legacyTeam, nil)
	require.NoError(t, err)
	assert.Len(t, items, 1)
	assert.Equal(t, int64(1), scardCount.Load())
	assert.Zero(t, touchedBucketKeys.Load())

	scardCount.Store(0)
	counts, err := storage.TeamsWithSandboxCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), counts[legacyTeam])
	assert.Equal(t, int64(1), scardCount.Load())
	assert.Zero(t, touchedBucketKeys.Load())
	recording.Store(false)

	rolledBackTeam := uuid.New()
	rbSbx := makeIndexedSandbox(rolledBackTeam, "sbx-rb-sharded", uuid.NewString(), now, now.Add(time.Hour))
	require.NoError(t, client.Set(ctx, teamindex.ShardedUsedKey(rolledBackTeam.String()), "1", 0).Err())
	pinLayout, err := teamindex.PinLayout(ctx, client, RunScript, rbSbx.SandboxID, true, slotModeTransientTTLSeconds)
	require.NoError(t, err)
	require.Equal(t, teamindex.LayoutSharded, pinLayout)
	require.NoError(t, storage.Add(ctx, rbSbx))
	require.NoError(t, client.SRem(ctx, teamindex.LegacyPrefix(rolledBackTeam.String()).IndexKey(), rbSbx.SandboxID).Err())
	require.NoError(t, client.SAdd(ctx, teamindex.PrefixForLayout(rolledBackTeam.String(), rbSbx.SandboxID, pinLayout).IndexKey(), rbSbx.SandboxID).Err())

	rbItems, err := storage.TeamItems(ctx, rolledBackTeam, nil)
	require.NoError(t, err)
	assert.Len(t, rbItems, 1)

	counts, err = storage.TeamsWithSandboxCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), counts[rolledBackTeam])
}

func TestTeamSharding_HealAndRemoveBucketEntries(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	storage, _ := newMeteredTestStorage(t, client)
	team := uuid.New()
	registerTeam(t, client, team)
	require.NoError(t, client.Set(ctx, teamindex.ShardedUsedKey(team.String()), "1", 0).Err())
	now := time.Now()
	sbx := makeIndexedSandbox(team, "sbx-bucket", uuid.NewString(), now.Add(-2*healGracePeriod), now.Add(time.Hour))
	writeRecordWithMember(t, client, sbx)
	require.NoError(t, client.Set(ctx, teamindex.LayoutKey(sbx.SandboxID), string(teamindex.LayoutSharded), 0).Err())
	bucket := teamindex.PrefixForLayout(team.String(), sbx.SandboxID, teamindex.LayoutSharded).IndexKey()
	require.NoError(t, client.SAdd(ctx, bucket, sbx.SandboxID).Err())

	old := recordRef{TeamID: team.String(), SandboxID: "sbx-dangling"}
	oldBucket := teamindex.PrefixForLayout(old.TeamID, old.SandboxID, teamindex.LayoutSharded).IndexKey()
	require.NoError(t, client.SAdd(ctx, oldBucket, old.SandboxID).Err())
	storage.danglingSince = map[recordRef]time.Time{old: now.Add(-2 * healGracePeriod)}
	_, report := runSweep(t, storage)
	assert.Zero(t, report.Readded)
	assert.Equal(t, 1, report.Removed)
	counts, err := storage.TeamsWithSandboxCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(1), counts[team])

	require.NoError(t, storage.Remove(ctx, team, sbx.SandboxID, sbx.ExecutionID))
	counts, err = storage.TeamsWithSandboxCount(ctx)
	require.NoError(t, err)
	assert.Zero(t, counts[team])
	requireIndexed(t, client, bucket, sbx.SandboxID, false)
}
