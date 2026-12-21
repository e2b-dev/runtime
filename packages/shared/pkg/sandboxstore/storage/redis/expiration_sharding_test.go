package redis

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

const testPersistedV1ExpirationFlagOffShardedKey = "sandbox:storage:global:expiration:v1:111011:members"

func newFlaggedTestStorage(t *testing.T, client redis.UniversalClient, sharded bool) *Storage {
	t.Helper()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.ValkeyShardedExpirationIndexFlag.Key()).ValueForAll(ldvalue.Bool(sharded)))

	ff, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, ff.Close(context.WithoutCancel(t.Context())))
	})

	storage, err := NewStorage(client, noop.NewMeterProvider(), WithFeatureFlags(ff))
	require.NoError(t, err)
	t.Cleanup(func() {
		storage.Close(context.WithoutCancel(t.Context()))
	})

	return storage
}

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

func TestExpirationSharding_BucketSlotDistribution(t *testing.T) {
	t.Parallel()

	const slotsPerBucket = 16384 / globalExpirationBuckets
	bucketSlots := make(map[uint16]struct{}, globalExpirationBuckets)
	bucketRanges := make(map[uint16]struct{}, globalExpirationBuckets)
	for _, key := range globalExpirationBucketKeys {
		slot := redis_utils.HashSlot(key)
		bucketSlots[slot] = struct{}{}
		bucketRanges[slot/slotsPerBucket] = struct{}{}
	}
	assert.Len(t, bucketSlots, globalExpirationBuckets)
	assert.Len(t, bucketRanges, globalExpirationBuckets)

	cases := []struct {
		name         string
		numPrimaries int
		wantMin      int
		wantMax      int
	}{
		{name: "64 equal contiguous primaries", numPrimaries: 64, wantMin: 1, wantMax: 1},
		{name: "32 equal contiguous primaries", numPrimaries: 32, wantMin: 2, wantMax: 2},
		{name: "16 equal contiguous primaries", numPrimaries: 16, wantMin: 4, wantMax: 4},
		{name: "12 equal contiguous primaries", numPrimaries: 12, wantMin: 5, wantMax: 6},
		{name: "6 equal contiguous primaries", numPrimaries: 6, wantMin: 10, wantMax: 11},
		{name: "3 equal contiguous primaries", numPrimaries: 3, wantMin: 21, wantMax: 22},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			counts := make([]int, tc.numPrimaries)
			for _, key := range globalExpirationBucketKeys {
				p := primaryForSlot(redis_utils.HashSlot(key), tc.numPrimaries)
				counts[p]++
			}
			for p, c := range counts {
				assert.GreaterOrEqual(t, c, tc.wantMin, "primary %d got %d buckets", p, c)
				assert.LessOrEqual(t, c, tc.wantMax, "primary %d got %d buckets", p, c)
			}
		})
	}

	seenKeys := make(map[string]struct{})
	seenSlots := make(map[uint16]struct{})
	for i := range 256 {
		key := ExpirationSetKey(fmt.Sprintf("sbx-slot-%04d", i))
		seenKeys[key] = struct{}{}
		seenSlots[redis_utils.HashSlot(key)] = struct{}{}
	}
	assert.GreaterOrEqual(t, len(seenKeys), 48)
	assert.Len(t, seenSlots, len(seenKeys))
}

func TestExpirationSharding_RolloutFlagControlsWriters(t *testing.T) {
	t.Parallel()

	t.Run("flag false writes legacy while readers and healer cover both", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		storage := newFlaggedTestStorage(t, client, false)
		teamID := uuid.New()
		past := time.Now().Add(-2 * time.Minute)

		legacySbx := makeIndexedSandbox(teamID, "sbx-flag-off-legacy", uuid.NewString(), past.Add(-time.Hour), past)
		require.NoError(t, storage.Add(ctx, legacySbx))

		legacyMember := sandboxExpirationMember(legacySbx)
		_, err := client.ZScore(ctx, globalExpirationSet, legacyMember).Result()
		require.NoError(t, err)
		require.ErrorIs(t, client.ZScore(ctx, ExpirationSetKey(legacySbx.SandboxID), legacyMember).Err(), redis.Nil)

		shardedSbx := makeIndexedSandbox(teamID, "sbx-flag-off-sharded", uuid.NewString(), past.Add(-time.Hour), past)
		persistedV1Key := testPersistedV1ExpirationFlagOffShardedKey
		shardedData, err := json.Marshal(shardedSbx)
		require.NoError(t, err)
		require.NoError(t, client.Set(ctx, recordKey(shardedSbx.SandboxID), shardedData, 0).Err())
		require.NoError(t, client.SAdd(ctx, GetSandboxStorageTeamIndexKey(teamID.String()), shardedSbx.SandboxID).Err())
		require.NoError(t, client.ZAdd(ctx, persistedV1Key, redis.Z{
			Score:  float64(shardedSbx.EndTime.UnixMilli()),
			Member: sandboxExpirationMember(shardedSbx),
		}).Err())

		healed, _, err := storage.healExpirationIndex(ctx)
		require.NoError(t, err)
		assert.Zero(t, healed)

		items, err := storage.ExpiredItems(ctx)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{legacySbx.SandboxID, shardedSbx.SandboxID}, sandboxIDsOf(items))

		require.NoError(t, storage.Remove(ctx, teamID, shardedSbx.SandboxID, shardedSbx.ExecutionID))
		require.ErrorIs(t, client.ZScore(ctx, persistedV1Key, sandboxExpirationMember(shardedSbx)).Err(), redis.Nil)
		requireMemberAbsent(t, client, sandboxExpirationMember(shardedSbx))
	})

	t.Run("flag true writes and restores sharded entries", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		storage := newFlaggedTestStorage(t, client, true)
		teamID := uuid.New()
		past := time.Now().Add(-2 * time.Minute)

		sbx := makeIndexedSandbox(teamID, "sbx-flag-on", uuid.NewString(), past.Add(-time.Hour), past)
		require.NoError(t, storage.Add(ctx, sbx))

		member := sandboxExpirationMember(sbx)
		_, err := client.ZScore(ctx, ExpirationSetKey(sbx.SandboxID), member).Result()
		require.NoError(t, err)
		require.ErrorIs(t, client.ZScore(ctx, globalExpirationSet, member).Err(), redis.Nil)

		cur, token, err := storage.BeginUpdate(ctx, teamID, sbx.SandboxID)
		require.NoError(t, err)
		newEnd := time.Now().Add(-time.Minute)
		cur.EndTime = newEnd
		_, err = storage.CommitUpdate(ctx, teamID, sbx.SandboxID, token, cur)
		require.NoError(t, err)

		score, err := client.ZScore(ctx, ExpirationSetKey(sbx.SandboxID), member).Result()
		require.NoError(t, err)
		assert.InDelta(t, float64(newEnd.UnixMilli()), score, 0.5)
		require.ErrorIs(t, client.ZScore(ctx, globalExpirationSet, member).Err(), redis.Nil)

		transition, already, err := storage.BeginRemoving(ctx, teamID, sbx.SandboxID, sandboxtypes.RemoveOpts{
			Action:   sandboxtypes.StateActionPause,
			Eviction: true,
		})
		require.NoError(t, err)
		require.False(t, already)

		restored, err := storage.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: 30 * time.Second})
		require.NoError(t, err)
		require.NoError(t, storage.FinishTransition(ctx, teamID, sbx.SandboxID, transition.ID, sandboxtypes.StateActionPause, sandboxtypes.TransitionOutcome{Restored: true}))

		score, err = client.ZScore(ctx, ExpirationSetKey(sbx.SandboxID), member).Result()
		require.NoError(t, err)
		assert.InDelta(t, float64(restored.RefusedUntil.UnixMilli()), score, 0.5)
		require.ErrorIs(t, client.ZScore(ctx, globalExpirationSet, member).Err(), redis.Nil)
	})
}

func TestExpirationSharding_RestoreAcrossFlagChange(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name           string
		shardedAtStart bool
	}{
		{name: "rollout", shardedAtStart: false},
		{name: "rollback", shardedAtStart: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			before := newFlaggedTestStorage(t, client, tc.shardedAtStart)
			after := newFlaggedTestStorage(t, client, !tc.shardedAtStart)
			now := time.Now()
			sbx := makeIndexedSandbox(uuid.New(), "sbx-retry-"+tc.name, uuid.NewString(), now.Add(-time.Hour), now.Add(-time.Minute))
			require.NoError(t, before.Add(ctx, sbx))

			transition, already, err := after.BeginRemoving(ctx, sbx.TeamID, sbx.SandboxID, sandboxtypes.RemoveOpts{
				Action:   sandboxtypes.StateActionPause,
				Eviction: true,
			})
			require.NoError(t, err)
			require.False(t, already)

			restored, err := after.RestoreRunning(ctx, transition, sandboxtypes.RestoreOpts{RetryAfter: 30 * time.Second})
			require.NoError(t, err)
			require.NoError(t, after.FinishTransition(ctx, sbx.TeamID, sbx.SandboxID, transition.ID, sandboxtypes.StateActionPause, sandboxtypes.TransitionOutcome{Restored: true}))

			member := sandboxExpirationMember(sbx)
			for _, key := range []string{globalExpirationSet, ExpirationSetKey(sbx.SandboxID)} {
				score, err := client.ZScore(ctx, key, member).Result()
				require.NoError(t, err)
				assert.InDelta(t, float64(restored.RefusedUntil.UnixMilli()), score, 0.5, key)
			}
			due, err := after.ExpiredItems(ctx)
			require.NoError(t, err)
			assert.Empty(t, sandboxIDsOf(due))

			require.NoError(t, after.Remove(ctx, sbx.TeamID, sbx.SandboxID, sbx.ExecutionID))
			requireMemberAbsent(t, client, member)
		})
	}
}

func TestExpirationSharding_PartialBucketFailureTolerance(t *testing.T) {
	t.Parallel()

	for _, phase := range []string{"zcount", "zrangebyscore"} {
		t.Run("ExpiredItems skips a failed bucket and returns healthy ones/"+phase, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			storage := newFlaggedTestStorage(t, client, true)

			teamID := uuid.New()
			past := time.Now().Add(-2 * time.Minute)
			sbxA := makeIndexedSandbox(teamID, "sbx-healthy-a", uuid.NewString(), past.Add(-time.Hour), past)
			sbxB := makeIndexedSandbox(teamID, "sbx-failed-b", uuid.NewString(), past.Add(-time.Hour), past)
			for i := 0; ExpirationSetKey(sbxA.SandboxID) == ExpirationSetKey(sbxB.SandboxID); i++ {
				sbxB.SandboxID = fmt.Sprintf("sbx-failed-b-%d", i)
			}

			require.NoError(t, storage.Add(ctx, sbxA))
			require.NoError(t, storage.Add(ctx, sbxB))

			failedBucket := ExpirationSetKey(sbxB.SandboxID)
			var corrupted atomic.Bool
			client.AddHook(commandHook{
				pipeline: func(ctx context.Context, cmds []redis.Cmder, next redis.ProcessPipelineHook) error {
					for _, cmd := range cmds {
						if cmd.Name() == phase && len(cmd.Args()) > 1 {
							if key, ok := cmd.Args()[1].(string); ok && strings.HasSuffix(key, failedBucket) {
								if corrupted.CompareAndSwap(false, true) {
									if err := client.Set(ctx, failedBucket, "not-a-zset", 0).Err(); err != nil {
										return err
									}
								}

								break
							}
						}
					}

					return next(ctx, cmds)
				},
			})

			items, err := storage.ExpiredItems(ctx)
			require.NoError(t, err)
			assert.True(t, corrupted.Load())
			assert.Equal(t, []string{sbxA.SandboxID}, sandboxIDsOf(items))
		})

		t.Run("ExpiredItems returns error when legacy key fails and buckets are empty/"+phase, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			storage := newFlaggedTestStorage(t, client, false)

			teamID := uuid.New()
			past := time.Now().Add(-2 * time.Minute)
			sbx := makeIndexedSandbox(teamID, "sbx-legacy-down", uuid.NewString(), past.Add(-time.Hour), past)
			require.NoError(t, storage.Add(ctx, sbx))

			var corrupted atomic.Bool
			client.AddHook(commandHook{
				pipeline: func(ctx context.Context, cmds []redis.Cmder, next redis.ProcessPipelineHook) error {
					for _, cmd := range cmds {
						if cmd.Name() == phase && len(cmd.Args()) > 1 {
							if key, ok := cmd.Args()[1].(string); ok && strings.HasSuffix(key, globalExpirationSet) {
								if corrupted.CompareAndSwap(false, true) {
									if err := client.Set(ctx, globalExpirationSet, "not-a-zset", 0).Err(); err != nil {
										return err
									}
								}

								break
							}
						}
					}

					return next(ctx, cmds)
				},
			})

			items, err := storage.ExpiredItems(ctx)
			require.ErrorContains(t, err, "WRONGTYPE")
			assert.True(t, corrupted.Load())
			assert.Empty(t, items)
		})
	}

	t.Run("healSandboxBatch skips a failed bucket without false healing", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		client := redis_utils.SetupInstance(t)
		storage := newFlaggedTestStorage(t, client, true)

		teamID := uuid.New()
		past := time.Now().Add(-2 * time.Minute)
		sbxMissing := makeIndexedSandbox(teamID, "sbx-heal-missing", uuid.NewString(), past.Add(-time.Hour), time.Now().Add(time.Hour))
		sbxIndexed := makeIndexedSandbox(teamID, "sbx-heal-indexed", uuid.NewString(), past.Add(-time.Hour), time.Now().Add(time.Hour))
		for i := 0; ExpirationSetKey(sbxMissing.SandboxID) == ExpirationSetKey(sbxIndexed.SandboxID); i++ {
			sbxIndexed.SandboxID = fmt.Sprintf("sbx-heal-indexed-%d", i)
		}

		require.NoError(t, storage.Add(ctx, sbxMissing))
		require.NoError(t, storage.Add(ctx, sbxIndexed))
		require.NoError(t, client.ZRem(ctx, ExpirationSetKey(sbxMissing.SandboxID), sandboxExpirationMember(sbxMissing)).Err())

		failedBucket := ExpirationSetKey(sbxIndexed.SandboxID)
		require.NoError(t, client.Set(ctx, failedBucket, "not-a-zset", 0).Err())
		_, err := storage.healSandboxBatch(ctx, []sandboxtypes.Sandbox{sbxIndexed})
		require.ErrorContains(t, err, "WRONGTYPE")

		healed, err := storage.healSandboxBatch(ctx, []sandboxtypes.Sandbox{sbxMissing, sbxIndexed})
		require.NoError(t, err)
		assert.Equal(t, 1, healed)

		_, err = client.ZScore(ctx, ExpirationSetKey(sbxMissing.SandboxID), sandboxExpirationMember(sbxMissing)).Result()
		require.NoError(t, err)
	})
}

func TestExpirationSharding_RotationDrainsShardedBucketPastFullLegacyBacklog(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	storage := newFlaggedTestStorage(t, client, true)

	teamID := uuid.NewString()
	now := time.Now()
	dueScore := float64(now.Add(-time.Minute).UnixMilli())

	legacyMembers := make([]redis.Z, expiredItemsBatchSize+10)
	for i := range legacyMembers {
		legacyMembers[i] = redis.Z{
			Score:  dueScore,
			Member: expirationMember(teamID, fmt.Sprintf("sbx-legacy-backlog-%03d", i), uuid.NewString()),
		}
	}
	require.NoError(t, client.ZAdd(ctx, globalExpirationSet, legacyMembers...).Err())

	shardedID := "sbx-sharded-due"
	shardedMember := expirationMember(teamID, shardedID, uuid.NewString())
	require.NoError(t, client.ZAdd(ctx, ExpirationSetKey(shardedID), redis.Z{
		Score:  dueScore,
		Member: shardedMember,
	}).Err())

	sawSharded := false
	for range allExpirationSetKeys {
		entries, err := storage.readExpiredIndexEntries(ctx, now)
		require.NoError(t, err)
		assert.LessOrEqual(t, len(entries), expiredItemsBatchSize)
		for _, entry := range entries {
			if entry.member == shardedMember {
				sawSharded = true
			}
		}
	}
	assert.True(t, sawSharded)
}

func TestExpirationSharding_PipelinedSweepBoundsRoundTrips(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	storage := newFlaggedTestStorage(t, client, true)

	var armed atomic.Bool
	var singleCalls atomic.Int64
	var pipelineCalls atomic.Int64
	var zrangeCmds atomic.Int64
	client.AddHook(commandHook{
		single: func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
			if armed.Load() && (cmd.Name() == "zcount" || cmd.Name() == "zrangebyscore") {
				singleCalls.Add(1)
			}

			return next(ctx, cmd)
		},
		pipeline: func(ctx context.Context, cmds []redis.Cmder, next redis.ProcessPipelineHook) error {
			if armed.Load() {
				hasSweepCmd := false
				for _, cmd := range cmds {
					switch cmd.Name() {
					case "zcount":
						hasSweepCmd = true
					case "zrangebyscore":
						hasSweepCmd = true
						zrangeCmds.Add(1)
					}
				}
				if hasSweepCmd {
					pipelineCalls.Add(1)
				}
			}

			return next(ctx, cmds)
		},
	})

	now := time.Now()
	armed.Store(true)
	entries, err := storage.readExpiredIndexEntries(ctx, now)
	require.NoError(t, err)
	assert.Empty(t, entries)
	assert.Zero(t, singleCalls.Load())
	assert.Equal(t, int64(1), pipelineCalls.Load())
	assert.Zero(t, zrangeCmds.Load())

	armed.Store(false)
	sbxID := "sbx-sparse-due"
	member := expirationMember(uuid.NewString(), sbxID, uuid.NewString())
	require.NoError(t, client.ZAdd(ctx, ExpirationSetKey(sbxID), redis.Z{
		Score:  float64(now.Add(-time.Minute).UnixMilli()),
		Member: member,
	}).Err())

	singleCalls.Store(0)
	pipelineCalls.Store(0)
	zrangeCmds.Store(0)
	armed.Store(true)

	entries, err = storage.readExpiredIndexEntries(ctx, now)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, member, entries[0].member)
	assert.Zero(t, singleCalls.Load())
	assert.Equal(t, int64(2), pipelineCalls.Load())
	assert.Equal(t, int64(1), zrangeCmds.Load())
}

func TestExpirationReadersCoverEachBucketOnce(t *testing.T) {
	t.Parallel()

	for _, count := range []int{1, 2, 3, 6, 12, globalExpirationBuckets} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			t.Parallel()

			for second := range count {
				seen := make(map[string]int)
				for index := range count {
					var s Storage
					WithExpirationReader(func(context.Context) (int, int) { return index, count })(&s)
					keys, _ := s.expirationSweepKeys(t.Context(), time.Unix(int64(second), 0))
					require.Contains(t, keys, globalExpirationSet)
					require.LessOrEqual(t, len(keys)-1, (globalExpirationBuckets+count-1)/count)
					for _, key := range keys {
						seen[key]++
					}
				}
				for _, key := range globalExpirationBucketKeys {
					require.Equal(t, 1, seen[key], key)
				}
			}
		})
	}
}

func TestExpirationReaderSurvivesStalledPeersWithFullBatches(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	now := time.Unix(600, 0)
	members := make([]redis.Z, expiredItemsBatchSize)
	for i := range members {
		members[i] = redis.Z{Score: 1, Member: fmt.Sprint(i)}
	}
	pipe := client.Pipeline()
	for _, key := range allExpirationSetKeys {
		pipe.ZAdd(ctx, key, members...)
	}
	_, err := pipe.Exec(ctx)
	require.NoError(t, err)

	for _, interval := range []time.Duration{50 * time.Millisecond, 100 * time.Millisecond} {
		t.Run(interval.String(), func(t *testing.T) {
			t.Parallel()

			const count = 6
			storage := newFlaggedTestStorage(t, client, true)
			WithExpirationReader(func(context.Context) (int, int) { return 0, count })(storage)

			seen := map[string]bool{}
			// A slow reader can miss every other 50 ms tick.
			// At ten polls per second a global cursor advances 60 places between
			// visits to a group of 12 keys, starving the same two keys every time.
			end := now.Add(2 * count * time.Second)
			for at := now; at.Before(end); at = at.Add(interval) {
				entries, err := storage.readExpiredIndexEntries(t.Context(), at)
				require.NoError(t, err)
				require.Len(t, entries, expiredItemsBatchSize)
				seen[entries[0].key] = true
			}
			assert.Len(t, seen, len(allExpirationSetKeys))
		})
	}
}

func TestExpirationSharding_HealCountsOnlyInsertedMembers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	c := redis_utils.SetupInstance(t)
	s := newFlaggedTestStorage(t, c, true)
	now := time.Now()
	sbx := makeIndexedSandbox(uuid.New(), "heal-race", uuid.NewString(), now.Add(-time.Hour), now)
	key := ExpirationSetKey(sbx.SandboxID)
	updated := redis.Z{Member: sandboxExpirationMember(sbx), Score: float64(now.Add(time.Hour).UnixMilli())}
	var writes atomic.Int64
	c.AddHook(commandHook{pipeline: func(ctx context.Context, cmds []redis.Cmder, next redis.ProcessPipelineHook) error {
		if len(cmds) > 0 && cmds[0].Name() == "zadd" {
			writes.Add(1)
			if err := c.ZAdd(ctx, key, updated).Err(); err != nil {
				return err
			}
		}

		return next(ctx, cmds)
	}})
	n, err := s.healSandboxBatch(ctx, []sandboxtypes.Sandbox{sbx})
	require.NoError(t, err)
	assert.Equal(t, int64(1), writes.Load())
	assert.Zero(t, n)
	got, err := c.ZScore(ctx, key, sandboxExpirationMember(sbx)).Result()
	require.NoError(t, err)
	assert.InDelta(t, updated.Score, got, 0.5)
}

func TestExpirationSharding_DeadlineAcrossFlagChange(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name           string
		shardedAtStart bool
	}{
		{"rollout", false},
		{"rollback", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			before := newFlaggedTestStorage(t, client, tc.shardedAtStart)
			after := newFlaggedTestStorage(t, client, !tc.shardedAtStart)
			now := time.Now()
			sbx := makeIndexedSandbox(uuid.New(), "deadline", uuid.NewString(), now.Add(-time.Hour), now.Add(-time.Minute))
			require.NoError(t, before.Add(ctx, sbx))

			update := func(deadline time.Time) {
				t.Helper()

				cur, token, err := after.BeginUpdate(ctx, sbx.TeamID, sbx.SandboxID)
				require.NoError(t, err)
				cur.EndTime = deadline
				_, err = after.CommitUpdate(ctx, sbx.TeamID, sbx.SandboxID, token, cur)
				require.NoError(t, err)
			}

			update(now.Add(time.Hour))
			due, err := before.ExpiredItems(ctx)
			require.NoError(t, err)
			require.Empty(t, due)

			update(now.Add(-time.Second))
			due, err = before.ExpiredItems(ctx)
			require.NoError(t, err)
			require.Len(t, due, 1)
			require.Equal(t, sbx.ExecutionID, due[0].ExecutionID)

			require.NoError(t, after.Remove(ctx, sbx.TeamID, sbx.SandboxID, sbx.ExecutionID))
			requireMemberAbsent(t, client, sandboxExpirationMember(sbx))
		})
	}
}
