package redis

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

func TestGlobalTeamsDebounce_EmitsOneZAddPerTeamWithinWindow(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	var zaddCount atomic.Int64
	storage, client := setupTestStorage(t)
	isGlobalTeamsZAdd := func(cmd redis.Cmder) bool {
		if cmd.Name() != "zadd" || len(cmd.Args()) <= 1 {
			return false
		}
		key, ok := cmd.Args()[1].(string)

		return ok && strings.HasSuffix(key, globalTeamsSet)
	}
	client.AddHook(commandHook{
		single: func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
			if isGlobalTeamsZAdd(cmd) {
				zaddCount.Add(1)
			}

			return next(ctx, cmd)
		},
		pipeline: func(ctx context.Context, cmds []redis.Cmder, next redis.ProcessPipelineHook) error {
			for _, cmd := range cmds {
				if isGlobalTeamsZAdd(cmd) {
					zaddCount.Add(1)
				}
			}

			return next(ctx, cmds)
		},
	})

	teamA := uuid.New()
	teamB := uuid.New()
	now := time.Now()

	for i := range 5 {
		sbx := makeIndexedSandbox(teamA, fmt.Sprintf("sbx-debounce-a-%d", i), uuid.NewString(), now, now.Add(time.Hour))
		require.NoError(t, storage.Add(ctx, sbx))
	}
	assert.Equal(t, int64(1), zaddCount.Load())

	sbxB := makeIndexedSandbox(teamB, "sbx-debounce-b-0", uuid.NewString(), now, now.Add(time.Hour))
	require.NoError(t, storage.Add(ctx, sbxB))
	assert.Equal(t, int64(2), zaddCount.Load())

	storage.teamIndexListed.Set(teamA.String(), struct{}{}, 20*time.Millisecond)
	time.Sleep(40 * time.Millisecond)

	sbxAAfter := makeIndexedSandbox(teamA, "sbx-debounce-a-after", uuid.NewString(), now, now.Add(time.Hour))
	require.NoError(t, storage.Add(ctx, sbxAAfter))
	assert.Equal(t, int64(3), zaddCount.Load())
}

func TestGlobalTeamsDebounce_DoesNotMarkOnWriteError(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	var zaddAttempts atomic.Int64
	storage, client := setupTestStorage(t)
	client.AddHook(commandHook{
		pipeline: func(ctx context.Context, cmds []redis.Cmder, next redis.ProcessPipelineHook) error {
			for _, cmd := range cmds {
				if cmd.Name() == "zadd" && len(cmd.Args()) > 1 {
					if key, ok := cmd.Args()[1].(string); ok && strings.HasSuffix(key, globalTeamsSet) {
						if zaddAttempts.Add(1) == 1 {
							return errors.New("global teams shard unavailable")
						}
					}
				}
			}

			return next(ctx, cmds)
		},
	})

	team := uuid.New()
	now := time.Now()

	sbx1 := makeIndexedSandbox(team, "sbx-debounce-err-1", uuid.NewString(), now, now.Add(time.Hour))
	require.NoError(t, storage.Add(ctx, sbx1))
	assert.Equal(t, int64(1), zaddAttempts.Load())
	assert.Nil(t, storage.teamIndexListed.Get(team.String()))

	sbx2 := makeIndexedSandbox(team, "sbx-debounce-err-2", uuid.NewString(), now, now.Add(time.Hour))
	require.NoError(t, storage.Add(ctx, sbx2))
	assert.Equal(t, int64(2), zaddAttempts.Load())
	assert.NotNil(t, storage.teamIndexListed.Get(team.String()))

	sbx3 := makeIndexedSandbox(team, "sbx-debounce-err-3", uuid.NewString(), now, now.Add(time.Hour))
	require.NoError(t, storage.Add(ctx, sbx3))
	assert.Equal(t, int64(2), zaddAttempts.Load())
}

func TestGlobalTeamsPrune_PreservesTeamRefreshedConcurrently(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	storage, client := setupTestStorage(t)

	activeTeam := uuid.New()
	staleTeam := uuid.New()
	now := time.Now()
	staleScore := float64(now.Add(-sandboxtypes.StaleCutoff - time.Minute).Unix())

	require.NoError(t, client.ZAdd(ctx, globalTeamsSet,
		redis.Z{Score: staleScore, Member: activeTeam.String()},
		redis.Z{Score: staleScore, Member: staleTeam.String()},
	).Err())

	var injected atomic.Bool
	var zaddCount atomic.Int64
	isGlobalTeamsZAdd := func(cmd redis.Cmder) bool {
		if cmd.Name() != "zadd" || len(cmd.Args()) <= 1 {
			return false
		}
		key, ok := cmd.Args()[1].(string)

		return ok && strings.HasSuffix(key, globalTeamsSet)
	}
	client.AddHook(commandHook{
		single: func(ctx context.Context, cmd redis.Cmder, next redis.ProcessHook) error {
			if isGlobalTeamsZAdd(cmd) {
				zaddCount.Add(1)
			}

			return next(ctx, cmd)
		},
		pipeline: func(ctx context.Context, cmds []redis.Cmder, next redis.ProcessPipelineHook) error {
			hasSCard := false
			for _, cmd := range cmds {
				if cmd.Name() == "scard" {
					hasSCard = true
				}
				if isGlobalTeamsZAdd(cmd) {
					zaddCount.Add(1)
				}
			}
			err := next(ctx, cmds)
			if err == nil && hasSCard && injected.CompareAndSwap(false, true) {
				sbx1 := makeIndexedSandbox(activeTeam, "sbx-prune-race-1", uuid.NewString(), now, now.Add(time.Hour))
				if addErr := storage.Add(ctx, sbx1); addErr != nil {
					return addErr
				}
			}

			return err
		},
	})

	_, err := storage.TeamsWithSandboxCount(ctx)
	require.NoError(t, err)
	require.True(t, injected.Load())
	assert.Equal(t, int64(1), zaddCount.Load())

	require.ErrorIs(t, client.ZScore(ctx, globalTeamsSet, staleTeam.String()).Err(), redis.Nil)
	_, err = client.ZScore(ctx, globalTeamsSet, activeTeam.String()).Result()
	require.NoError(t, err)

	sbx2 := makeIndexedSandbox(activeTeam, "sbx-prune-race-2", uuid.NewString(), now, now.Add(time.Hour))
	require.NoError(t, storage.Add(ctx, sbx2))
	assert.Equal(t, int64(1), zaddCount.Load())

	counts, err := storage.TeamsWithSandboxCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, int64(2), counts[activeTeam])
	assert.NotContains(t, counts, staleTeam)
}

func TestHealRestoresTeamListingWithoutAnotherStart(t *testing.T) {
	t.Parallel()

	for _, sharded := range []bool{false, true} {
		t.Run(fmt.Sprint(sharded), func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			client := redis_utils.SetupInstance(t)
			storage := newFlaggedTestStorage(t, client, sharded)
			team := uuid.New()
			now := time.Now()
			add := func() {
				sbx := makeIndexedSandbox(team, uuid.NewString(), uuid.NewString(), now, now.Add(time.Hour))
				require.NoError(t, storage.Add(ctx, sbx))
			}
			add()
			require.NoError(t, client.ZRem(ctx, globalTeamsSet, team.String()).Err())
			add()
			counts, err := storage.TeamsWithSandboxCount(ctx)
			require.NoError(t, err)
			require.Empty(t, counts)

			_, report := runSweep(t, storage)
			assert.False(t, report.Complete)
			counts, err = storage.TeamsWithSandboxCount(ctx)
			require.NoError(t, err)
			require.Equal(t, int64(2), counts[team])

			require.NoError(t, client.ZRem(ctx, globalTeamsSet, team.String()).Err())
			_, walk, err := storage.healExpirationIndex(ctx)
			require.NoError(t, err)
			fresh := float64(now.Add(time.Minute).Unix())
			require.NoError(t, client.ZAdd(ctx, globalTeamsSet, redis.Z{Score: fresh, Member: team.String()}).Err())
			_, err = storage.healIndexConsistency(ctx, walk)
			require.NoError(t, err)
			got, err := client.ZScore(ctx, globalTeamsSet, team.String()).Result()
			require.NoError(t, err)
			assert.InDelta(t, fresh, got, 0.5)
		})
	}
}
