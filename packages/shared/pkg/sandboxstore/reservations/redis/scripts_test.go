package redis

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// Freeze the pre-ownership Lua from 2e3657cf48. A new script with an empty
// execution ID still knows about owner keys, unlike the old binary.
var legacyReserveScript = goredis.NewScript(`
		-- Clean up stale pending entries (score < cutoff)
		redis.call('ZREMRANGEBYSCORE', KEYS[2], '-inf', ARGV[4])

		if redis.call('EXISTS', KEYS[4]) == 1 then
			return 4
		end

		-- Check if sandbox already exists in storage index
		if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then
			return 1
		end

		-- Check if sandbox is already pending (has a score in the zset)
		if redis.call('ZSCORE', KEYS[2], ARGV[1]) then
			return 2
		end

		-- Check limit (ARGV[2] < 0 means no limit)
		local limit = tonumber(ARGV[2])
		if limit >= 0 then
			local storageCount = redis.call('SCARD', KEYS[1])
			local pendingCount = redis.call('ZCARD', KEYS[2])
			if storageCount + pendingCount >= limit then
				return 3
			end
		end

		-- Delete stale result key from a previous failed attempt
		redis.call('DEL', KEYS[3])
		-- Reserve: add to pending zset with current timestamp as score
		redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
		return 0
	`)

var legacyFinishStartScript = goredis.NewScript(`
		redis.call('ZREM', KEYS[1], ARGV[1])
		redis.call('SET', KEYS[2], ARGV[2], 'EX', tonumber(ARGV[3]))
		return 1
	`)

func reserveLegacyStart(t *testing.T, client goredis.UniversalClient, teamID uuid.UUID, now time.Time) {
	t.Helper()

	team := teamID.String()
	keys := []string{
		getStorageIndexKey(team), getPendingSetKey(team),
		getResultKey(team, testSandboxID), getKillClaimKey(team, testSandboxID),
	}
	code, err := legacyReserveScript.Run(t.Context(), client, keys,
		testSandboxID, 1, now.Unix(), now.Add(-StaleTTL).Unix()).Int()
	require.NoError(t, err)
	require.Zero(t, code)
}

func TestReservation_LegacyHandoff(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store, client := setupTestReservationStorage(t)
	team := uuid.New()
	keys := []string{getPendingSetKey(team.String()), getResultKey(team.String(), testSandboxID)}
	reserveLegacyStart(t, client, team, time.Now())
	require.NoError(t, legacyFinishStartScript.Run(ctx, client, keys, testSandboxID, "old", 30).Err())
	got, err := store.WaitForStart(ctx, team, testSandboxID)
	require.NoError(t, err)
	require.Equal(t, "old", string(got))
	won, err := store.Reserve(ctx, team, testSandboxID, "", 1)
	require.NoError(t, err)
	require.True(t, won)
	require.ErrorIs(t, client.Get(ctx, keys[1]).Err(), goredis.Nil)
	require.ErrorIs(t, client.HGet(ctx, getPendingOwnersKey(team.String()), testSandboxID).Err(), goredis.Nil)
	require.NoError(t, store.FinishStart(ctx, team, testSandboxID, "", testResult))
	got, err = store.WaitForStart(ctx, team, testSandboxID)
	require.NoError(t, err)
	require.Equal(t, testResult, got)
}

func TestReservation_CompatibilityWriterReplacesTaggedStart(t *testing.T) {
	t.Parallel()
	for _, op := range []string{"finish", "release", "release after finish"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			s, _ := setupTestReservationStorage(t)
			team := uuid.New()
			if op == "release after finish" {
				won, err := s.Reserve(ctx, team, testSandboxID, testExecutionID, 1)
				require.NoError(t, err)
				require.True(t, won)
				require.NoError(t, s.FinishStart(ctx, team, testSandboxID, testExecutionID, testResult))
			} else {
				ageStart(t, s, team)
			}
			won, err := s.Reserve(ctx, team, testSandboxID, "", 1)
			require.NoError(t, err)
			require.True(t, won)
			if op == "release after finish" {
				require.NoError(t, s.FinishStart(ctx, team, testSandboxID, "", testResult))
			}
			if op == "finish" {
				require.NoError(t, s.FinishStart(ctx, team, testSandboxID, testExecutionID, []byte("old")))
			} else {
				require.NoError(t, s.Release(ctx, team, testSandboxID, testExecutionID))
			}
			if op != "release after finish" {
				_, claimed, err := s.ClaimKill(ctx, team, testSandboxID)
				require.NoError(t, err)
				require.False(t, claimed)
				require.NoError(t, s.FinishStart(ctx, team, testSandboxID, "", testResult))
			}
			got, err := s.WaitForStart(ctx, team, testSandboxID)
			require.NoError(t, err)
			require.Equal(t, testResult, got)
		})
	}
}

func TestReservation_IdleOwnerCanFinishUntilCollected(t *testing.T) {
	t.Parallel()
	s, c := setupTestReservationStorage(t)
	team := uuid.New()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ageStart(t, s, team)
	require.NoError(t, c.ZAdd(ctx, getPendingSetKey(team.String()), goredis.Z{Score: float64(time.Now().Add(-5 * time.Minute).Unix()), Member: testSandboxID}).Err())
	require.NoError(t, s.FinishStart(ctx, team, testSandboxID, testExecutionID, testResult))
	got, err := s.WaitForStart(ctx, team, testSandboxID)
	require.NoError(t, err)
	require.Equal(t, testResult, got)
}
