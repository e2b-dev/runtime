package redis

import (
	"fmt"

	"github.com/redis/go-redis/v9"
)

const (
	// Reserve result codes
	reserveResultReserved         = 0
	reserveResultAlreadyInStorage = 1
	reserveResultAlreadyPending   = 2
	reserveResultLimitExceeded    = 3
	reserveResultKilled           = 4
	reserveResultShardedUsed      = 5

	// ClaimKill result codes
	claimKillResultClaimed  = 0
	claimKillResultInFlight = 1
)

// The score uses the reserving process's clock. An independent Redis TTL
// can lose the owner before the reservation goes stale. Keep the score and
// owner together for one result window after that cutoff. This lets the
// owner publish a late result, but never blocks a new start or a kill.
// Bound the work per call; neither check counts the expired entries.
const pendingStarts = `
	local function isPending(cutoff, resultTTL)
		local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', cutoff - resultTTL, 'LIMIT', 0, 256)
		if #expired > 0 then
			redis.call('ZREM', KEYS[2], unpack(expired))
			redis.call('HDEL', KEYS[3], unpack(expired))
		end
		local score = redis.call('ZSCORE', KEYS[2], ARGV[1])
		return score and tonumber(score) > tonumber(cutoff)
	end
`

var (
	// reserveScript atomically checks limits and reserves a sandbox for creation.
	// The pending set is a ZSET where score = Unix timestamp of reservation.
	// Only entries newer than the inclusive stale cutoff count against the limit.
	//
	// KEYS[1] = storage index key (sandbox:storage:{teamID}:index)
	// KEYS[2] = pending zset key (sandbox:storage:{teamID}:reservations:pending)
	// KEYS[3] = pending owners hash
	// KEYS[4] = kill-claim key (sandbox:storage:{teamID}:reservations:sandboxID:killed)
	// KEYS[5] = result key
	// KEYS[6] = result owner key
	// KEYS[7] = optional sharded_used marker ({teamID} slot); when present and set
	//           in Redis, the script aborts with reserveResultShardedUsed without
	//           modifying pending so the caller checks aggregate counts.
	// ARGV[1] = sandboxID
	// ARGV[2] = limit (-1 means no limit)
	// ARGV[3] = current Unix timestamp in seconds
	// ARGV[4] = stale cutoff Unix timestamp (now - StaleTTL)
	// ARGV[5] = execution ID
	// ARGV[6] = result TTL in seconds
	//
	// Returns:
	//   0 = RESERVED (sandbox added to pending zset)
	//   1 = ALREADY_IN_STORAGE (sandbox exists in storage index)
	//   2 = ALREADY_PENDING (sandbox already in pending zset)
	//   3 = LIMIT_EXCEEDED (total count >= limit)
	//   4 = KILLED (a delete claimed this sandbox ID)
	//   5 = SHARDED_USED (team has been marked sharded_used; check aggregate counts)
	reserveScript = redis.NewScript(fmt.Sprintf(pendingStarts+`
		if KEYS[7] and redis.call('EXISTS', KEYS[7]) == 1 then
			return %d
		end

		local pending = isPending(ARGV[4], ARGV[6])

		if redis.call('EXISTS', KEYS[4]) == 1 then
			return %d
		end

		-- Check if sandbox already exists in storage index
		if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then
			return %d
		end

		-- A stale score is not an active reservation.
		if pending then
			return %d
		end

		-- Check limit (ARGV[2] < 0 means no limit)
		local limit = tonumber(ARGV[2])
		if limit >= 0 then
			local storageCount = redis.call('SCARD', KEYS[1])
			local pendingCount = redis.call('ZCOUNT', KEYS[2], '(' .. ARGV[4], '+inf')
			if storageCount + pendingCount >= limit then
				return %d
			end
		end

		-- Delete stale result key from a previous failed attempt
		redis.call('DEL', KEYS[5], KEYS[6])
		-- Only the winner owns the start. A joiner must not change the owner.
		if ARGV[5] == '' then
			-- A legacy writer may complete this start without clearing a hash.
			redis.call('HDEL', KEYS[3], ARGV[1])
		else
			redis.call('HSET', KEYS[3], ARGV[1], ARGV[5])
		end
		redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
		return %d
	`, reserveResultShardedUsed, reserveResultKilled, reserveResultAlreadyInStorage, reserveResultAlreadyPending, reserveResultLimitExceeded, reserveResultReserved))

	// ensureShardedUsedScript atomically records the first sharded flip timestamp
	// on the team's {teamID}-slot marker and returns the stored value.
	// KEYS[1] = sharded_used marker key
	// ARGV[1] = current Unix timestamp in milliseconds
	ensureShardedUsedScript = redis.NewScript(`
		local cur = redis.call('GET', KEYS[1])
		local curNum = cur and tonumber(cur)
		if curNum and curNum >= 1000000000000 then
			return cur
		end
		redis.call('SET', KEYS[1], ARGV[1])
		return ARGV[1]
	`)

	// Stay on the legacy slot while it holds a start, kill claim or result.
	// Pinning a retry elsewhere would hide the result even if admission fails.
	// KEYS[1] = legacy storage index key
	// KEYS[2] = legacy pending zset key
	// KEYS[3] = legacy kill-claim key
	// KEYS[4] = legacy result key
	// ARGV[1] = sandboxID
	// ARGV[2] = stale cutoff Unix timestamp
	hasLegacySandboxScript = redis.NewScript(`
		if redis.call('EXISTS', KEYS[3], KEYS[4]) > 0 then
			return 1
		end
		if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then
			return 1
		end
		local score = redis.call('ZSCORE', KEYS[2], ARGV[1])
		if score and tonumber(score) > tonumber(ARGV[2]) then
			return 1
		end
		return 0
	`)

	// claimKillScript lets a delete of a paused sandbox win against resumes.
	// A resume holds its reservation until it has published the sandbox, so a
	// pending entry or an index entry means the delete must back off. Otherwise
	// it adds its claim ID to a set that reserveScript refuses while non-empty.
	// The set lets overlapping deletes each release only their own claim.
	//
	// A successful claim cancels a stale start, including any late result.
	//
	// KEYS[1] = storage index key
	// KEYS[2] = pending zset key
	// KEYS[3] = pending owners hash
	// KEYS[4] = kill-claim set key
	// ARGV[1] = sandboxID
	// ARGV[2] = claim TTL in seconds
	// ARGV[3] = stale cutoff Unix timestamp (now - StaleTTL)
	// ARGV[4] = claim ID
	// ARGV[5] = result TTL in seconds
	//
	// Returns:
	//   0 = CLAIMED (safe to delete the snapshot)
	//   1 = IN_FLIGHT (a resume is pending or the sandbox is running)
	claimKillScript = redis.NewScript(fmt.Sprintf(pendingStarts+`
		local pending = isPending(ARGV[3], ARGV[5])

		if redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then
			return %d
		end
		if pending then
			return %d
		end
		redis.call('ZREM', KEYS[2], ARGV[1])
		redis.call('HDEL', KEYS[3], ARGV[1])
		redis.call('SADD', KEYS[4], ARGV[4])
		redis.call('EXPIRE', KEYS[4], tonumber(ARGV[2]))
		return %d
	`, claimKillResultInFlight, claimKillResultInFlight, claimKillResultClaimed))

	// The team index can lose an execution before its Release runs. A new
	// start can already own the same sandbox ID, even in the same second.
	// Compare the owner in the script that changes pending and result.
	// KEYS: pending zset, pending owners, result, result owner, waiter.
	// ARGV: sandbox ID, result, TTL, execution ID.
	// Replies: 0 not owner/not pending, 1 finished with no waiters, 2 finished with waiters.
	finishStartScript = redis.NewScript(`
		local owner = redis.call('HGET', KEYS[2], ARGV[1])
		if (owner or '') ~= ARGV[4] then
			return 0
		end
		-- A cancelled or completed start cannot publish again.
		if redis.call('ZREM', KEYS[1], ARGV[1]) == 0 then
			return 0
		end
		redis.call('HDEL', KEYS[2], ARGV[1])
		redis.call('SET', KEYS[3], ARGV[2], 'EX', ARGV[3])
		redis.call('SET', KEYS[4], ARGV[4], 'EX', ARGV[3])
		if redis.call('DEL', KEYS[5]) > 0 then
			return 2
		end
		return 1
	`)

	// Release also protects the result of an already completed successor.
	// KEYS: pending zset, pending owners, result, result owner, waiter.
	// ARGV: sandbox ID, execution ID.
	// Replies: 0 not owner, 1 released with no waiters, 2 released with waiters.
	releaseScript = redis.NewScript(`
		-- An old Reserve deletes the result but not its owner key. Never
		-- use that key to authorize a release of a pending start.
		local owner
		if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
			owner = redis.call('HGET', KEYS[2], ARGV[1])
		else
			owner = redis.call('GET', KEYS[4])
		end
		if (owner or '') ~= ARGV[2] then
			return 0
		end
		redis.call('ZREM', KEYS[1], ARGV[1])
		redis.call('HDEL', KEYS[2], ARGV[1])
		redis.call('DEL', KEYS[3], KEYS[4])
		if redis.call('DEL', KEYS[5]) > 0 then
			return 2
		end
		return 1
	`)

	// countPrefixActiveScript atomically counts running sandboxes plus live
	// pending starts not yet present in the running index for one team prefix.
	// Because it executes one SISMEMBER per live pending ID, it is intended for
	// low-QPS usage reporting rather than the hot sandbox admission path.
	//
	// KEYS[1] = storage index key
	// KEYS[2] = pending zset key
	// ARGV[1] = exclusive stale cutoff score (e.g. "(1700000000")
	countPrefixActiveScript = redis.NewScript(`
		local running = redis.call('SCARD', KEYS[1])
		local pending = redis.call('ZRANGEBYSCORE', KEYS[2], ARGV[1], '+inf')
		local unindexed = 0
		for _, id in ipairs(pending) do
			if redis.call('SISMEMBER', KEYS[1], id) == 0 then
				unindexed = unindexed + 1
			end
		end
		return running + unindexed
	`)
)
