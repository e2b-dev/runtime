package teamindex

import (
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"strings"

	"github.com/redis/go-redis/v9"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

const (
	SandboxKeyPrefix = "sandbox:storage"

	indexSuffix       = "index"
	recordSuffix      = "record"
	layoutKeySuffix   = "slot_mode"
	shardedUsedSuffix = "sharded_used"

	reservationsSegment = "reservations"
	pendingSuffix       = "pending"
	pendingOwnersSuffix = "pending-owners"
	resultOwnerSuffix   = "result-owner"
	resultSuffix        = "result"
	killedSuffix        = "killed"
	waitersSuffix       = "waiters"
	notifySuffix        = "notify"

	BucketCount = 32
)

// Layout names which team index and reservation partition layout a sandbox is
// pinned to. Stored wire values ("legacy", "sharded") are fixed.
type Layout string

const (
	LayoutLegacy  Layout = "legacy"
	LayoutSharded Layout = "sharded"
)

// teamIndexBucketTagsV1 is a versioned storage contract mapping each bucket
// [0, BucketCount) to a short CRC16 hash tag near the midpoint of cluster slot
// range [i*512, (i+1)*512 - 1]. Never edit these tags in place: changing a
// tag moves live team index and reservation keys to a different Redis key name.
var teamIndexBucketTagsV1 = [BucketCount]string{
	"6u", "by", "25", "f9", "0n", "db", "o2", "gg",
	"8c", "06", "4g", "4v", "ed", "m1", "fa", "2m",
	"k4", "ca", "4h", "x5", "63", "ez", "2s", "yk",
	"z6", "6k", "ab", "i7", "c9", "0p", "gy", "40",
}

// resolveLayoutScript atomically pins a sandbox's layout on its
// {sandboxID} hash slot so concurrent Reserve/ClaimKill/Add calls across a
// live rollout flag flip always agree on one layout.
// KEYS[1] = layout pin key, KEYS[2] = record key (same {sandboxID} slot)
// ARGV[1] = preferred layout ('legacy' or 'sharded'), empty to renew only
// ARGV[2] = TTL in seconds (> 0 transient pin; 0 persists)
var resolveLayoutScript = redis.NewScript(`
	local cur = redis.call('GET', KEYS[1])
	local ttl_arg = tonumber(ARGV[2])
	if cur then
		if ttl_arg == 0 then
			redis.call('PERSIST', KEYS[1])
		elseif ttl_arg > 0 then
			local cur_ttl = redis.call('TTL', KEYS[1])
			if cur_ttl ~= -1 and cur_ttl < ttl_arg then
				redis.call('EXPIRE', KEYS[1], ttl_arg)
			end
		end
		return cur
	end
	if ARGV[1] == '' then return 'legacy' end
	if redis.call('EXISTS', KEYS[2]) == 1 then
		redis.call('SET', KEYS[1], 'legacy')
		return 'legacy'
	end
	if ttl_arg > 0 then
		redis.call('SET', KEYS[1], ARGV[1], 'EX', ttl_arg)
	else
		redis.call('SET', KEYS[1], ARGV[1])
	end
	return ARGV[1]
`)

// ScriptRunner executes a Lua script, allowing callers to route script runs
// through storage/redis.RunScript for metrics and same-slot assertions.
type ScriptRunner func(ctx context.Context, client redis.Scripter, name string, script *redis.Script, keys []string, args ...any) *redis.Cmd

// TeamPrefix holds the resolved team key prefix computed once per operation,
// from which index, pending, result, kill-claim, and waiter keys are derived.
type TeamPrefix struct {
	base string
}

// LegacyPrefix returns the legacy {teamID}-tagged prefix for teamID.
func LegacyPrefix(teamID string) TeamPrefix {
	return TeamPrefix{base: redis_utils.CreateKey(SandboxKeyPrefix, redis_utils.SameSlot(teamID))}
}

// BucketForSandbox returns the deterministic bucket [0, BucketCount) for sandboxID.
func BucketForSandbox(sandboxID string) int {
	return int(crc32.ChecksumIEEE([]byte(sandboxID)) % BucketCount)
}

// BucketPrefix returns the sharded prefix for teamID and bucket. The hash tag
// sits on the bucket tag so all 32 buckets spread across cluster primaries
// while every key derived from this prefix shares one cluster hash slot.
func BucketPrefix(teamID string, bucket int) TeamPrefix {
	return TeamPrefix{base: redis_utils.CreateKey(SandboxKeyPrefix, teamID, redis_utils.SameSlot(teamIndexBucketTagsV1[bucket]))}
}

// PrefixForLayout computes the team prefix once for (teamID, sandboxID, layout).
func PrefixForLayout(teamID, sandboxID string, layout Layout) TeamPrefix {
	if layout == LayoutSharded {
		return BucketPrefix(teamID, BucketForSandbox(sandboxID))
	}

	return LegacyPrefix(teamID)
}

// String returns the raw Redis key prefix.
func (p TeamPrefix) String() string {
	return p.base
}

// IndexKey returns the sandbox storage team index key under p.
func (p TeamPrefix) IndexKey() string {
	return redis_utils.CreateKey(p.base, indexSuffix)
}

func (p TeamPrefix) reservationsPrefix() string {
	return redis_utils.CreateKey(p.base, reservationsSegment)
}

// PendingKey returns the pending reservation ZSET key under p.
func (p TeamPrefix) PendingKey() string {
	return redis_utils.CreateKey(p.reservationsPrefix(), pendingSuffix)
}

func (p TeamPrefix) PendingOwnersKey() string {
	return redis_utils.CreateKey(p.reservationsPrefix(), pendingOwnersSuffix)
}

func (p TeamPrefix) ResultOwnerKey(sandboxID string) string {
	return redis_utils.CreateKey(p.reservationsPrefix(), sandboxID, resultOwnerSuffix)
}

// ResultKey returns the reservation result key for sandboxID under p.
func (p TeamPrefix) ResultKey(sandboxID string) string {
	return redis_utils.CreateKey(p.reservationsPrefix(), sandboxID, resultSuffix)
}

// KillClaimKey returns the kill-claim set key for sandboxID under p.
func (p TeamPrefix) KillClaimKey(sandboxID string) string {
	return redis_utils.CreateKey(p.reservationsPrefix(), sandboxID, killedSuffix)
}

// WaitersKey returns the waiter count key for sandboxID under p.
func (p TeamPrefix) WaitersKey(sandboxID string) string {
	return redis_utils.CreateKey(p.reservationsPrefix(), sandboxID, waitersSuffix)
}

// ReservationRoutingKey returns the PubSub payload routing key for reservation
// completion notifications of (teamID, sandboxID).
func ReservationRoutingKey(teamID, sandboxID string) string {
	return redis_utils.CreateKey(LegacyPrefix(teamID).reservationsPrefix(), sandboxID, notifySuffix)
}

// ShardedUsedKey returns the persistent {teamID}-slot marker set before a team
// first pins a sharded bucket layout. Readers consult this marker to decide
// whether sharded buckets may contain records for teamID.
func ShardedUsedKey(teamID string) string {
	return redis_utils.CreateKey(LegacyPrefix(teamID).base, shardedUsedSuffix)
}

// AllBucketIndexKeys returns the 32 sharded bucket index keys for teamID.
func AllBucketIndexKeys(teamID string) []string {
	keys := make([]string, BucketCount)
	for b := range BucketCount {
		keys[b] = BucketPrefix(teamID, b).IndexKey()
	}

	return keys
}

// AllIndexKeys returns the legacy index key followed by all 32 bucket index keys.
func AllIndexKeys(teamID string) []string {
	keys := make([]string, 0, BucketCount+1)
	keys = append(keys, LegacyPrefix(teamID).IndexKey())
	for b := range BucketCount {
		keys = append(keys, BucketPrefix(teamID, b).IndexKey())
	}

	return keys
}

// AllPendingKeys returns the legacy pending key followed by all 32 bucket pending keys.
func AllPendingKeys(teamID string) []string {
	keys := make([]string, 0, BucketCount+1)
	keys = append(keys, LegacyPrefix(teamID).PendingKey())
	for b := range BucketCount {
		keys = append(keys, BucketPrefix(teamID, b).PendingKey())
	}

	return keys
}

func sandboxPrefix(sandboxID string) string {
	if sandboxID == "" || strings.ContainsAny(sandboxID, "{}") {
		panic(fmt.Sprintf("sandbox store: invalid key ID %q", sandboxID))
	}

	return redis_utils.CreateKey(SandboxKeyPrefix, redis_utils.SameSlot(sandboxID))
}

// LayoutKey returns the {sandboxID}-slot key that pins a sandbox's Layout.
func LayoutKey(sandboxID string) string {
	return redis_utils.CreateKey(sandboxPrefix(sandboxID), layoutKeySuffix)
}

// RecordKey returns the {sandboxID}-slot record key for sandboxID.
func RecordKey(sandboxID string) string {
	return redis_utils.CreateKey(sandboxPrefix(sandboxID), recordSuffix)
}

// PinLayout atomically returns sandboxID's pinned Layout on its {sandboxID}
// slot, pinning legacy if a pre-existing record already exists or preferSharded
// otherwise. Positive ttlSeconds sets or extends a transient pin without
// shortening an already-persisted pin; 0 persists it.
func PinLayout(ctx context.Context, client redis.Scripter, run ScriptRunner, sandboxID string, preferSharded bool, ttlSeconds int) (Layout, error) {
	preferred := LayoutLegacy
	if preferSharded {
		preferred = LayoutSharded
	}

	return resolveLayout(ctx, client, run, sandboxID, preferred, ttlSeconds)
}

// RenewLayout keeps a late result reachable without creating a pin on an
// unmarked team or turning a running sandbox's persistent pin into a lease.
func RenewLayout(ctx context.Context, client redis.Scripter, run ScriptRunner, sandboxID string, ttlSeconds int) (Layout, error) {
	return resolveLayout(ctx, client, run, sandboxID, "", ttlSeconds)
}

func resolveLayout(ctx context.Context, client redis.Scripter, run ScriptRunner, sandboxID string, preferred Layout, ttlSeconds int) (Layout, error) {
	raw, err := run(ctx, client, "resolve_sandbox_layout", resolveLayoutScript,
		[]string{LayoutKey(sandboxID), RecordKey(sandboxID)},
		string(preferred), ttlSeconds,
	).Text()
	if err != nil {
		return "", fmt.Errorf("failed to resolve sandbox layout: %w", err)
	}

	if Layout(raw) == LayoutSharded {
		return LayoutSharded, nil
	}

	return LayoutLegacy, nil
}

// ReadLayout returns sandboxID's pinned Layout without creating one.
func ReadLayout(ctx context.Context, client redis.Cmdable, sandboxID string) (Layout, bool, error) {
	raw, err := client.Get(ctx, LayoutKey(sandboxID)).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("failed to read sandbox layout: %w", err)
	}

	if Layout(raw) == LayoutSharded {
		return LayoutSharded, true, nil
	}

	return LayoutLegacy, true, nil
}
