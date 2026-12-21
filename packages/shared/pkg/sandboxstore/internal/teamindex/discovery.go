package teamindex

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// HasShardedData reports whether teamID's persistent sharded_used marker exists.
// Readers consult this authoritative marker rather than the admission rollout
// flag so unmarked teams never fan out across unrelated cluster primaries.
func HasShardedData(ctx context.Context, client redis.Cmdable, teamID string) (bool, error) {
	n, err := client.Exists(ctx, ShardedUsedKey(teamID)).Result()
	if err != nil {
		return false, fmt.Errorf("failed to check team sharded_used: %w", err)
	}

	return n > 0, nil
}

// DiscoverActiveIndexKeys returns the non-empty sandbox index keys for teamID.
// Unmarked teams execute only a single-slot pipeline (SCARD legacy + EXISTS
// sharded_used) and never touch any sharded bucket primary.
func DiscoverActiveIndexKeys(ctx context.Context, client redis.UniversalClient, teamID string) ([]string, error) {
	legacyKey := LegacyPrefix(teamID).IndexKey()

	pipe := client.Pipeline()
	legacyCard := pipe.SCard(ctx, legacyKey)
	shardedUsed := pipe.Exists(ctx, ShardedUsedKey(teamID))
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("failed to check team index sizes: %w", err)
	}

	var keys []string
	if legacyCard.Val() > 0 {
		keys = append(keys, legacyKey)
	}
	if shardedUsed.Val() == 0 {
		return keys, nil
	}

	bucketKeys := AllBucketIndexKeys(teamID)
	bucketPipe := client.Pipeline()
	bucketCards := make([]*redis.IntCmd, len(bucketKeys))
	for i, key := range bucketKeys {
		bucketCards[i] = bucketPipe.SCard(ctx, key)
	}
	if _, err := bucketPipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("failed to check sharded team index sizes: %w", err)
	}
	for i, cmd := range bucketCards {
		if cmd.Val() > 0 {
			keys = append(keys, bucketKeys[i])
		}
	}

	return keys, nil
}

// CountTeams returns the sandbox count per team across teamIDs. Unmarked teams
// pay only a single-slot pipeline (SCARD legacy + EXISTS sharded_used); only
// teams whose persistent sharded_used marker exists fan out across the 32 buckets.
func CountTeams(ctx context.Context, client redis.UniversalClient, teamIDs []string) (map[string]int64, error) {
	if len(teamIDs) == 0 {
		return map[string]int64{}, nil
	}

	type teamCmds struct {
		teamID      string
		legacyCard  *redis.IntCmd
		shardedUsed *redis.IntCmd
		bucketCards []*redis.IntCmd
	}

	pipe := client.Pipeline()
	entries := make([]teamCmds, len(teamIDs))
	for i, teamID := range teamIDs {
		entries[i] = teamCmds{
			teamID:      teamID,
			legacyCard:  pipe.SCard(ctx, LegacyPrefix(teamID).IndexKey()),
			shardedUsed: pipe.Exists(ctx, ShardedUsedKey(teamID)),
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, fmt.Errorf("SCARD pipeline failed: %w", err)
	}

	bucketPipe := client.Pipeline()
	hasShardedTeams := false
	for i := range entries {
		if entries[i].shardedUsed.Val() == 0 {
			continue
		}
		hasShardedTeams = true
		bucketKeys := AllBucketIndexKeys(entries[i].teamID)
		cmds := make([]*redis.IntCmd, len(bucketKeys))
		for b, key := range bucketKeys {
			cmds[b] = bucketPipe.SCard(ctx, key)
		}
		entries[i].bucketCards = cmds
	}
	if hasShardedTeams {
		if _, err := bucketPipe.Exec(ctx); err != nil {
			return nil, fmt.Errorf("sharded SCARD pipeline failed: %w", err)
		}
	}

	counts := make(map[string]int64, len(entries))
	for _, e := range entries {
		count := e.legacyCard.Val()
		for _, cmd := range e.bucketCards {
			count += cmd.Val()
		}
		counts[e.teamID] = count
	}

	return counts, nil
}
