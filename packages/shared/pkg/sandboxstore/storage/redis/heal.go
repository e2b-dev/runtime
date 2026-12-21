package redis

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/internal/teamindex"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

const (
	healInterval = 5 * time.Minute

	// healGracePeriod skips recently started sandboxes:
	// this prevents the healer from clearing in-flight Add/Remove
	healGracePeriod = time.Minute
)

// startHealer restores "sandbox key exists => expiration index member exists".
// A sandbox missing from the global expiration ZSET is never seen by the evictor
// and would otherwise live forever. It then repairs what an interrupted Add or
// Remove leaves between a record and its index entry (healIndexConsistency),
// from the same walk of the team indexes.
//
// Runs on every API pod with jitter; ZADD NX makes concurrent passes idempotent
// and harmless, and the index repairs are made under the sandbox's lock.
func (s *Storage) startHealer(ctx context.Context) {
	timer := time.NewTimer(jitterBackoff(healInterval))
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			healed, walk, err := s.healExpirationIndex(ctx)
			if err != nil {
				logger.L().Warn(ctx, "Expiration index heal pass failed", zap.Error(err))
			}
			if healed > 0 {
				logger.L().Warn(ctx, "Healed sandboxes missing from expiration index", zap.Int("count", healed))
			}

			report, err := s.healIndexConsistency(ctx, walk)
			if err != nil {
				logger.L().Warn(ctx, "Index consistency heal pass failed", zap.Error(err))
			}
			if report.repairs() > 0 {
				logger.L().Warn(ctx, "Healed sandbox records and index entries",
					zap.Int("readded", report.Readded),
					zap.Int("removed", report.Removed),
					zap.Int("deleted_stale", report.DeletedStale),
				)
			}

			timer.Reset(jitterBackoff(healInterval))
		}
	}
}

// teamWalk is what one walk of the team indexes found beside the records it
// streamed: the entries whose record is absent or that no key can be built
// from, and whether every team was walked.
type teamWalk struct {
	listed   map[string]bool
	dangling []recordRef
	complete bool
}

// healExpirationIndex scans all stored sandboxes and re-adds expiration index
// members missing for live sandbox keys. Returns the number of healed members
// and what the walk found for healIndexConsistency, which walks nothing
// itself. Per-team failures are isolated by the shared scanner; other teams
// still get healed, and the walk is then incomplete.
func (s *Storage) healExpirationIndex(ctx context.Context) (int, teamWalk, error) {
	healed := 0
	walk := teamWalk{listed: make(map[string]bool)}
	skipped, err := s.forEachSandboxBatch(ctx, func(teamID string, batch []sandboxtypes.Sandbox, absent []recordRef) error {
		walk.listed[teamID] = true
		walk.dangling = append(walk.dangling, absent...)
		n, err := s.healSandboxBatch(ctx, batch)
		if err != nil {
			return err
		}

		healed += n

		return nil
	})
	if err != nil {
		return healed, walk, err
	}
	walk.complete = skipped == 0

	return healed, walk, nil
}

// healSandboxBatch re-adds missing expiration index members for one bounded
// batch of sandbox records. Returns the number of healed members.
func (s *Storage) healSandboxBatch(ctx context.Context, batch []sandboxtypes.Sandbox) (int, error) {
	now := time.Now()
	var candidates []*sandboxtypes.Sandbox
	var allMembers []string
	for i := range batch {
		sbx := &batch[i]
		if now.Sub(sbx.StartTime) >= healGracePeriod {
			candidates = append(candidates, sbx)
			allMembers = append(allMembers, sandboxExpirationMember(*sbx))
		}
	}
	if len(candidates) == 0 {
		return 0, nil
	}

	// ZMSCORE returns 0 for absent members; legitimate scores are unix
	// milliseconds and can never be 0. Check both the legacy global key and
	// each candidate's sharded bucket so sandboxes indexed by either format
	// are not double-healed.
	legacyScores, err := s.redisClient.ZMScore(ctx, globalExpirationSet, allMembers...).Result()
	if err != nil {
		return 0, fmt.Errorf("ZMSCORE failed: %w", err)
	}

	if len(legacyScores) != len(candidates) {
		return 0, fmt.Errorf("legacy ZMSCORE returned %d scores for %d members", len(legacyScores), len(candidates))
	}
	byBucket := make(map[string][]int)
	for i, score := range legacyScores {
		if score == 0 {
			key := ExpirationSetKey(candidates[i].SandboxID)
			byBucket[key] = append(byBucket[key], i)
		}
	}
	if len(byBucket) == 0 {
		return 0, nil
	}

	pipe := s.redisClient.Pipeline()
	probes := make(map[string]*redis.FloatSliceCmd, len(byBucket))
	for key, idxs := range byBucket {
		members := make([]string, len(idxs))
		for j, idx := range idxs {
			members[j] = allMembers[idx]
		}
		probes[key] = pipe.ZMScore(ctx, key, members...)
	}
	_, probeErr := pipe.Exec(ctx)
	failedBuckets := 0
	missingByKey := make(map[string][]redis.Z)
	for key, cmd := range probes {
		idxs := byBucket[key]
		scores, bucketErr := cmd.Result()
		if bucketErr == nil && len(scores) != len(idxs) {
			bucketErr = cmp.Or(probeErr, errors.New("incomplete ZMSCORE reply"))
			probeErr = bucketErr
		}
		if bucketErr != nil {
			failedBuckets++
			logger.L().Warn(ctx, "Failed to probe expiration index bucket during heal, skipping bucket", zap.Error(bucketErr), zap.String("key", key))
			// Do not heal candidates whose bucket probe failed; they may already be indexed there.
			continue
		}
		for j, score := range scores {
			if score != 0 {
				continue
			}
			idx := idxs[j]
			sbx := candidates[idx]
			target := s.expirationWriteKey(ctx, sbx.SandboxID)
			missingByKey[target] = append(missingByKey[target], redis.Z{Member: allMembers[idx], Score: float64(sbx.EndTime.UnixMilli())})
		}
	}
	if probeErr != nil && (failedBuckets == 0 || failedBuckets == len(probes)) {
		return 0, fmt.Errorf("ZMSCORE failed: %w", probeErr)
	}
	if len(missingByKey) == 0 {
		return 0, nil
	}

	// NX: only fill holes. A concurrent Add/CommitUpdate owns the member's score.
	// A TOCTOU with a concurrent Remove can only plant an orphan member,
	// which ExpiredItems sweeps once its score passes — garbage, never a
	// false eviction (eviction re-checks the stored JSON and re-validates
	// expiry under the lock in BeginRemoving).
	writes := make(map[string]*redis.IntCmd, len(missingByKey))
	for key, missing := range missingByKey {
		writes[key] = pipe.ZAddNX(ctx, key, missing...)
	}
	_, writeErr := pipe.Exec(ctx)
	var healedCount int64
	failedWrites := 0
	for key, cmd := range writes {
		added, err := cmd.Result()
		if err != nil {
			failedWrites++
			logger.L().Warn(ctx, "Failed to heal expiration index key, skipping", zap.Error(err), zap.String("key", key), zap.Int("count", len(missingByKey[key])))

			continue
		}
		healedCount += added
	}
	if writeErr != nil && (failedWrites == 0 || failedWrites == len(writes)) {
		return 0, fmt.Errorf("ZADD NX failed: %w", writeErr)
	}
	if healedCount > 0 {
		s.metrics.indexHealed.Add(ctx, healedCount)
	}

	return int(healedCount), nil
}

// healKind names a repair the healer made, the index_heal metric's kind.
type healKind string

const (
	indexHealKindAttr = "kind"
	recordsFormAttr   = "form"

	healReadded      healKind = "readded"       // index entry of a Running record added back
	healRemoved      healKind = "removed"       // dangling or duplicate index entry removed
	healDeletedStale healKind = "deleted_stale" // stale non-Running record without an entry deleted
)

// healKinds is every kind, in the order the counter and the sweep gauges
// report them.
var healKinds = []healKind{healReadded, healRemoved, healDeletedStale}

// healReport is what one index-consistency sweep repaired and counted. The
// census is complete when every team's index was walked and every sandbox
// with an expiration member was probed.
type healReport struct {
	Readded, Removed, DeletedStale int
	Records                        int
	Complete                       bool
}

func (r *healReport) add(kind healKind) {
	switch kind {
	case healReadded:
		r.Readded++
	case healRemoved:
		r.Removed++
	case healDeletedStale:
		r.DeletedStale++
	}
}

func (r *healReport) repairs() int {
	return r.Readded + r.Removed + r.DeletedStale
}

// healHistory is the reports of the last two sweeps, which the census and
// sweep gauges observe together; previous is nil before the second sweep.
type healHistory struct {
	last     healReport
	previous *healReport
}

// healState is the state the lock-free walks found a sandbox in.
type healState uint8

const (
	misindexedRecord healState = iota + 1 // a record in neither or both indexes
	danglingEntry                         // an index entry without a record
	unusableEntry                         // an index entry no key can be built from
)

// nominee is a sandbox the walks found in a state to repair.
type nominee struct {
	ref   recordRef
	state healState
}

// healIndexConsistency repairs the states an interrupted Add or Remove, or a
// replication loss, leaves between a sandbox's record, its index entry and
// its expiration member, and takes the census. The expiration walk
// here and the team walk behind walk nominate without a lock; every repair
// is made under the sandbox's lock, after the state is read again there.
func (s *Storage) healIndexConsistency(ctx context.Context, walk teamWalk) (report healReport, err error) {
	defer func() {
		history := &healHistory{last: report}
		if prior := s.heals.Load(); prior != nil {
			history.previous = &prior.last
		}
		s.heals.Store(history)
	}()
	now := time.Now()
	report.Complete = walk.complete

	nominees, err := s.walkExpirationMembers(ctx, &report, walk.listed)
	if err != nil {
		report.Complete = false

		return report, err
	}

	// An entry is removed once it has dangled for a grace period; one that
	// stops dangling is forgotten. One no key can be built from goes at
	// once: no writer can hold its lock or write its record.
	since := make(map[recordRef]time.Time, len(walk.dangling))
	for _, ref := range walk.dangling {
		if !validID(ref.SandboxID) {
			nominees = append(nominees, nominee{ref: ref, state: unusableEntry})

			continue
		}
		first, ok := s.danglingSince[ref]
		if !ok {
			first = now
		}
		since[ref] = first
		if now.Sub(first) > healGracePeriod {
			nominees = append(nominees, nominee{ref: ref, state: danglingEntry})
		}
	}
	s.danglingSince = since

	for _, n := range nominees {
		kind, err := s.healNominee(ctx, n, now)
		if err != nil {
			logger.L().Warn(ctx, "Failed to heal sandbox", zap.Error(err), logger.WithTeamID(n.ref.TeamID), logger.WithSandboxID(n.ref.SandboxID))

			continue
		}
		if kind == "" {
			continue
		}
		report.add(kind)
		s.indexHeal.Add(ctx, 1, metric.WithAttributes(attribute.String(indexHealKindAttr, string(kind))))
	}

	return report, nil
}

// walkExpirationMembers probes, for every sandbox with an expiration member,
// the record and the index entry, counts the records into report, and
// returns records in neither or both indexes. A member that does
// not parse, or whose probe the server refused, counts nowhere, the latter
// leaving the census incomplete; a sandbox is probed once however many
// executions' members it has.
func (s *Storage) walkExpirationMembers(ctx context.Context, report *healReport, listed map[string]bool) ([]nominee, error) {
	var missingTeams []redis.Z
	score := float64(time.Now().Unix())
	var nominees []nominee
	seen := make(map[recordRef]struct{})
	checkedMarkers := make(map[string]bool)
	var refused int
	var firstRefusal error
	var firstScanErr error
	failedKeys := 0
	for _, expKey := range allExpirationSetKeys {
		var cursor uint64
		for {
			// ZSCAN replies member, score, member, score...
			fields, next, err := s.redisClient.ZScan(ctx, expKey, cursor, "", sandboxScanBatchSize).Result()
			if err != nil {
				failedKeys++
				if firstScanErr == nil {
					firstScanErr = err
				}
				report.Complete = false
				logger.L().Warn(ctx, "Failed to scan expiration index bucket, skipping", zap.Error(err), zap.String("key", expKey))

				break
			}

			refs := make([]recordRef, 0, len(fields)/2)
			for i := 0; i < len(fields); i += 2 {
				teamID, sandboxID, _, ok := parseExpirationMember(fields[i])
				if !ok {
					continue
				}
				ref := recordRef{TeamID: teamID, SandboxID: sandboxID}
				if _, dup := seen[ref]; dup {
					continue
				}
				seen[ref] = struct{}{}
				refs = append(refs, ref)
			}

			probes, err := s.probeRecords(ctx, refs)
			if err != nil {
				return nil, err
			}
			for i, p := range probes {
				if p.err != nil {
					if refused == 0 {
						firstRefusal = p.err
					}
					refused++

					continue
				}
				// A member without a record is the evictor's.
				if !p.exists {
					continue
				}
				report.Records++
				team := refs[i].TeamID
				if p.sharded && !checkedMarkers[team] {
					checkedMarkers[team] = true
					restored, err := s.restoreShardedMarker(ctx, team)
					if err != nil || restored {
						// The earlier team walk could have missed the buckets.
						report.Complete = false
					}
					if err != nil {
						logger.L().Warn(ctx, "Failed to restore team sharding marker", zap.Error(err), logger.WithTeamID(team))
					}
				}
				if p.legacy == p.sharded {
					nominees = append(nominees, nominee{ref: refs[i], state: misindexedRecord})
				}
				if (p.legacy || p.sharded) && listed != nil && !listed[team] {
					listed[team] = true
					missingTeams = append(missingTeams, redis.Z{Member: team, Score: score})
				}
			}

			cursor = next
			if cursor == 0 {
				break
			}
		}
	}
	if failedKeys == len(allExpirationSetKeys) && firstScanErr != nil {
		return nil, fmt.Errorf("failed to scan the expiration index: %w", firstScanErr)
	}
	if refused > 0 {
		// Once per sweep: a key of another type refuses the same probe every sweep.
		logger.L().Warn(ctx, "Skipped sandboxes whose probes the server refused, census incomplete", zap.Error(firstRefusal), zap.Int("count", refused))
		report.Complete = false
	}

	// Failover can lose the directory write alone. A concurrent Add owns any newer score.
	for batch := range slices.Chunk(missingTeams, sandboxScanBatchSize) {
		added, err := s.redisClient.ZAddNX(ctx, globalTeamsSet, batch...).Result()
		if err != nil || added > 0 {
			report.Complete = false
		}
		if err != nil {
			logger.L().Warn(ctx, "Failed to restore missing teams in the global index", zap.Error(err))
		}
	}

	return nominees, nil
}

// A failover of the team slot can lose just the marker. Keep an existing
// timestamp so a sweep never restarts the legacy transition window.
func (s *Storage) restoreShardedMarker(ctx context.Context, team string) (bool, error) {
	return s.redisClient.SetNX(ctx, teamindex.ShardedUsedKey(team), time.Now().UnixMilli(), 0).Result()
}

// recordProbe is what the walk saw of one sandbox: its record and its index
// entry; or the reply that refused one of its probes.
type recordProbe struct {
	exists, legacy, sharded bool
	err                     error
}

// probeRecords probes the refs' records and their index entries through one
// pipeline. A probe the server refused, such as SISMEMBER on an index key of
// another type, is returned on its probe for the caller to skip; an error
// that is no reply, the connection, a redirect that ran out, or a hook that
// never ran the commands, ends the walk before the untouched empty replies
// could pass for absent records.
func (s *Storage) probeRecords(ctx context.Context, refs []recordRef) ([]recordProbe, error) {
	if len(refs) == 0 {
		return nil, nil
	}

	pipe := s.redisClient.Pipeline()
	type cmds struct {
		exists         *redis.IntCmd
		legacyIndexed  *redis.BoolCmd
		shardedIndexed *redis.BoolCmd
	}
	all := make([]cmds, len(refs))
	for i, ref := range refs {
		all[i] = cmds{
			exists:         pipe.Exists(ctx, recordKey(ref.SandboxID)),
			legacyIndexed:  pipe.SIsMember(ctx, teamindex.LegacyPrefix(ref.TeamID).IndexKey(), ref.SandboxID),
			shardedIndexed: pipe.SIsMember(ctx, teamindex.PrefixForLayout(ref.TeamID, ref.SandboxID, teamindex.LayoutSharded).IndexKey(), ref.SandboxID),
		}
	}
	if _, err := pipe.Exec(ctx); err != nil && !refusedProbe(err) {
		recordRedisError(ctx, err)

		return nil, fmt.Errorf("failed to probe sandbox records: %w", err)
	}

	probes := make([]recordProbe, len(refs))
	for i, c := range all {
		if err := cmp.Or(c.exists.Err(), c.legacyIndexed.Err(), c.shardedIndexed.Err()); err != nil {
			recordRedisError(ctx, err)
			if !refusedProbe(err) {
				return nil, fmt.Errorf("failed to probe sandbox records: %w", err)
			}
			probes[i].err = err

			continue
		}
		probes[i] = recordProbe{
			exists:  c.exists.Val() > 0,
			legacy:  c.legacyIndexed.Val(),
			sharded: c.shardedIndexed.Val(),
		}
	}

	return probes, nil
}

// refusedProbe reports whether err is the server's reply refusing one
// command, such as WRONGTYPE, which concerns that command's sandbox alone.
// A redirect or a slot error is a reply too, but concerns the whole walk.
func refusedProbe(err error) bool {
	if _, isReply := errors.AsType[redis.Error](err); !isReply {
		return false
	}
	kind, ok := redisErrorKind(err)

	return ok && kind == errorKindOther
}

// healNominee repairs one nominee under its lock and returns the repair
// made, or "" when none. The state is read again under the lock: the walk's
// read may predate a Remove that completed or a resume of the ID that was
// admitted. An entry no key can be built from is removed without a lock,
// which no writer can hold for its ID. A simulated crash leaves the lock
// held, as every operation's does.
func (s *Storage) healNominee(ctx context.Context, n nominee, now time.Time) (kind healKind, err error) {
	if err := s.fault(faultHealerAfterNominate); err != nil {
		return "", err
	}
	if n.state == unusableEntry {
		return s.removeEntry(ctx, n.ref)
	}

	// Another team's record under the key is nothing of this entry's team
	// to repair, as the guard under the lock finds too.
	if err := s.refuseOtherTeam(ctx, n.ref.TeamID, n.ref.SandboxID); errors.Is(err, sandboxtypes.ErrNotFound) {
		return "", nil
	} else if err != nil {
		return "", err
	}
	lock, err := s.locker.Obtain(ctx, redis_utils.GetLockKey(recordKey(n.ref.SandboxID)), lockTimeout)
	if err != nil {
		return "", fmt.Errorf("failed to obtain lock: %w", err)
	}
	defer releaseLock(ctx, lock.Release, &err)
	if err := s.fault(faultHealerUnderLock); err != nil {
		return "", err
	}

	if n.state != danglingEntry {
		return s.healRecordIndex(ctx, lock, n.ref, now)
	}
	// The entry goes while the key still holds no record; a record there,
	// whoever's, is a writer's to judge, as the guard under the lock finds
	// too.
	exists, err := s.redisClient.Exists(ctx, recordKey(n.ref.SandboxID)).Result()
	if err != nil {
		return "", fmt.Errorf("EXISTS: %w", err)
	}
	if exists > 0 {
		return "", nil
	}

	return s.removeEntry(ctx, n.ref)
}

// healRecordIndex drops a duplicate from the unpinned layout and reindexes a
// Running record after the grace period. A stale, unindexed non-Running
// record is deleted with its expiration member because its VM is gone.
func (s *Storage) healRecordIndex(ctx context.Context, lock *storageLock, ref recordRef, now time.Time) (healKind, error) {
	key := recordKey(ref.SandboxID)
	sbx, ok, err := s.readRecordOf(ctx, key, ref)
	if err != nil || !ok {
		return "", err
	}
	legacyTeamKey := teamindex.LegacyPrefix(ref.TeamID).IndexKey()
	shardedTeamKey := teamindex.PrefixForLayout(ref.TeamID, ref.SandboxID, teamindex.LayoutSharded).IndexKey()
	legacyIndexed, err := s.redisClient.SIsMember(ctx, legacyTeamKey, ref.SandboxID).Result()
	if err != nil {
		return "", fmt.Errorf("SISMEMBER: %w", err)
	}
	shardedIndexed, err := s.redisClient.SIsMember(ctx, shardedTeamKey, ref.SandboxID).Result()
	if err != nil {
		return "", fmt.Errorf("SISMEMBER: %w", err)
	}
	if legacyIndexed && shardedIndexed {
		return s.removeDuplicate(ctx, ref, legacyTeamKey, shardedTeamKey)
	}
	if legacyIndexed || shardedIndexed {
		return "", nil
	}

	if sbx.State == sandboxtypes.StateRunning {
		if now.Sub(sbx.StartTime) <= healGracePeriod {
			return "", nil
		}
		layout, err := teamindex.PinLayout(ctx, s.redisClient, RunScript, ref.SandboxID, false, 0)
		if err != nil {
			return "", err
		}
		if layout == teamindex.LayoutSharded {
			if _, err := s.restoreShardedMarker(ctx, ref.TeamID); err != nil {
				return "", fmt.Errorf("restore team sharding marker: %w", err)
			}
		}
		if err := s.redisClient.SAdd(ctx, teamindex.PrefixForLayout(ref.TeamID, ref.SandboxID, layout).IndexKey(), ref.SandboxID).Err(); err != nil {
			return "", fmt.Errorf("SADD: %w", err)
		}
		// Add lists the team after indexing; the team gauges and the team
		// walk read that list, so the sandbox is counted and walked again.
		if err := s.redisClient.ZAdd(ctx, globalTeamsSet, redis.Z{Score: float64(now.Unix()), Member: ref.TeamID}).Err(); err != nil {
			logger.L().Warn(ctx, "Failed to list the team of a re-indexed sandbox in the global teams index", zap.Error(err), logger.WithTeamID(ref.TeamID))
		}

		return healReadded, nil
	}

	if now.Sub(sbx.EndTime) <= sandboxtypes.StaleCutoff {
		return "", nil
	}
	deleted, _, _, err := parseRemoveReply(RunScript(ctx, s.redisClient, "remove_record", removeSandboxScript, []string{key, goneKeyFor(key), lock.Key(), teamindex.LayoutKey(ref.SandboxID)}, ref.SandboxID, sbx.ExecutionID, int(goneExecutionsTTL.Seconds()), "", lockValueOf(lock), slotModeTransientTTLSeconds))
	if err != nil {
		return "", fmt.Errorf("remove_record: %w", err)
	}
	if !deleted {
		return "", nil
	}
	if err := s.removeExpirationMember(ctx, ref.SandboxID, sandboxExpirationMember(sbx)); err != nil {
		// The record is gone; ExpiredItems sweeps the member once its score passes.
		logger.L().Warn(ctx, "Failed to remove sandbox from global expiration index", zap.Error(err), logger.WithSandboxID(ref.SandboxID))
	}

	return healDeletedStale, nil
}

func (s *Storage) removeDuplicate(ctx context.Context, ref recordRef, legacyTeamKey, shardedTeamKey string) (healKind, error) {
	// An ID can be reused before the previous layout's dangling entry
	// ages out. Only a known pin tells us which membership to keep.
	raw, err := s.redisClient.Get(ctx, teamindex.LayoutKey(ref.SandboxID)).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("GET layout: %w", err)
	}
	var staleKey string
	switch teamindex.Layout(raw) {
	case teamindex.LayoutSharded:
		staleKey = legacyTeamKey
	case teamindex.LayoutLegacy:
		staleKey = shardedTeamKey
	default:
		return "", nil
	}
	removed, err := s.redisClient.SRem(ctx, staleKey, ref.SandboxID).Result()
	if err != nil {
		return "", fmt.Errorf("SREM: %w", err)
	}
	if removed == 0 {
		return "", nil
	}

	return healRemoved, nil
}

// removeEntry removes the sandbox's index entry and reports the repair when
// there was one.
func (s *Storage) removeEntry(ctx context.Context, ref recordRef) (healKind, error) {
	marked, err := teamindex.HasShardedData(ctx, s.redisClient, ref.TeamID)
	if err != nil {
		return "", err
	}
	removed, err := s.redisClient.SRem(ctx, teamindex.LegacyPrefix(ref.TeamID).IndexKey(), ref.SandboxID).Result()
	if err != nil {
		return "", fmt.Errorf("SREM: %w", err)
	}
	if marked {
		key := teamindex.PrefixForLayout(ref.TeamID, ref.SandboxID, teamindex.LayoutSharded).IndexKey()
		n, err := s.redisClient.SRem(ctx, key, ref.SandboxID).Result()
		if err != nil {
			return "", fmt.Errorf("SREM: %w", err)
		}
		removed += n
	}
	if removed == 0 {
		return "", nil
	}

	return healRemoved, nil
}

// readRecordOf reads the record under key and reports whether it is ref's:
// an absent record is not, nor one the readers skip, which is logged and
// left alone as they leave it: nothing can be repaired under a key that is
// not the record's own.
func (s *Storage) readRecordOf(ctx context.Context, key string, ref recordRef) (sandboxtypes.Sandbox, bool, error) {
	// Refs come from parseExpirationMember, which admits only UUID teams, so a
	// parse failure here is a programming error worth surfacing.
	team, err := uuid.Parse(ref.TeamID)
	if err != nil {
		return sandboxtypes.Sandbox{}, false, fmt.Errorf("team id %q: %w", ref.TeamID, err)
	}
	data, err := s.redisClient.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return sandboxtypes.Sandbox{}, false, nil
	}
	if err != nil {
		return sandboxtypes.Sandbox{}, false, fmt.Errorf("GET: %w", err)
	}
	sbx, ok := decodeRecord(ctx, readRef{ref: ref, team: team}, data)

	return sbx, ok, nil
}
