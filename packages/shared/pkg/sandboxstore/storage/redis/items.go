package redis

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
)

const expiredItemsBatchSize = 256

// transitionRecheckDelay is how long an expired sandbox that is still in a
// transition stays out of the expired window before ExpiredItems looks at it
// again. It bounds how late a sandbox restored to Running is seen. A member
// whose record the reader skipped waits the same delay, which bounds how
// often it is read and logged.
const transitionRecheckDelay = 10 * time.Second

// memberRef is a parsed member of the global expiration index.
type memberRef struct {
	key         string
	member      string
	teamID      string
	sandboxID   string
	executionID string
}

type expiredEntry struct {
	key    string
	member string
}

type expiredMemberAction uint8

const (
	expiredActionEmit expiredMemberAction = iota + 1
	expiredActionSweepOrphan
	expiredActionSweepDeadExecution
	expiredActionRescore
	expiredActionDefer
)

type expiredMemberDecision struct {
	action expiredMemberAction
	nextAt time.Time
}

type expiredIndexRepairs struct {
	invalidByKey        map[string][]any
	orphansByKey        map[string][]any
	deadExecutionsByKey map[string][]any
	deferralsByKey      map[string][]redis.Z
	rescoresByKey       map[string][]redis.Z
	reinstallChecks     []memberRef
}

func newExpiredIndexRepairs() expiredIndexRepairs {
	return expiredIndexRepairs{
		invalidByKey:        make(map[string][]any),
		orphansByKey:        make(map[string][]any),
		deadExecutionsByKey: make(map[string][]any),
		deferralsByKey:      make(map[string][]redis.Z),
		rescoresByKey:       make(map[string][]redis.Z),
	}
}

func parseMemberRef(key, member string) (memberRef, bool) {
	teamID, sandboxID, executionID, ok := parseExpirationMember(member)
	if !ok {
		return memberRef{}, false
	}

	return memberRef{key: key, member: member, teamID: teamID, sandboxID: sandboxID, executionID: executionID}, true
}

func (r memberRef) record() recordRef {
	return recordRef{TeamID: r.teamID, SandboxID: r.sandboxID}
}

func (s *Storage) removeExpirationMember(ctx context.Context, sandboxID, member string) error {
	pipe := s.redisClient.Pipeline()
	bucketCmd := pipe.ZRem(ctx, ExpirationSetKey(sandboxID), member)
	legacyCmd := pipe.ZRem(ctx, globalExpirationSet, member)
	if _, err := pipe.Exec(ctx); err != nil && bucketCmd.Err() == nil && legacyCmd.Err() == nil {
		return err
	}

	return errors.Join(bucketCmd.Err(), legacyCmd.Err())
}

// ExpiredItems returns running sandboxes whose EndTime has passed.
// It bounds per-cycle work via LIMIT across the legacy and sharded expiration
// buckets and cleans up orphaned ZSET entries.
func (s *Storage) ExpiredItems(ctx context.Context) ([]sandboxtypes.Sandbox, error) {
	now := time.Now()
	expiredEntries, err := s.readExpiredIndexEntries(ctx, now)
	if err != nil || len(expiredEntries) == 0 {
		return nil, err
	}

	repairs := newExpiredIndexRepairs()
	members := make([]memberRef, 0, len(expiredEntries))
	refs := make([]recordRef, 0, len(expiredEntries))
	for _, entry := range expiredEntries {
		ref, ok := parseMemberRef(entry.key, entry.member)
		if !ok {
			// Unparseable: sweep it so it stops consuming the scan window on every tick
			logger.L().Warn(ctx, "Removing invalid expiration index member", zap.String("member", entry.member))
			repairs.invalidByKey[entry.key] = append(repairs.invalidByKey[entry.key], entry.member)

			continue
		}

		members = append(members, ref)
		refs = append(refs, ref.record())
	}

	// A failed read leaves the batch untouched: a member is swept only once
	// its record is known to be absent.
	found, absent, err := s.fetchRecords(ctx, refs)
	if err != nil {
		return nil, fmt.Errorf("failed to read the expired sandboxes' records: %w", err)
	}
	gone := make(map[recordRef]struct{}, len(absent))
	for _, ref := range absent {
		gone[ref] = struct{}{}
	}

	var result []sandboxtypes.Sandbox
	emitted := make(map[recordRef]struct{})

	for _, ref := range members {
		_, isAbsent := gone[ref.record()]
		var record *sandboxtypes.Sandbox
		if sbx, ok := found[ref.record()]; ok {
			record = &sbx
		}

		decision := classifyExpiredMember(ref, isAbsent, record, now)
		switch decision.action {
		case expiredActionSweepOrphan:
			repairs.reinstallChecks = append(repairs.reinstallChecks, ref)
			repairs.orphansByKey[ref.key] = append(repairs.orphansByKey[ref.key], ref.member)
		case expiredActionSweepDeadExecution:
			repairs.reinstallChecks = append(repairs.reinstallChecks, ref)
			repairs.deadExecutionsByKey[ref.key] = append(repairs.deadExecutionsByKey[ref.key], ref.member)
		case expiredActionRescore:
			logger.L().Debug(ctx, "ExpiredItems: Sandbox marked as expried in index, but state say otherwise", logger.WithSandboxID(record.SandboxID), logger.Time("end_time", record.EndTime))
			repairs.rescoresByKey[ref.key] = append(repairs.rescoresByKey[ref.key], redis.Z{
				Score:  float64(decision.nextAt.UnixMilli()),
				Member: ref.member,
			})
		case expiredActionDefer:
			repairs.deferralsByKey[ref.key] = append(repairs.deferralsByKey[ref.key], redis.Z{
				Score:  float64(decision.nextAt.UnixMilli()),
				Member: ref.member,
			})
		case expiredActionEmit:
			if record.State != sandboxtypes.StateRunning {
				logger.L().Debug(ctx, "ExpiredItems: Sandbox is in transition state for more than stale cutoff, removing", logger.WithSandboxID(record.SandboxID), logger.Time("end_time", record.EndTime))
			}
			if _, dup := emitted[ref.record()]; dup {
				continue
			}
			emitted[ref.record()] = struct{}{}
			result = append(result, *record)
		}
	}

	s.applyExpiredIndexRepairs(ctx, repairs)

	return result, nil
}

func (s *Storage) expirationSweepKeys(ctx context.Context, now time.Time) ([]string, int) {
	index, count := s.readerPosition(ctx)
	if count <= 1 || count > globalExpirationBuckets || index < 0 || index >= count {
		return allExpirationSetKeys, 0
	}

	// Move each stripe to the next reader every second. A stalled evictor can
	// stay Ready, and peers can temporarily see different pod lists.
	first := (index + int(now.Unix()%int64(count)) + count) % count
	keys := make([]string, 1, 2+globalExpirationBuckets/count)
	keys[0] = globalExpirationSet
	for i := first; i < globalExpirationBuckets; i += count {
		keys = append(keys, globalExpirationBucketKeys[i])
	}

	return keys, first + 1
}

// readExpiredIndexEntries reads up to expiredItemsBatchSize due members across
// the legacy and sharded expiration index keys in rotating cursor order using
// at most two pipelined round trips (ZCOUNT across all keys, then ZRANGEBYSCORE
// only for keys allocated budget), isolating per-bucket read failures while
// surfacing errors when no entries were collected.
func (s *Storage) readExpiredIndexEntries(ctx context.Context, now time.Time) ([]expiredEntry, error) {
	maxScore := fmt.Sprintf("%v", float64(now.UnixMilli()))
	keys, stripe := s.expirationSweepKeys(ctx, now)
	numKeys := len(keys)
	// A shared cursor can revisit a stripe at the same offset forever when
	// its other readers stall and the first key consumes the entire batch.
	start := int((s.expirationSweepCursor[stripe].Add(1) - 1) % uint32(numKeys))

	countPipe := s.redisClient.Pipeline()
	countCmds := make([]*redis.IntCmd, numKeys)
	for i := range numKeys {
		key := keys[(start+i)%numKeys]
		countCmds[i] = countPipe.ZCount(ctx, key, "-inf", maxScore)
	}

	_, countExecErr := countPipe.Exec(ctx)

	type bucketRead struct {
		key   string
		count int64
	}
	var reads []bucketRead
	remaining := int64(expiredItemsBatchSize)
	var firstErr error
	anyCountCmdErr := false
	for i, cmd := range countCmds {
		key := keys[(start+i)%numKeys]
		if err := cmd.Err(); err != nil {
			anyCountCmdErr = true
			if firstErr == nil {
				firstErr = err
			}
			logger.L().Warn(ctx, "Failed to count expiration index bucket", zap.Error(err), zap.String("key", key))

			continue
		}
		if remaining <= 0 {
			continue
		}
		if count := cmd.Val(); count > 0 {
			take := min(count, remaining)
			reads = append(reads, bucketRead{key: key, count: take})
			remaining -= take
		}
	}
	if countExecErr != nil && !anyCountCmdErr {
		return nil, fmt.Errorf("failed to query global expiration index: %w", countExecErr)
	}
	if len(reads) == 0 {
		if firstErr != nil {
			return nil, fmt.Errorf("failed to query global expiration index: %w", firstErr)
		}

		return nil, nil
	}

	rangePipe := s.redisClient.Pipeline()
	rangeCmds := make([]*redis.StringSliceCmd, len(reads))
	for i, r := range reads {
		rangeCmds[i] = rangePipe.ZRangeByScore(ctx, r.key, &redis.ZRangeBy{
			Min:   "-inf",
			Max:   maxScore,
			Count: r.count,
		})
	}

	_, rangeExecErr := rangePipe.Exec(ctx)

	expiredEntries := make([]expiredEntry, 0, expiredItemsBatchSize)
	anyRangeCmdErr := false
	for i, cmd := range rangeCmds {
		if err := cmd.Err(); err != nil {
			anyRangeCmdErr = true
			if firstErr == nil {
				firstErr = err
			}
			logger.L().Warn(ctx, "Failed to query expiration index bucket", zap.Error(err), zap.String("key", reads[i].key))

			continue
		}
		for _, member := range cmd.Val() {
			expiredEntries = append(expiredEntries, expiredEntry{key: reads[i].key, member: member})
			if len(expiredEntries) >= expiredItemsBatchSize {
				break
			}
		}
	}
	if rangeExecErr != nil && !anyRangeCmdErr {
		return nil, fmt.Errorf("failed to query global expiration index: %w", rangeExecErr)
	}
	if len(expiredEntries) == 0 && firstErr != nil {
		return nil, fmt.Errorf("failed to query global expiration index: %w", firstErr)
	}

	return expiredEntries, nil
}

// classifyExpiredMember decides how ExpiredItems handles one observed index
// member given its record state at now: missing execution, skipped record,
// replaced execution, rescheduled EndTime, held or transitioning sandbox, or
// ready for eviction.
func classifyExpiredMember(ref memberRef, absent bool, record *sandboxtypes.Sandbox, now time.Time) expiredMemberDecision {
	if absent {
		return expiredMemberDecision{action: expiredActionSweepOrphan}
	}
	if record == nil {
		return expiredMemberDecision{action: expiredActionDefer, nextAt: now.Add(transitionRecheckDelay)}
	}
	if ref.executionID != record.ExecutionID {
		return expiredMemberDecision{action: expiredActionSweepDeadExecution}
	}
	if !record.IsExpired(now) {
		return expiredMemberDecision{action: expiredActionRescore, nextAt: record.EndTime}
	}
	if record.Held(now) {
		return expiredMemberDecision{action: expiredActionDefer, nextAt: now.Add(transitionRecheckDelay)}
	}
	// An update that moves EndTime scores the member by it alone. A due member
	// takes a slot of every sweep, which a window of hours must not.
	if record.State == sandboxtypes.StateRunning && now.Before(record.DiskRefusedUntil) {
		return expiredMemberDecision{action: expiredActionRescore, nextAt: record.DiskRefusedUntil}
	}
	if record.State != sandboxtypes.StateRunning && now.Sub(record.EndTime) <= sandboxtypes.StaleCutoff {
		recheckAt := now.Add(transitionRecheckDelay)
		if staleAt := record.EndTime.Add(sandboxtypes.StaleCutoff); staleAt.Before(recheckAt) {
			recheckAt = staleAt
		}

		return expiredMemberDecision{action: expiredActionDefer, nextAt: recheckAt}
	}

	return expiredMemberDecision{action: expiredActionEmit}
}

func (s *Storage) applyExpiredIndexRepairs(ctx context.Context, repairs expiredIndexRepairs) {
	// Remove stale members so the set doesn't grow unboundedly. Each class is
	// one ZREM per key, whose reply is the count actually removed.
	for _, class := range []struct {
		byKey  map[string][]any
		reason metric.MeasurementOption
	}{
		{repairs.invalidByKey, s.metrics.sweptInvalid},
		{repairs.orphansByKey, s.metrics.sweptOrphan},
		{repairs.deadExecutionsByKey, s.metrics.sweptDeadExecution},
	} {
		for key, batch := range class.byKey {
			removed, err := s.redisClient.ZRem(ctx, key, batch...).Result()
			if err != nil {
				logger.L().Warn(ctx, "Failed to clean up stale expiration index entries", zap.Error(err), zap.Int("count", len(batch)))

				continue
			}
			if removed > 0 {
				s.metrics.indexSwept.Add(ctx, removed, class.reason)
			}
		}
	}

	// An Add that stored a member's execution between the read above and the
	// removal lost the member to it; its record is read again now.
	s.restoreReinstalled(ctx, repairs.reinstallChecks)

	for key, batch := range repairs.deferralsByKey {
		// XX: never resurrect a member a concurrent Remove deleted.
		if err := s.redisClient.ZAddXX(ctx, key, batch...).Err(); err != nil {
			logger.L().Warn(ctx, "Failed to defer expiration index entries of sandboxes in transition or held", zap.Error(err), zap.Int("count", len(batch)))
		} else {
			s.metrics.indexDeferred.Add(ctx, int64(len(batch)))
		}
	}

	for key, batch := range repairs.rescoresByKey {
		if err := s.redisClient.ZAddXX(ctx, key, batch...).Err(); err != nil {
			logger.L().Warn(ctx, "Failed to re-score drifted expiration index entries", zap.Error(err), zap.Int("count", len(batch)))
		} else {
			s.metrics.indexRescored.Add(ctx, int64(len(batch)))
		}
	}
}

// restoreReinstalled puts back the member of each execution among refs whose
// record is stored, after a removal of those members by a caller that had
// read the record absent or another execution's. An Add storing the
// execution between that read and the removal wrote the same member before
// its record, and the removal took it; the member and the record live in
// different slots, so no one command can check the record as it removes the
// member. The sweep holds no lock, so a complete Add can land inside it. An
// Add landing after this read asserts its member again after its record's
// write (see Add), so the two reads together leave no stored record
// unindexed by an acknowledged removal. The member comes back due now, not
// scored by the record read here: that record can be older than the one a
// later write stored, and a future score would hold the sandbox past its
// end; the next sweep reads the record and scores the member by it, or
// returns the sandbox if it has expired. NX: a score a concurrent writer set
// stands. A record the reader skips is left to the healer, as is a failed
// read or write here.
func (s *Storage) restoreReinstalled(ctx context.Context, refs []memberRef) {
	if len(refs) == 0 {
		return
	}

	records := make([]recordRef, len(refs))
	for i, ref := range refs {
		records[i] = ref.record()
	}
	found, _, err := s.fetchRecords(ctx, records)
	if err != nil {
		logger.L().Warn(ctx, "Failed to read the records of removed expiration index members", zap.Error(err), zap.Int("count", len(refs)))

		return
	}

	dueNow := float64(time.Now().UnixMilli())
	byKey := make(map[string][]redis.Z)
	for _, ref := range refs {
		sbx, ok := found[ref.record()]
		if !ok || sbx.ExecutionID != ref.executionID {
			continue
		}

		logger.L().Warn(ctx, "Expiration index member of an execution reinstalled during its removal put back", logger.WithSandboxID(sbx.SandboxID), zap.String("execution_id", sbx.ExecutionID))
		expKey := s.expirationWriteKey(ctx, sbx.SandboxID)
		byKey[expKey] = append(byKey[expKey], redis.Z{Score: dueNow, Member: ref.member})
	}

	for expKey, members := range byKey {
		if err := s.redisClient.ZAddNX(ctx, expKey, members...).Err(); err != nil {
			logger.L().Warn(ctx, "Failed to put back expiration index members of reinstalled executions", zap.Error(err), zap.Int("count", len(members)))
		}
	}
}
