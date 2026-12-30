package snapshotcache

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.uber.org/zap"

	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/cache"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

const (
	snapshotCacheTTL             = 5 * time.Minute
	snapshotCacheRefreshInterval = 1 * time.Minute

	// v2 carries the build's envd_unresponsive mark; a replica without it
	// must not refill an entry a replica with it reads.
	snapshotCacheKeyPrefix = "snapshot:last:v2"

	restartKeyPrefix  = "sandbox:restarting"
	restartEndTimeout = 2 * time.Second

	// endedRestartTTL is how long the mark of a restart that ended still tells it from
	// the one before. It outlasts any two reads that are compared.
	endedRestartTTL = 5 * time.Minute

	underWayPrefix = "underway:"
	endedPrefix    = "ended:"

	// SnapshotInfoFormat marks an entry written with the build's max_ram_mb,
	// start_memory_mb and disk_resizes_mb and the paused config's workload. The
	// key stays shared with older replicas so their invalidations still reach
	// it; an entry below the mark is refetched.
	SnapshotInfoFormat = 3
)

var tracer = otel.Tracer("github.com/e2b-dev/infra/packages/api/internal/cache/snapshots")

// SnapshotInfo holds cached snapshot with build and alias information.
type SnapshotInfo struct {
	Aliases  []string         `json:"aliases"`
	Names    []string         `json:"names"`
	Snapshot queries.Snapshot `json:"snapshot"`
	EnvBuild queries.EnvBuild `json:"env_build"`
	NotFound bool             `json:"not_found,omitempty"`
	Format   int              `json:"format,omitempty"`
}

var errNotFoundSentinel = &SnapshotInfo{NotFound: true, Format: SnapshotInfoFormat}

var ErrSnapshotNotFound = errors.New("snapshot not found")

type SnapshotCache struct {
	cache *cache.RedisCache[*SnapshotInfo]
	db    *sqlcdb.Client
	redis redis.UniversalClient
}

func NewSnapshotCache(db *sqlcdb.Client, redisClient redis.UniversalClient) *SnapshotCache {
	rc := cache.NewRedisCache(cache.RedisConfig[*SnapshotInfo]{
		TTL:             snapshotCacheTTL,
		RefreshInterval: snapshotCacheRefreshInterval,
		RedisClient:     redisClient,
		RedisPrefix:     snapshotCacheKeyPrefix,
	})

	return &SnapshotCache{
		cache: rc,
		db:    db,
		redis: redisClient,
	}
}

// Get returns the last snapshot for a sandbox, using cache with DB fallback.
func (c *SnapshotCache) Get(ctx context.Context, sandboxID string) (*SnapshotInfo, error) {
	ctx, span := tracer.Start(ctx, "get last snapshot")
	defer span.End()

	// An entry below the current format was written by an older replica,
	// without the fields this one reads, and is refilled under the cache lock.
	info, err := c.cache.GetOrSetFresh(ctx, sandboxID, c.fetchFromDB, func(info *SnapshotInfo) bool {
		return info.Format < SnapshotInfoFormat
	})
	if err != nil {
		return nil, err
	}

	if info.NotFound {
		return nil, ErrSnapshotNotFound
	}

	return info, nil
}

// GetUncached is Get from the database, for a caller that must not wait for the
// cache. It takes no longer than ctx.
func (c *SnapshotCache) GetUncached(ctx context.Context, sandboxID string) (*SnapshotInfo, error) {
	info, err := c.fetchFromDB(ctx, sandboxID)
	if err != nil {
		return nil, err
	}
	if info.NotFound {
		return nil, ErrSnapshotNotFound
	}

	return info, nil
}

func (c *SnapshotCache) fetchFromDB(ctx context.Context, sandboxID string) (*SnapshotInfo, error) {
	ctx, span := tracer.Start(ctx, "fetch last snapshot from DB")
	defer span.End()

	row, err := c.db.GetLastSnapshot(ctx, sandboxID)
	if err != nil {
		if dberrors.IsNotFoundError(err) {
			return errNotFoundSentinel, nil
		}

		return nil, fmt.Errorf("fetching last snapshot: %w", err)
	}

	return &SnapshotInfo{
		Aliases:  row.Aliases,
		Names:    row.Names,
		Snapshot: row.Snapshot,
		EnvBuild: row.EnvBuild,
		Format:   SnapshotInfoFormat,
	}, nil
}

// Invalidate removes the cached snapshot for a sandbox.
func (c *SnapshotCache) Invalidate(ctx context.Context, sandboxID string) {
	c.cache.Delete(ctx, sandboxID)
}

// Drop removes the cached snapshot for a sandbox at once. Invalidate first
// waits for a writer that holds the entry's lock, which can take longer than
// its caller has. A refresh that holds the lock cannot put the entry back: it
// writes only to an entry that exists. A fill can, so Invalidate follows Drop.
func (c *SnapshotCache) Drop(ctx context.Context, sandboxID string) {
	ctx, cancel := context.WithTimeout(ctx, cache.RedisDefaultTimeout)
	defer cancel()

	if err := c.cache.RedisClient().Del(ctx, c.cache.RedisKey(sandboxID)).Err(); err != nil {
		logger.L().Warn(ctx, "Failed to drop the cached snapshot", zap.Error(err), logger.WithSandboxID(sandboxID))
	}
}

type Held struct {
	entry *cache.Held[*SnapshotInfo]
}

// Hold waits until ctx ends for another writer of the sandbox's cached snapshot
// and keeps later ones out until Release, or for ttl.
func (c *SnapshotCache) Hold(ctx context.Context, sandboxID string, ttl time.Duration) (*Held, error) {
	entry, err := c.cache.Hold(ctx, sandboxID, ttl)
	if err != nil {
		return nil, err
	}

	return &Held{entry: entry}, nil
}

// Drop is Invalidate for the holder, who waits for nobody. An error means the
// snapshot may still be cached.
func (h *Held) Drop(ctx context.Context) error {
	return h.entry.Drop(ctx)
}

func (h *Held) Release(ctx context.Context) {
	h.entry.Release(ctx)
}

var (
	beginRestartScript = redis.NewScript(`
local mark = redis.call('GET', KEYS[1])
if mark and mark ~= ARGV[1] and string.find(mark, ARGV[2], 1, true) == 1 then
    return 0
end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[3])
return 1
`)

	endRestartScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then
    redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3])
end
return 0
`)
)

var errRestartUnderWay = errors.New("another restart of the sandbox is under way")

// RestartMark tells the restarts of a sandbox apart: every beginning and every end
// changes it. It is empty when there was none lately.
type RestartMark string

func (m RestartMark) UnderWay() bool {
	return strings.HasPrefix(string(m), underWayPrefix)
}

// BeginRestart marks the sandbox's newest snapshot as one its restart is about to
// start, until EndRestart or for ttl. It fails while another restart has the mark. The
// mark can be set even so when it fails for any other reason: the same restartID begins
// again, or ends it.
func (c *SnapshotCache) BeginRestart(ctx context.Context, teamID uuid.UUID, sandboxID string, restartID uuid.UUID, ttl time.Duration) error {
	keys := []string{restartKey(teamID, sandboxID)}
	began, err := beginRestartScript.Run(ctx, c.redis, keys, underWayPrefix+restartID.String(), underWayPrefix, ttl.Milliseconds()).Int()
	if err != nil {
		return fmt.Errorf("mark the restart of a sandbox: %w", err)
	}
	if began == 0 {
		return errRestartUnderWay
	}

	return nil
}

// EndRestart changes nothing unless restartID has the mark.
func (c *SnapshotCache) EndRestart(ctx context.Context, teamID uuid.UUID, sandboxID string, restartID uuid.UUID) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restartEndTimeout)
	defer cancel()

	return endRestartScript.Run(ctx, c.redis, []string{restartKey(teamID, sandboxID)}, underWayPrefix+restartID.String(), endedPrefix+restartID.String(), endedRestartTTL.Milliseconds()).Err()
}

func (c *SnapshotCache) LastRestart(ctx context.Context, teamID uuid.UUID, sandboxID string) (RestartMark, error) {
	mark, err := c.redis.Get(ctx, restartKey(teamID, sandboxID)).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return "", fmt.Errorf("read the restart mark of a sandbox: %w", err)
	}

	return RestartMark(mark), nil
}

func restartKey(teamID uuid.UUID, sandboxID string) string {
	return redis_utils.CreateKey(restartKeyPrefix, teamID.String(), sandboxID)
}

func (c *SnapshotCache) Close(ctx context.Context) error {
	return c.cache.Close(ctx)
}
