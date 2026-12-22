package templatecache

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	sqlcdb "github.com/e2b-dev/infra/packages/api/internal/db/client"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/cache"
	"github.com/e2b-dev/infra/packages/shared/pkg/clusters"
	"github.com/e2b-dev/infra/packages/shared/pkg/postgres/dberrors"
)

const (
	buildCacheTTL             = 5 * time.Minute
	buildCacheRefreshInterval = 1 * time.Minute

	buildCacheKeyPrefix = "template:build"
)

type TemplateBuildInfo struct {
	TeamID      uuid.UUID              `json:"team_id"`
	TemplateID  string                 `json:"template_id"`
	BuildStatus types.BuildStatusGroup `json:"build_status"`
	Reason      types.BuildReason      `json:"reason"`

	ClusterID uuid.UUID `json:"cluster_id"`
	NodeID    *string   `json:"node_id,omitempty"`
}

var ErrTemplateBuildInfoNotFound = errors.New("template build info not found")

type TemplatesBuildCache struct {
	cache *cache.RedisCache[TemplateBuildInfo]
	db    *sqlcdb.Client
}

func NewTemplateBuildCache(db *sqlcdb.Client, redisClient redis.UniversalClient) *TemplatesBuildCache {
	rc := cache.NewRedisCache[TemplateBuildInfo](cache.RedisConfig[TemplateBuildInfo]{
		TTL:             buildCacheTTL,
		RefreshInterval: buildCacheRefreshInterval,
		RedisClient:     redisClient,
		RedisPrefix:     buildCacheKeyPrefix,
	})

	return &TemplatesBuildCache{
		cache: rc,
		db:    db,
	}
}

func (c *TemplatesBuildCache) Invalidate(ctx context.Context, buildID uuid.UUID) {
	c.cache.Delete(ctx, buildID.String())
}

// Get returns the build if it belongs to the template. The template is compared
// here and not in the query, because a cached entry does not run the query.
func (c *TemplatesBuildCache) Get(ctx context.Context, buildID uuid.UUID, templateID string) (TemplateBuildInfo, error) {
	info, err := c.cache.GetOrSet(ctx, buildID.String(), c.fetchFromDB(buildID))
	if err != nil {
		return TemplateBuildInfo{}, err
	}

	if info.TemplateID != templateID {
		return TemplateBuildInfo{}, ErrTemplateBuildInfoNotFound
	}

	return info, nil
}

func (c *TemplatesBuildCache) Close(ctx context.Context) error {
	return c.cache.Close(ctx)
}

// fetchFromDB returns a callback that fetches the build from the database.
func (c *TemplatesBuildCache) fetchFromDB(buildID uuid.UUID) func(context.Context, string) (TemplateBuildInfo, error) {
	return func(ctx context.Context, _ string) (TemplateBuildInfo, error) {
		build, err := c.db.GetTemplateBuildByID(ctx, buildID)
		if err != nil {
			if dberrors.IsNotFoundError(err) {
				return TemplateBuildInfo{}, ErrTemplateBuildInfoNotFound
			}

			return TemplateBuildInfo{}, fmt.Errorf("failed to get template build '%s': %w", buildID, err)
		}

		return TemplateBuildInfo{
			TeamID:      build.TeamID,
			TemplateID:  build.TemplateID,
			BuildStatus: build.StatusGroup,
			Reason:      build.Reason,
			ClusterID:   clusters.WithClusterFallback(build.ClusterID),
			NodeID:      build.ClusterNodeID,
		}, nil
	}
}
