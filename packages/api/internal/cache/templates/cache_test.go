package templatecache

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

// TestTemplateCache_InvalidateDoesNotInvalidateAliases tests that TemplateCache.Invalidate
// does NOT invalidate alias cache entries (only InvalidateAllTags does)
func TestTemplateCache_InvalidateDoesNotInvalidateAliases(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	teamSlug := testutils.GetTeamSlug(t, ctx, db, teamID)
	templateID := testutils.CreateTestTemplate(t, db, teamID)

	testutils.CreateTestTemplateAliasWithName(t, db, templateID, "alias-for-template", &teamSlug)

	cache := NewTemplateCache(db.SqlcClient, redis)
	defer cache.Close(ctx)

	// Resolve alias to populate alias cache
	info1, err := cache.ResolveAlias(ctx, "alias-for-template", teamSlug)
	require.NoError(t, err)
	require.NotNil(t, info1)

	// Verify alias key exists in Redis
	aliasKey := cache.aliasCache.cache.RedisKey(buildAliasKey(&teamSlug, "alias-for-template"))
	exists, err := redis.Exists(ctx, aliasKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), exists, "alias key should exist before template invalidation")

	// Invalidate the template (should NOT invalidate alias cache)
	cache.Invalidate(ctx, templateID, nil)

	// Alias key should still exist in Redis
	exists, err = redis.Exists(ctx, aliasKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), exists, "alias key should survive template invalidation")
}

func TestTemplateCache_InvalidateSnapshotTemplate(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	redisClient := redis_utils.SetupInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, types.BuildStatusGroupReady)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, "default")

	tc := NewTemplateCache(db.SqlcClient, redisClient)
	defer tc.Close(ctx)

	_, _, err := tc.Get(ctx, templateID, nil, teamID, consts.LocalClusterID)
	require.NoError(t, err)
	_, err = tc.GetMetadata(ctx, templateID)
	require.NoError(t, err)

	infoKey := tc.cache.RedisKey(buildCacheKey(templateID, id.DefaultTag))
	metaKey := tc.metadataCache.cache.RedisKey(templateID)
	require.Equal(t, int64(1), redisClient.Exists(ctx, infoKey).Val())
	require.Equal(t, int64(1), redisClient.Exists(ctx, metaKey).Val())

	tc.InvalidateSnapshotTemplate(ctx, templateID)

	assert.Zero(t, redisClient.Exists(ctx, infoKey).Val())
	assert.Zero(t, redisClient.Exists(ctx, metaKey).Val())
}

// TestTemplateCache_InvalidateAllTagsDeletesRedisEntries tests that
// InvalidateAllTags deletes Redis entries.
func TestTemplateCache_InvalidateAllTagsDeletesRedisEntries(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	redisClient := redis_utils.SetupContainerInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, types.BuildStatusGroupReady)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, "default")

	tc := NewTemplateCache(db.SqlcClient, redisClient)
	defer tc.Close(ctx)

	// Populate the cache (this backfills into Redis via the callback)
	_, _, err := tc.Get(ctx, templateID, nil, teamID, consts.LocalClusterID)
	require.NoError(t, err)

	// Verify the entry exists in Redis
	cacheKey := buildCacheKey(templateID, "default")
	redisKey := tc.cache.RedisKey(cacheKey)
	val, err := redisClient.Get(ctx, redisKey).Result()
	require.NoError(t, err)
	require.NotEmpty(t, val)

	// InvalidateAllTags should delete the entry from Redis
	keys := tc.InvalidateAllTags(ctx, templateID)
	require.NotEmpty(t, keys, "should have deleted at least one key")

	// Verify Redis entry is gone
	exists, err := redisClient.Exists(ctx, redisKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), exists, "Redis entry should be deleted after InvalidateAllTags")
}

func TestTemplateCache_Get_ClassifiesMissingDefaultTag(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, types.BuildStatusGroupReady)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, "dev")

	tc := NewTemplateCache(db.SqlcClient, redis)
	defer tc.Close(ctx)

	_, _, err := tc.Get(ctx, templateID, nil, teamID, consts.LocalClusterID)

	require.ErrorIs(t, err, ErrTemplateNotFound)

	var tagErr templateTagNotFoundError
	require.ErrorAs(t, err, &tagErr)
	assert.Equal(t, id.DefaultTag, tagErr.Tag)
}

func TestTemplateCache_Get_ExistingTagWithoutReadyBuildIsTagNotFound(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, types.BuildStatusGroupInProgress)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, "default")

	tc := NewTemplateCache(db.SqlcClient, redis)
	defer tc.Close(ctx)

	_, _, err := tc.Get(ctx, templateID, nil, teamID, consts.LocalClusterID)

	require.ErrorIs(t, err, ErrTemplateNotFound)

	var tagErr templateTagNotFoundError
	require.ErrorAs(t, err, &tagErr)
	assert.Equal(t, id.DefaultTag, tagErr.Tag)
}

// TestTemplateCache_InvalidateAllTagsAlsoInvalidatesMetadata tests that
// InvalidateAllTags also invalidates the metadata cache
func TestTemplateCache_InvalidateAllTagsAlsoInvalidatesMetadata(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupContainerInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)

	tc := NewTemplateCache(db.SqlcClient, redis)
	defer tc.Close(ctx)

	// Populate metadata cache
	_, err := tc.metadataCache.Get(ctx, templateID)
	require.NoError(t, err)

	// Verify metadata key exists in Redis
	metadataKey := tc.metadataCache.cache.RedisKey(templateID)
	exists, err := redis.Exists(ctx, metadataKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(1), exists, "metadata key should exist before invalidation")

	// InvalidateAllTags should also invalidate metadata
	tc.InvalidateAllTags(ctx, templateID)

	// Metadata key should be gone
	exists, err = redis.Exists(ctx, metadataKey).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), exists, "metadata key should be deleted after InvalidateAllTags")
}

// TestTemplateCache_ResolveAliasWithMetadata tests the combined resolution
func TestTemplateCache_ResolveAliasWithMetadata(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	redis := redis_utils.SetupInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	teamSlug := testutils.GetTeamSlug(t, ctx, db, teamID)
	templateID := testutils.CreateTestTemplate(t, db, teamID)

	testutils.CreateTestTemplateAliasWithName(t, db, templateID, "meta-alias", &teamSlug)

	tc := NewTemplateCache(db.SqlcClient, redis)
	defer tc.Close(ctx)

	aliasInfo, metadata, err := tc.ResolveAliasWithMetadata(ctx, "meta-alias", teamSlug)
	require.NoError(t, err)
	require.NotNil(t, aliasInfo)
	require.NotNil(t, metadata)

	assert.Equal(t, templateID, aliasInfo.TemplateID)
	assert.Equal(t, teamID, aliasInfo.TeamID)
	assert.Equal(t, templateID, metadata.TemplateID)
	assert.Equal(t, teamID, metadata.TeamID)
	assert.Equal(t, consts.LocalClusterID, metadata.ClusterID)
}

// An older replica writes entries without the format mark under the same key. Get
// refetches such an entry from the database instead of serving it, rewrites it with
// the mark, and invalidation still reaches it.
func TestTemplateCache_RefetchesAnEntryWithoutTheFormatMark(t *testing.T) {
	t.Parallel()
	db := testutils.SetupDatabase(t)
	redisClient := redis_utils.SetupContainerInstance(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, db)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	buildID := testutils.CreateTestBuild(t, ctx, db, templateID, types.BuildStatusGroupReady)
	testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, "default")

	tc := NewTemplateCache(db.SqlcClient, redisClient)
	defer tc.Close(ctx)

	redisKey := tc.cache.RedisKey(buildCacheKey(templateID, "default"))
	stale, err := json.Marshal(TemplateInfo{ //nolint:musttag // The stale fixture uses the cache's untagged field names.
		Template: &api.Template{TemplateID: templateID, BuildID: "stale-build"},
		TeamID:   teamID,
		Tag:      "default",
	})
	require.NoError(t, err)
	require.NoError(t, redisClient.Set(ctx, redisKey, stale, time.Minute).Err())

	tmpl, _, err := tc.Get(ctx, templateID, nil, teamID, consts.LocalClusterID)
	require.NoError(t, err)
	assert.Equal(t, buildID.String(), tmpl.BuildID, "the stale entry was not served")

	data, err := redisClient.Get(ctx, redisKey).Bytes()
	require.NoError(t, err)
	var stored TemplateInfo
	require.NoError(t, json.Unmarshal(data, &stored)) //nolint:musttag // The cache uses untagged field names.
	assert.Equal(t, templateInfoFormat, stored.Format)

	require.NotEmpty(t, tc.InvalidateAllTags(ctx, templateID))
	assert.Equal(t, int64(0), redisClient.Exists(ctx, redisKey).Val())
	assert.Equal(t, "template:info", templateCacheKeyPrefix, "the key stays shared with older replicas")
}
