package snapshotcache

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

// An older replica writes entries without the format mark, or with an earlier one,
// under the same key. The cache must refetch those from the database instead of
// serving them, serve entries that carry the mark, and keep invalidating the one
// shared key.
func TestSnapshotCacheFormatMark(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	redisClient := redis_utils.SetupInstance(t)
	c := NewSnapshotCache(db.SqlcClient, redisClient)
	key := func(id string) string { return snapshotCacheKeyPrefix + ":" + id }
	seed := func(t *testing.T, id string, info SnapshotInfo) {
		t.Helper()
		data, err := json.Marshal(info) //nolint:musttag // Snapshot rows use their Go field names in the shared cache format.
		require.NoError(t, err)
		require.NoError(t, redisClient.Set(t.Context(), key(id), data, time.Minute).Err())
	}

	for name, format := range map[string]int{
		"an entry without the mark is refetched and rewritten":     0,
		"an entry with an earlier mark is refetched and rewritten": SnapshotInfoFormat - 1,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// The database has no snapshot for it, so a refetch answers not found.
			id := fmt.Sprintf("old-format-%d", format)
			seed(t, id, SnapshotInfo{Snapshot: queries.Snapshot{SandboxID: id}, Format: format})
			_, err := c.Get(t.Context(), id)
			require.ErrorIs(t, err, ErrSnapshotNotFound)

			data, err := redisClient.Get(t.Context(), key(id)).Bytes()
			require.NoError(t, err)
			var stored SnapshotInfo
			require.NoError(t, json.Unmarshal(data, &stored)) //nolint:musttag // Snapshot rows use their Go field names in the shared cache format.
			assert.Equal(t, SnapshotInfoFormat, stored.Format)
			assert.True(t, stored.NotFound)
		})
	}

	t.Run("an entry with the mark is served", func(t *testing.T) {
		t.Parallel()

		seed(t, "current", SnapshotInfo{Snapshot: queries.Snapshot{SandboxID: "current"}, Format: SnapshotInfoFormat})
		info, err := c.Get(t.Context(), "current")
		require.NoError(t, err)
		assert.Equal(t, "current", info.Snapshot.SandboxID)
	})

	t.Run("invalidation deletes the shared key", func(t *testing.T) {
		t.Parallel()

		seed(t, "invalidated", SnapshotInfo{Snapshot: queries.Snapshot{SandboxID: "invalidated"}, Format: SnapshotInfoFormat})
		c.Invalidate(t.Context(), "invalidated")
		assert.Equal(t, int64(0), redisClient.Exists(t.Context(), key("invalidated")).Val())
		assert.Equal(t, "snapshot:last:v2", snapshotCacheKeyPrefix, "the key stays shared with older replicas")
	})
}

func TestRestartMark(t *testing.T) {
	t.Parallel()

	c := NewSnapshotCache(nil, redis_utils.SetupInstance(t))
	teamID, id := uuid.New(), "restarted"
	seen := map[RestartMark]bool{}
	read := func(underWay bool) {
		t.Helper()

		mark, err := c.LastRestart(t.Context(), teamID, id)
		require.NoError(t, err)
		assert.Equal(t, underWay, mark.UnderWay())
		assert.False(t, seen[mark], "every beginning and every end changes the mark")
		seen[mark] = true
	}

	read(false)
	for range 2 {
		restart, other := uuid.New(), uuid.New()
		require.NoError(t, c.BeginRestart(t.Context(), teamID, id, restart, time.Minute))
		require.NoError(t, c.BeginRestart(t.Context(), teamID, id, restart, time.Minute), "it has the mark already")
		read(true)
		require.ErrorIs(t, c.BeginRestart(t.Context(), teamID, id, other, time.Minute), errRestartUnderWay)
		require.NoError(t, c.EndRestart(t.Context(), teamID, id, other))
		require.ErrorIs(t, c.BeginRestart(t.Context(), teamID, id, other, time.Minute), errRestartUnderWay)
		require.NoError(t, c.EndRestart(t.Context(), teamID, id, restart))
		read(false)
	}

	expired, later := uuid.New(), uuid.New()
	require.NoError(t, c.BeginRestart(t.Context(), teamID, id, expired, time.Millisecond))
	require.Eventually(t, func() bool {
		return c.BeginRestart(t.Context(), teamID, id, later, time.Minute) == nil
	}, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, c.EndRestart(t.Context(), teamID, id, expired))
	read(true)
}
