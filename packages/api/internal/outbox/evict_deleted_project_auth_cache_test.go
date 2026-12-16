package outbox

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivertest"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	dbmodule "github.com/e2b-dev/infra/packages/api/internal/db"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/outbox"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	sharedauth "github.com/e2b-dev/infra/packages/auth/pkg/auth"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sharedriver"
)

const testAuthTeamKeyPrefix = "auth:team"

type projectAuthCacheStub struct {
	mu        sync.Mutex
	err       error
	calls     int
	teamID    uuid.UUID
	memberIDs []uuid.UUID
	keyHashes []string
}

func (s *projectAuthCacheStub) TryInvalidateProjectAuthCache(_ context.Context, teamID uuid.UUID, memberIDs []uuid.UUID, keyHashes []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.teamID = teamID
	s.memberIDs = append([]uuid.UUID(nil), memberIDs...)
	s.keyHashes = append([]string(nil), keyHashes...)

	return s.err
}

func TestEvictDeletedProjectAuthCacheWorker(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)

	t.Run("retries with exact deleted keys on transient error and succeeds after recovery", func(t *testing.T) {
		t.Parallel()

		cacheErr := errors.New("redis unavailable")
		stub := &projectAuthCacheStub{err: cacheErr}
		worker := rivertest.NewWorker(t, riverpgxv5.New(nil), &river.Config{Schema: dbmodule.RiverSchema}, &evictDeletedProjectAuthCacheWorker{
			cache: stub,
			steps: sharedriver.NewSteps(nil, nil, sharedriver.StepsConfig{MetricPrefix: "api"}).Job(outbox.EvictDeletedProjectAuthCache{}.Kind()),
		})

		teamID := uuid.New()
		memberID := uuid.New()
		keyHash := "sha256-deleted-key"
		args := outbox.EvictDeletedProjectAuthCache{
			TeamID:    teamID,
			MemberIDs: []uuid.UUID{memberID},
			KeyHashes: []string{keyHash},
		}

		tx, err := db.SqlcClient.Pool().Begin(t.Context())
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) })

		result, err := worker.Work(t.Context(), t, tx, args, nil)
		require.ErrorIs(t, err, cacheErr)
		require.Equal(t, river.EventKindJobFailed, result.EventKind)

		stub.mu.Lock()
		stub.err = nil
		stub.mu.Unlock()

		result, err = worker.Work(t.Context(), t, tx, args, nil)
		require.NoError(t, err)
		require.Equal(t, river.EventKindJobCompleted, result.EventKind)
		assert.Equal(t, 2, stub.calls)
		assert.Equal(t, teamID, stub.teamID)
		assert.Equal(t, []uuid.UUID{memberID}, stub.memberIDs)
		assert.Equal(t, []string{keyHash}, stub.keyHashes)
	})

	t.Run("fails with retryable error when project auth cache is missing", func(t *testing.T) {
		t.Parallel()

		worker := rivertest.NewWorker(t, riverpgxv5.New(nil), &river.Config{Schema: dbmodule.RiverSchema}, &evictDeletedProjectAuthCacheWorker{
			steps: sharedriver.NewSteps(nil, nil, sharedriver.StepsConfig{MetricPrefix: "api"}).Job(outbox.EvictDeletedProjectAuthCache{}.Kind()),
		})

		tx, err := db.SqlcClient.Pool().Begin(t.Context())
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) })

		result, err := worker.Work(t.Context(), t, tx, outbox.EvictDeletedProjectAuthCache{TeamID: uuid.New()}, nil)
		require.ErrorIs(t, err, errMissingProjectAuthCache)
		require.Equal(t, river.EventKindJobFailed, result.EventKind)
	})

	t.Run("crash-after-commit recovery evicts team, member, and API key entries from Redis", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		redisClient := redis_utils.SetupInstance(t)
		authSvc, err := authservice.NewAuthService(ctx, redisClient, db.AuthDb, sharedauth.ProviderConfig{}, http.DefaultClient)
		require.NoError(t, err)
		t.Cleanup(func() { _ = authSvc.Close(context.WithoutCancel(ctx)) })

		teamID := uuid.New()
		memberID := uuid.New()
		keyHash := "deleted-api-key-hash"

		teamKey := testAuthTeamKeyPrefix + ":team-" + teamID.String()
		memberKey := testAuthTeamKeyPrefix + ":" + memberID.String() + "-" + teamID.String()
		apiKeyKey := testAuthTeamKeyPrefix + ":" + keyHash
		for _, k := range []string{teamKey, memberKey, apiKeyKey} {
			require.NoError(t, redisClient.Set(ctx, k, `{"cached":true}`, time.Minute).Err())
		}

		outboxRiver, err := New(Dependencies{
			Pool:             db.SqlcClient.Pool(),
			ProjectAuthCache: authSvc,
			Teams:            db.AuthDb,
			Config:           Config{MaxWorkers: 1, BacklogInterval: time.Second},
		})
		require.NoError(t, err)

		completed, cancelSub := outboxRiver.client.Subscribe(river.EventKindJobCompleted)
		defer cancelSub()

		require.NoError(t, outboxRiver.Start(ctx))
		t.Cleanup(func() { require.NoError(t, outboxRiver.Stop(context.WithoutCancel(ctx))) })

		enqueuer, err := river.NewClient(riverpgxv5.New(db.SqlcClient.Pool()), &river.Config{Schema: dbmodule.RiverSchema})
		require.NoError(t, err)
		inserted, err := enqueuer.Insert(ctx, outbox.EvictDeletedProjectAuthCache{
			TeamID:    teamID,
			MemberIDs: []uuid.UUID{memberID},
			KeyHashes: []string{keyHash},
		}, nil)
		require.NoError(t, err)

		select {
		case event := <-completed:
			require.Equal(t, inserted.Job.ID, event.Job.ID)
		case <-time.After(30 * time.Second):
			require.Fail(t, "evict auth cache job did not complete")
		}

		for _, k := range []string{teamKey, memberKey, apiKeyKey} {
			exists, existsErr := redisClient.Exists(ctx, k).Result()
			require.NoError(t, existsErr)
			assert.Zero(t, exists, "expected %s to be evicted", k)
		}
	})

	t.Run("old replica polling only default leaves job untouched until new replica claims it", func(t *testing.T) {
		t.Parallel()

		ctx := t.Context()
		isolatedDB := testutils.SetupDatabase(t)
		redisClient := redis_utils.SetupInstance(t)
		authSvc, err := authservice.NewAuthService(ctx, redisClient, isolatedDB.AuthDb, sharedauth.ProviderConfig{}, http.DefaultClient)
		require.NoError(t, err)
		t.Cleanup(func() { _ = authSvc.Close(context.WithoutCancel(ctx)) })

		teamID := uuid.New()
		memberID := uuid.New()
		keyHash := "rollout-api-key-hash"
		teamKey := testAuthTeamKeyPrefix + ":team-" + teamID.String()
		memberKey := testAuthTeamKeyPrefix + ":" + memberID.String() + "-" + teamID.String()
		apiKeyKey := testAuthTeamKeyPrefix + ":" + keyHash
		for _, k := range []string{teamKey, memberKey, apiKeyKey} {
			require.NoError(t, redisClient.Set(ctx, k, `{"cached":true}`, time.Minute).Err())
		}

		oldWorkers := river.NewWorkers()
		river.AddWorker(oldWorkers, &teamResourcesTeardownWorker{})
		oldReplica, err := river.NewClient(riverpgxv5.New(isolatedDB.SqlcClient.Pool()), &river.Config{
			Schema:            dbmodule.RiverSchema,
			Queues:            map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: 2}},
			Workers:           oldWorkers,
			FetchCooldown:     10 * time.Millisecond,
			FetchPollInterval: 20 * time.Millisecond,
		})
		require.NoError(t, err)
		require.NoError(t, oldReplica.Start(ctx))
		t.Cleanup(func() { require.NoError(t, oldReplica.Stop(context.WithoutCancel(ctx))) })

		enqueuer, err := river.NewClient(riverpgxv5.New(isolatedDB.SqlcClient.Pool()), &river.Config{Schema: dbmodule.RiverSchema})
		require.NoError(t, err)
		inserted, err := enqueuer.Insert(ctx, outbox.EvictDeletedProjectAuthCache{
			TeamID:    teamID,
			MemberIDs: []uuid.UUID{memberID},
			KeyHashes: []string{keyHash},
		}, nil)
		require.NoError(t, err)
		require.Equal(t, outbox.ProjectAuthEvictionQueue, inserted.Job.Queue)

		require.Never(t, func() bool {
			job, getErr := enqueuer.JobGet(ctx, inserted.Job.ID)
			if getErr != nil {
				return true
			}

			return job.Attempt != 0 || job.State != rivertype.JobStateAvailable
		}, 200*time.Millisecond, 20*time.Millisecond)

		newReplica, err := New(Dependencies{
			Pool:             isolatedDB.SqlcClient.Pool(),
			ProjectAuthCache: authSvc,
			Teams:            isolatedDB.AuthDb,
			Config:           Config{MaxWorkers: 1, BacklogInterval: time.Second},
		})
		require.NoError(t, err)

		completed, cancelSub := newReplica.client.Subscribe(river.EventKindJobCompleted)
		defer cancelSub()

		require.NoError(t, newReplica.Start(ctx))
		t.Cleanup(func() { require.NoError(t, newReplica.Stop(context.WithoutCancel(ctx))) })

		select {
		case event := <-completed:
			require.Equal(t, inserted.Job.ID, event.Job.ID)
			require.Equal(t, 1, event.Job.Attempt)
		case <-time.After(30 * time.Second):
			require.Fail(t, "new replica did not complete evict auth cache job")
		}

		for _, k := range []string{teamKey, memberKey, apiKeyKey} {
			exists, existsErr := redisClient.Exists(ctx, k).Result()
			require.NoError(t, existsErr)
			assert.Zero(t, exists, "expected %s to be evicted", k)
		}
	})
}
