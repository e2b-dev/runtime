package template_manager

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	templatecache "github.com/e2b-dev/infra/packages/api/internal/cache/templates"
	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	templatemanagergrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
)

// failingBuilder counts the status requests it gets and answers that the build failed.
type failingBuilder struct {
	templatemanagergrpc.TemplateServiceClient

	asked atomic.Int32
}

func (b *failingBuilder) TemplateBuildStatus(context.Context, *templatemanagergrpc.TemplateStatusRequest, ...grpc.CallOption) (*templatemanagergrpc.TemplateBuildStatusResponse, error) {
	b.asked.Add(1)

	return &templatemanagergrpc.TemplateBuildStatusResponse{
		Status: templatemanagergrpc.TemplateBuildState_Failed,
		Reason: &templatemanagergrpc.TemplateBuildStatusReason{Message: "test builder"},
	}, nil
}

// A snapshot saved under a template's name is assigned to the template while
// it is in progress, so the periodic sync lists it. Its build is the
// sandbox's: the save's own request ends it, and no builder holds it.
func TestBuildStatusSync_LeavesASaveUnderATemplatesNameToItsOwnRequest(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		ofTheTemplate bool
		noRecord      bool
		age           time.Duration
		want          types.BuildStatusGroup
		asked         bool
	}{
		// The request that saves a snapshot is cut off after about 80 seconds.
		// The node can still be uploading the files after that.
		"a save younger than the limit is left in progress": {age: 2 * time.Minute, want: types.BuildStatusGroupInProgress},
		"a save left unfinished past the limit is failed":   {age: 2 * unfinishedSaveTimeout, want: types.BuildStatusGroupFailed},
		"the template's own build is asked of its builder":  {ofTheTemplate: true, want: types.BuildStatusGroupFailed, asked: true},
		"so is a build that names no record":                {ofTheTemplate: true, noRecord: true, want: types.BuildStatusGroupFailed, asked: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			db := testutils.SetupDatabase(t)
			ctx := t.Context()
			teamID := testutils.CreateTestTeam(t, db)
			templateID := testutils.CreateTestTemplate(t, db, teamID)
			var buildID uuid.UUID
			if test.ofTheTemplate {
				buildID = testutils.CreateTestBuild(t, ctx, db, templateID, types.BuildStatusGroupInProgress)
			} else {
				sandboxID := id.Generate()
				buildID = testutils.UpsertTestSnapshotWithStatus(t, ctx, db, "snapshot-"+sandboxID, sandboxID, teamID, templateID, types.BuildStatusGroupInProgress).BuildID
			}
			testutils.CreateTestBuildAssignment(t, ctx, db, templateID, buildID, id.DefaultTag)
			require.NoError(t, db.SqlcClient.TestsRawSQL(ctx,
				"UPDATE public.env_builds SET cluster_node_id = 'node-1', created_at = now() - make_interval(secs => $2) WHERE id = $1", buildID, test.age.Seconds()))
			if test.noRecord {
				require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, "UPDATE public.env_builds SET env_id = NULL WHERE id = $1", buildID))
			}

			builder := &failingBuilder{}
			buildCache := templatecache.NewTemplateBuildCache(db.SqlcClient, redis_utils.SetupInstance(t))
			t.Cleanup(func() { require.NoError(t, buildCache.Close(context.WithoutCancel(ctx))) })
			tm := &TemplateManager{
				sqlcDB:     db.SqlcClient,
				buildCache: buildCache,
				clusters: clusters.NewTestPool(clusters.NewTestBuilderCluster(consts.LocalClusterID,
					clusters.TestBuilder{Version: "0.1.0", NodeID: "node-1", Client: &clusters.GRPCClient{Template: builder}})),
				processing: map[uuid.UUID]processingBuilds{},
			}

			// The periodic sync runs for each build that this query lists.
			listed, err := db.SqlcClient.GetInProgressTemplateBuilds(ctx)
			require.NoError(t, err)
			require.Len(t, listed, 1)
			require.Equal(t, buildID, listed[0].EnvBuild.ID)

			require.NoError(t, tm.BuildStatusSync(ctx, listed[0].EnvBuild.ID, listed[0].ActiveEnv.ID, consts.LocalClusterID, listed[0].EnvBuild.ClusterNodeID))

			assert.Equal(t, test.want, testutils.GetBuildStatusGroup(t, ctx, db, buildID))
			assert.Equal(t, test.asked, builder.asked.Load() > 0)
		})
	}
}
