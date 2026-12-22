package orchestrator

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/storageopts"
)

func TestForkDoesNotPublishSnapshot(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	f := newKindFixture(t, nil)
	q := f.db.SqlcClient
	list := queries.ListTeamSnapshotTemplatesParams{
		TeamID: f.sbx.TeamID, CursorTime: time.Now().Add(time.Hour), PageLimit: 10,
	}

	checkpoint, err := f.o.CreateForkCheckpoint(ctx, f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)
	require.NotNil(t, checkpoint.Build)
	require.Equal(t, checkpoint.BuildID, checkpoint.Build.ID)
	require.NotEmpty(t, checkpoint.EnvID)
	require.NotEqual(t, f.sbx.BaseTemplateID, checkpoint.EnvID)
	request := f.client.lastRequest(t)
	require.Equal(t, checkpoint.BuildID.String(), request.GetBuildId())
	require.Equal(t, map[string]string{storageopts.ObjectMetadataTemplateID: checkpoint.EnvID}, request.GetMetadata())
	rows, err := q.ListTeamSnapshotTemplates(ctx, list)
	require.NoError(t, err)
	require.Empty(t, rows)
	require.Equal(t, &checkpoint.EnvID, checkpoint.Build.EnvID)
	require.NotNil(t, checkpoint.Build.FinishedAt)
	_, err = q.GetLastSnapshot(ctx, f.sbx.SandboxID)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	requirePrivateForkRows(t, f.db, f.sbx.SandboxID, 1)
	_, err = q.GetTemplateById(ctx, checkpoint.EnvID)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	for _, tag := range []*string{nil, new(checkpoint.BuildID.String())} {
		_, err = q.GetTemplateWithBuildByTag(ctx, queries.GetTemplateWithBuildByTagParams{
			TemplateID: checkpoint.EnvID, Tag: tag,
		})
		require.ErrorIs(t, err, pgx.ErrNoRows)
	}

	second, err := f.o.CreateForkCheckpoint(ctx, f.sbx.TeamID, f.sbx.SandboxID)
	require.NoError(t, err)
	require.NotEqual(t, checkpoint.EnvID, second.EnvID)
	require.NotEqual(t, checkpoint.BuildID, second.BuildID)
	require.Equal(t, second.EnvID, f.client.lastRequest(t).GetMetadata()[storageopts.ObjectMetadataTemplateID])
	requirePrivateForkRows(t, f.db, f.sbx.SandboxID, 2)

	// A paused child still points at the first fork, even after the parent moved on.
	testutils.UpsertTestSnapshot(t, ctx, f.db, id.Generate(), "child", f.sbx.TeamID, checkpoint.EnvID)
	child, err := q.GetLastSnapshot(ctx, "child")
	require.NoError(t, err)
	require.Equal(t, checkpoint.EnvID, child.Snapshot.BaseEnvID)

	// A later explicit unnamed snapshot stays visible and cannot move the fork.
	explicit, err := f.o.CreateSnapshotTemplate(ctx, f.sbx.TeamID, f.sbx.SandboxID, SnapshotTemplateOpts{Tag: id.DefaultTag})
	require.NoError(t, err)
	rows, err = q.ListTeamSnapshotTemplates(ctx, list)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, explicit.BuildID, rows[0].BuildID)
	require.Equal(t, map[string]string{storageopts.ObjectMetadataTemplateID: explicit.TemplateID}, f.client.lastRequest(t).GetMetadata())
	require.NotEqual(t, explicit.BuildID, checkpoint.BuildID)

	p := queries.GetForkBuildParams{
		ForkEnvID: child.Snapshot.BaseEnvID,
		TeamID:    f.sbx.TeamID,
		SandboxID: f.sbx.SandboxID,
		BuildID:   checkpoint.BuildID,
	}
	pinned, err := q.GetForkBuild(ctx, p)
	require.NoError(t, err)
	require.Equal(t, checkpoint.BuildID, pinned.ID)

	other := p
	other.ForkEnvID = second.EnvID
	_, err = q.GetForkBuild(ctx, other)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	other = p
	other.ClusterID = new(uuid.New())
	_, err = q.GetForkBuild(ctx, other)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	other = p
	other.TeamID = uuid.New()
	_, err = q.GetForkBuild(ctx, other)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	other = p
	other.SandboxID = "other"
	_, err = q.GetForkBuild(ctx, other)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	other = p
	other.BuildID = explicit.BuildID
	_, err = q.GetForkBuild(ctx, other)
	require.ErrorIs(t, err, pgx.ErrNoRows)
}

func TestForkBuildReplayKeepsOnePrivateAssignment(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	db := testutils.SetupDatabase(t)
	q := db.SqlcClient
	team := testutils.CreateTestTeam(t, db)
	base := testutils.CreateTestTemplate(t, db, team)
	source := testutils.CreateTestBuild(t, ctx, db, base, types.BuildStatusGroupReady)
	require.NoError(t, q.TestsRawSQL(ctx, `
		UPDATE public.env_builds SET cpu_model_name = 'source-cpu', max_ram_mb = 4096, max_vcpu = 4 WHERE id = $1`, source))
	params := queries.CreateForkBuildParams{
		ForkEnvID: id.Generate(), TeamID: team, SandboxID: "parent", BuildID: uuid.New(),
		ClusterID: new(uuid.New()), OriginNodeID: new("node-1"), SourceBuildID: source,
		KernelVersion: "6.1.0", FirecrackerVersion: "1.4.0", EnvdVersion: new("v1.0.0"),
		Vcpu: 2, RamMb: 1024, StartMemoryMb: new(int64(2048)),
	}
	// A lost commit reply can make the pool repeat the same insert.
	for range 2 {
		row, err := q.CreateForkBuild(ctx, params)
		require.NoError(t, err)
		require.Equal(t, params.BuildID, row.BuildID)
		require.Equal(t, new(int64(4096)), row.MaxRamMb)
	}
	requirePrivateForkRows(t, db, params.SandboxID, 1)

	key := queries.GetForkBuildParams{
		ForkEnvID: params.ForkEnvID, BuildID: params.BuildID, TeamID: team,
		SandboxID: params.SandboxID, ClusterID: params.ClusterID,
	}
	_, err := q.GetForkBuild(ctx, key)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	require.NoError(t, q.FinishForkBuild(ctx, queries.FinishForkBuildParams{
		ForkEnvID: key.ForkEnvID, BuildID: key.BuildID,
	}))
	build, err := q.GetForkBuild(ctx, key)
	require.NoError(t, err)
	require.Equal(t, new("source-cpu"), build.CpuModelName)
	require.Equal(t, new(int64(4)), build.MaxVcpu)
	require.Equal(t, new(int64(4096)), build.MaxRamMb)
	require.Equal(t, params.StartMemoryMb, build.StartMemoryMb)
	require.Equal(t, params.OriginNodeID, build.ClusterNodeID)
	require.False(t, build.FilesystemOnly)
}
