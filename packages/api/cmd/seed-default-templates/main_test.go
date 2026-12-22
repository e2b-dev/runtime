package main

import (
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

func TestReseedPreservesForkAndParentResumePoint(t *testing.T) {
	ctx := t.Context()
	db := testutils.SetupDatabase(t)
	t.Setenv("POSTGRES_CONNECTION_STRING", db.ConnStr())
	require.NoError(t, run(ctx))

	stale := testutils.CreateTestTemplate(t, db, e2bTeamID)
	retired := testutils.CreateTestTemplate(t, db, e2bTeamID)
	_, err := db.SqlcClient.AdminCreateDefaultTemplate(ctx, queries.AdminCreateDefaultTemplateParams{TemplateID: retired})
	require.NoError(t, err)

	const parent = "parent"
	previous := testutils.UpsertTestSnapshot(t, ctx, db, "parent-resume", parent, e2bTeamID, retired)
	forkID, buildID := testutils.CreateTestForkCheckpoint(t, db, e2bTeamID, retired, parent)
	require.NoError(t, run(ctx))

	defaults, err := db.SqlcClient.ListDefaultTemplates(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, defaults)
	for _, item := range defaults {
		require.NotEqual(t, retired, item.TemplateID)
	}

	_, err = db.SqlcClient.GetTemplateById(ctx, stale)
	require.ErrorIs(t, err, pgx.ErrNoRows)
	_, err = db.SqlcClient.GetForkBuild(ctx, queries.GetForkBuildParams{
		ForkEnvID: forkID, TeamID: e2bTeamID, SandboxID: parent, BuildID: buildID,
	})
	require.NoError(t, err)
	resume, err := db.SqlcClient.GetLastSnapshot(ctx, parent)
	require.NoError(t, err)
	require.Equal(t, previous.BuildID, resume.EnvBuild.ID)
	require.NotEqual(t, buildID, resume.EnvBuild.ID)
}
