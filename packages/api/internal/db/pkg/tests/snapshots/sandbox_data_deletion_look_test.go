package snapshots

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

func TestLookAtDeletedSandboxRecords(t *testing.T) {
	t.Parallel()

	type look = queries.LookAtDeletedSandboxRecordsRow

	db := testutils.SetupDatabase(t)
	exec := func(sql string, args ...any) {
		t.Helper()

		require.NoError(t, db.SqlcClient.TestsRawSQL(t.Context(), sql, args...))
	}

	// Each column gets a value of its own, so that a case tells them apart.
	createdAt := time.Date(2026, 1, 2, 10, 0, 0, 0, time.UTC)
	savedAt, savedAgainAt := createdAt.Add(time.Hour), createdAt.Add(2*time.Hour)
	deletedAt, projectDeletedAt := createdAt.Add(3*time.Hour), createdAt.Add(4*time.Hour)
	recordCluster, teamCluster := uuid.New(), uuid.New()

	teamID := testutils.CreateTestTeam(t, db)
	exec(`UPDATE public.teams SET cluster_id = $2 WHERE id = $1`, teamID, teamCluster)
	baseID := testutils.CreateTestTemplate(t, db, teamID)

	// Only teamID's team is on a cluster.
	sandbox := func(team uuid.UUID, base string) look {
		t.Helper()

		sandboxID := "sandbox-" + uuid.NewString()
		save := saveParams(team, base, sandboxID, uuid.New())
		save.ClusterID = &recordCluster
		saved, err := db.SqlcClient.UpsertSnapshot(t.Context(), save)
		require.NoError(t, err)
		exec(`UPDATE public.envs SET created_at = $2 WHERE id = $1`, saved.TemplateID, createdAt)
		exec(`UPDATE public.env_builds SET created_at = $2 WHERE id = $1`, saved.BuildID, savedAt)

		return look{
			RecordID: saved.TemplateID, TeamID: team, Source: "snapshot", ClusterID: &recordCluster, CreatedAt: createdAt,
			TeamClusterID: &teamCluster, SandboxID: &sandboxID,
			Saves: 1, TaggedBuilds: 1, NewestSaveAt: pgtype.Timestamptz{Time: savedAt, Valid: true},
		}
	}

	cases := []struct {
		name string
		seed func() look
	}{
		{name: "a deleted record: its sandbox's row is stamped, it has both marks and a save after its delete", seed: func() look {
			want := sandbox(teamID, baseID)
			testutils.BeginTestForkCheckpoint(t, db, teamID, baseID, *want.SandboxID)
			exec(`INSERT INTO public.snapshot_templates (env_id, sandbox_id) VALUES ($1, $2)`, testutils.CreateTestTemplate(t, db, teamID), *want.SandboxID)
			late := testutils.UpsertTestSnapshotWithStatus(t, t.Context(), db, want.RecordID, *want.SandboxID, teamID, baseID, types.BuildStatusGroupInProgress)
			exec(`UPDATE public.env_builds SET created_at = $2 WHERE id = $1`, late.BuildID, projectDeletedAt)
			exec(`UPDATE public.envs SET deleted_at = $2 WHERE id = $1`, want.RecordID, deletedAt)
			exec(`UPDATE public.snapshots SET env_deleted_at = $2 WHERE env_id = $1`, want.RecordID, savedAgainAt)
			want.DeletedAt, want.Forked, want.Snapshotted = &deletedAt, true, true
			want.Saves, want.TaggedBuilds, want.NewestSaveAt.Time = 2, 2, projectDeletedAt

			return want
		}},
		{name: "a deleted fork's row is the mark", seed: func() look {
			want := sandbox(teamID, baseID)
			forkID, _ := testutils.CreateTestForkCheckpoint(t, db, teamID, baseID, *want.SandboxID)
			exec(`UPDATE public.envs SET deleted_at = $2 WHERE id = $1`, forkID, deletedAt)
			want.Forked = true

			return want
		}},
		{name: "a failed fork's row is the mark too", seed: func() look {
			want := sandbox(teamID, baseID)
			_, checkpointID := testutils.BeginTestForkCheckpoint(t, db, teamID, baseID, *want.SandboxID)
			require.NoError(t, db.SqlcClient.UpdateEnvBuildStatus(t.Context(), queries.UpdateEnvBuildStatusParams{
				StatusGroup: types.BuildStatusGroupFailed, BuildID: checkpointID,
			}))
			want.Forked = true

			return want
		}},
		{name: "an unfinished fork's row is the mark too", seed: func() look {
			want := sandbox(teamID, baseID)
			testutils.BeginTestForkCheckpoint(t, db, teamID, baseID, *want.SandboxID)
			want.Forked = true

			return want
		}},
		{name: "a deleted snapshot's row is the mark", seed: func() look {
			want := sandbox(teamID, baseID)
			snapshotID := testutils.CreateTestTemplate(t, db, teamID)
			exec(`INSERT INTO public.snapshot_templates (env_id, sandbox_id) VALUES ($1, $2)`, snapshotID, *want.SandboxID)
			exec(`UPDATE public.envs SET deleted_at = $2 WHERE id = $1`, snapshotID, deletedAt)
			want.Snapshotted = true

			return want
		}},
		{name: "a failed save is a save, and the newest save is the newest build", seed: func() look {
			want := sandbox(teamID, baseID)
			failed := testutils.UpsertTestSnapshotWithStatus(t, t.Context(), db, want.RecordID, *want.SandboxID, teamID, baseID, types.BuildStatusGroupFailed)
			exec(`UPDATE public.env_builds SET created_at = $2 WHERE id = $1`, failed.BuildID, savedAgainAt)
			want.Saves, want.TaggedBuilds, want.NewestSaveAt.Time = 2, 2, savedAgainAt

			return want
		}},
		{name: "a save in progress is a save too, and the newest", seed: func() look {
			want := sandbox(teamID, baseID)
			saving := testutils.UpsertTestSnapshotWithStatus(t, t.Context(), db, want.RecordID, *want.SandboxID, teamID, baseID, types.BuildStatusGroupInProgress)
			exec(`UPDATE public.env_builds SET created_at = $2 WHERE id = $1`, saving.BuildID, savedAgainAt)
			want.Saves, want.TaggedBuilds, want.NewestSaveAt.Time = 2, 2, savedAgainAt

			return want
		}},
		{name: "a save filed under another team is not counted, and only its two tags show it, as one build", seed: func() look {
			want := sandbox(teamID, baseID)
			exec(`WITH stray AS (
					INSERT INTO public.env_builds (env_id, team_id, updated_at, status_group, vcpu, ram_mb, free_disk_size_mb, firecracker_version)
					VALUES ($1, $2, now(), 'ready', 2, 512, 1024, '1.4.0')
					RETURNING id
				)
				INSERT INTO public.env_build_assignments (env_id, build_id, tag) SELECT $1, id, tag FROM stray, unnest(ARRAY['default', 'v2']) tag`,
				want.RecordID, testutils.CreateTestTeam(t, db))
			want.TaggedBuilds = 2

			return want
		}},
		{name: "a record of a deleted project", seed: func() look {
			projectID := testutils.CreateTestTeam(t, db)
			want := sandbox(projectID, testutils.CreateTestTemplate(t, db, projectID))
			exec(`UPDATE public.teams SET deleted_at = $2, is_blocked = true WHERE id = $1`, projectID, projectDeletedAt)
			want.TeamClusterID, want.TeamDeletedAt = nil, &projectDeletedAt

			return want
		}},
		{name: "a template: another source, no sandbox and no build", seed: func() look {
			templateID := testutils.CreateTestTemplate(t, db, teamID)
			exec(`UPDATE public.envs SET created_at = $2 WHERE id = $1`, templateID, createdAt)

			return look{RecordID: templateID, TeamID: teamID, Source: "template", CreatedAt: createdAt, TeamClusterID: &teamCluster}
		}},
		{name: "a record that four sandboxes name: the second was forked, the third snapshotted", seed: func() look {
			want := sandbox(teamID, baseID)
			second, third := *want.SandboxID+"-b", *want.SandboxID+"-c"
			for _, id := range []string{second, third, *want.SandboxID + "-d"} {
				testutils.CreateSnapshotRecord(t, t.Context(), db, want.RecordID, id, teamID, baseID)
			}
			testutils.CreateTestForkCheckpoint(t, db, teamID, baseID, second)
			exec(`INSERT INTO public.snapshot_templates (env_id, sandbox_id) VALUES ($1, $2)`, testutils.CreateTestTemplate(t, db, teamID), third)
			want.SandboxID, want.Forked, want.Snapshotted = nil, true, true

			return want
		}},
	}
	wants := make([]look, len(cases))
	ids := make([]string, len(cases))
	for i, tt := range cases {
		wants[i] = tt.seed()
		ids[i] = wants[i].RecordID
	}

	rows, err := db.SqlcClient.LookAtDeletedSandboxRecords(t.Context(), append([]string{ids[0]}, ids...))
	require.NoError(t, err)

	got := make(map[string]look, len(rows))
	for _, row := range rows {
		// The cases write their times in UTC.
		row.CreatedAt, row.NewestSaveAt.Time = row.CreatedAt.UTC(), row.NewestSaveAt.Time.UTC()
		for _, at := range []*time.Time{row.DeletedAt, row.TeamDeletedAt} {
			if at != nil {
				*at = at.UTC()
			}
		}
		got[row.RecordID] = row
	}
	for i, tt := range cases {
		assert.Equal(t, wants[i], got[wants[i].RecordID], tt.name)
	}
	assert.Len(t, rows, len(cases), "one row for each record, and no other")
}

// lookRecordIDs returns the IDs of the first 100 records the plan tests write.
func lookRecordIDs() []string {
	ids := make([]string, 100)
	for i := range ids {
		ids[i] = "record-" + strconv.Itoa(i+1)
	}

	return ids
}

func TestLookAtDeletedSandboxRecords_UsesItsIndexes(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, db)

	// The team's 2,000 records are a small part of all 50,000: a statement
	// that named the team would be planned to walk the team's records, and a
	// scan of the table costs more than 100 reads by ID.
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `
		WITH records AS (
			INSERT INTO public.envs (id, team_id, updated_at, source)
			SELECT 'record-' || n, $1, now(), 'snapshot' FROM generate_series(1, 2000) n
			RETURNING id
		), sandboxes AS (
			INSERT INTO public.snapshots (sandbox_id, env_id, team_id, base_env_id, sandbox_started_at, origin_node_id)
			SELECT 'sandbox-' || id, id, $1, $2, now(), 'node' FROM records
		)
		INSERT INTO public.env_builds (env_id, team_id, updated_at, status_group, vcpu, ram_mb, free_disk_size_mb, firecracker_version)
		SELECT id, $1, now(), 'ready', 2, 512, 1024, '1.4.0' FROM records`,
		teamID, testutils.CreateTestTemplate(t, db, teamID)))
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `
		INSERT INTO public.envs (id, team_id, updated_at, source)
		SELECT 'other-' || n, $1, now(), 'snapshot' FROM generate_series(1, 48000) n`,
		testutils.CreateTestTeam(t, db)))
	// 2,000 builds of other teams, each a team of its own: while one team has
	// every build, the planner finds a record's builds through the same index
	// without the team.
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `
		INSERT INTO public.env_builds (env_id, team_id, updated_at, status_group, vcpu, ram_mb, free_disk_size_mb, firecracker_version)
		SELECT 'other-' || n, gen_random_uuid(), now(), 'ready', 2, 512, 1024, '1.4.0' FROM generate_series(1, 2000) n`))
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `
		INSERT INTO public.env_build_assignments (env_id, build_id, tag)
		SELECT env_id, id, 'default' FROM public.env_builds`))
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, "ANALYZE public.envs, public.snapshots, public.env_builds, public.env_build_assignments"))

	_, tx, err := db.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	explaining := &explainingTx{Tx: tx}
	_, err = queries.New(explaining).LookAtDeletedSandboxRecords(ctx, lookRecordIDs())
	require.NoError(t, err)
	plan := strings.Join(explaining.plan, "\n")

	assert.Contains(t, plan, "envs_pkey", "finds the records by their IDs")
	assert.Contains(t, plan, "Index Cond: (id = ANY (", "and asks the index for those IDs only")
	assert.NotContains(t, plan, "idx_envs_team_", "does not walk the team's records")
	assert.Contains(t, plan, "idx_env_builds_team_env_created_id", "finds a record's builds by team and record")
	assert.Contains(t, plan, "Index Cond: ((team_id = e.team_id) AND (env_id = e.id))", "one record's builds at a time")
	assert.Regexp(t, `Index Only Scan using idx_snapshots_env_id on snapshots \w+\s+Index Cond: \(env_id = e\.id\)`, plan,
		"counts the sandboxes that name a record from the index on the record, one record at a time")
	assert.Regexp(t, `Index Only Scan using idx_env_build_assignments_env_tag_created_build on env_build_assignments a\s+Index Cond: \(env_id = e\.id\)`, plan,
		"counts the builds tagged under a record from the index on the record, one record at a time")
}

func TestListMadeFromSandboxRecords(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, db)
	baseID := testutils.CreateTestTemplate(t, db, teamID)
	templateID := testutils.CreateTestTemplate(t, db, teamID)
	otherTeamsTemplateID := testutils.CreateTestTemplate(t, db, testutils.CreateTestTeam(t, db))

	cases := []struct {
		// record is the ID of a record with three saves.
		record string
		// makeFrom makes something from the middle save.
		makeFrom func(saveID uuid.UUID)

		named, hasChild bool
	}{
		{record: "tags-under-its-own-record-only", makeFrom: func(saveID uuid.UUID) {
			testutils.CreateTestBuildAssignment(t, ctx, db, "tags-under-its-own-record-only", saveID, "v1")
		}},
		{record: "a-default-tag-under-another-record", named: true, makeFrom: func(saveID uuid.UUID) {
			testutils.CreateTestBuildAssignment(t, ctx, db, baseID, saveID, "default")
			testutils.CreateTestBuildAssignment(t, ctx, db, baseID, testutils.CreateTestBuild(t, ctx, db, baseID, types.BuildStatusGroupReady), "default")
		}},
		{record: "a-tag-under-a-deleted-record", named: true, makeFrom: func(saveID uuid.UUID) {
			testutils.CreateTestBuildAssignment(t, ctx, db, templateID, saveID, "v1")
			_, err := db.SqlcClient.SoftDeleteTemplate(ctx, queries.SoftDeleteTemplateParams{TemplateID: templateID, TeamID: teamID})
			require.NoError(t, err)
		}},
		{record: "a-tag-under-another-teams-record", named: true, makeFrom: func(saveID uuid.UUID) {
			testutils.CreateTestBuildAssignment(t, ctx, db, otherTeamsTemplateID, saveID, "v1")
		}},
		{record: "a-tag-on-a-save-that-failed", named: true, makeFrom: func(saveID uuid.UUID) {
			testutils.CreateTestBuildAssignment(t, ctx, db, baseID, saveID, "v1")
			require.NoError(t, db.SqlcClient.UpdateEnvBuildStatus(ctx, queries.UpdateEnvBuildStatusParams{
				StatusGroup: types.BuildStatusGroupFailed, BuildID: saveID,
			}))
		}},
		{record: "a-child-whose-record-is-deleted", hasChild: true, makeFrom: func(saveID uuid.UUID) {
			child, err := db.SqlcClient.UpsertSnapshot(ctx, saveParams(teamID, baseID, "sandbox-"+uuid.NewString(), saveID))
			require.NoError(t, err)
			_, err = db.SqlcClient.SoftDeleteTemplate(ctx, queries.SoftDeleteTemplateParams{TemplateID: child.TemplateID, TeamID: teamID})
			require.NoError(t, err)
		}},
		{record: "a-child-whose-save-failed", hasChild: true, makeFrom: func(saveID uuid.UUID) {
			child := saveParams(teamID, baseID, "sandbox-"+uuid.NewString(), saveID)
			child.StatusGroup = types.BuildStatusGroupFailed
			_, err := db.SqlcClient.UpsertSnapshot(ctx, child)
			require.NoError(t, err)
		}},
		{record: "a-child-of-a-save-that-was-itself-made-on-a-build", hasChild: true, makeFrom: func(saveID uuid.UUID) {
			parent := testutils.CreateTestBuild(t, ctx, db, baseID, types.BuildStatusGroupReady)
			require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `UPDATE public.env_builds SET parent_build_id = $2 WHERE id = $1`, saveID, parent))
			_, err := db.SqlcClient.UpsertSnapshot(ctx, saveParams(teamID, baseID, "sandbox-"+uuid.NewString(), saveID))
			require.NoError(t, err)
		}},
		{record: "another-teams-template-built-on-its-save", hasChild: true, makeFrom: func(saveID uuid.UUID) {
			claimed, err := db.SqlcClient.ClaimPendingTemplateBuild(ctx, queries.ClaimPendingTemplateBuildParams{
				BuildUuid: testutils.CreateTestBuild(t, ctx, db, otherTeamsTemplateID, types.BuildStatusGroupPending), FromBuildID: &saveID,
			})
			require.NoError(t, err)
			require.EqualValues(t, 1, claimed)
		}},
	}
	want := make([]queries.ListMadeFromSandboxRecordsRow, len(cases))
	ids := make([]string, len(cases))
	for i, tt := range cases {
		// The oldest and the newest save have nothing made from them: a
		// statement that asks about one save of a record, or about every
		// save, then answers differently.
		save := func() uuid.UUID {
			return testutils.UpsertTestSnapshot(t, ctx, db, tt.record, "sandbox-"+tt.record, teamID, baseID).BuildID
		}
		save()
		tt.makeFrom(save())
		save()
		want[i] = queries.ListMadeFromSandboxRecordsRow{RecordID: tt.record, Named: tt.named, HasChild: tt.hasChild}
		ids[i] = tt.record
	}

	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `UPDATE public.envs SET deleted_at = now() WHERE id = ANY ($1)`, ids))
	got, err := db.SqlcClient.ListMadeFromSandboxRecords(ctx, queries.ListMadeFromSandboxRecordsParams{TeamID: teamID, RecordIds: ids})
	require.NoError(t, err)
	assert.ElementsMatch(t, want, got)

	got, err = db.SqlcClient.ListMadeFromSandboxRecords(ctx, queries.ListMadeFromSandboxRecordsParams{
		TeamID: testutils.CreateTestTeam(t, db), RecordIds: ids,
	})
	require.NoError(t, err)
	assert.Empty(t, got, "another team's ID finds none of the records")
}

func TestListMadeFromSandboxRecords_UsesItsIndexes(t *testing.T) {
	t.Parallel()

	db := testutils.SetupDatabase(t)
	ctx := t.Context()
	teamID := testutils.CreateTestTeam(t, db)

	// The 100 records have 30 builds each: asked about that many builds, the
	// planner hashes the link of every build in the table unless the statement
	// keeps it from that.
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `
		WITH records AS (
			INSERT INTO public.envs (id, team_id, updated_at, source)
			SELECT 'record-' || n, $1, now(), 'snapshot' FROM generate_series(1, 100) n
			RETURNING id
		), saves AS (
			INSERT INTO public.env_builds (env_id, team_id, updated_at, status_group, vcpu, ram_mb, free_disk_size_mb, firecracker_version)
			SELECT id, $1, now(), 'ready', 2, 512, 1024, '1.4.0' FROM records, generate_series(1, 30)
			RETURNING id, env_id
		)
		INSERT INTO public.env_build_assignments (env_id, build_id, tag)
		SELECT env_id, id, 'default' FROM saves`, teamID))
	// 57,000 other builds, each with a random parent ID, so that the index on
	// that link is not an empty one. One in six is the team's and the others
	// are each of a team of its own: the planner then expects 600 builds for
	// the 100 records, enough to prefer the hash and too few to scan the table
	// for them.
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, `
		INSERT INTO public.env_builds (env_id, team_id, updated_at, status_group, vcpu, ram_mb, free_disk_size_mb, firecracker_version, parent_build_id)
		SELECT 'other-' || n, CASE WHEN n % 6 = 0 THEN $1 ELSE gen_random_uuid() END, now(), 'ready', 2, 512, 1024, '1.4.0', gen_random_uuid()
		FROM generate_series(1, 57000) n`, teamID))
	require.NoError(t, db.SqlcClient.TestsRawSQL(ctx, "ANALYZE public.env_builds, public.env_build_assignments"))

	_, tx, err := db.SqlcClient.WithTx(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	explaining := &explainingTx{Tx: tx}
	_, err = queries.New(explaining).ListMadeFromSandboxRecords(ctx, queries.ListMadeFromSandboxRecordsParams{TeamID: teamID, RecordIds: lookRecordIDs()})
	require.NoError(t, err)
	plan := strings.Join(explaining.plan, "\n")

	assert.Contains(t, plan, "Index Cond: ((team_id = '"+teamID.String()+"'::uuid) AND (env_id = ANY (", "finds the builds by team and record")
	assert.Contains(t, plan, "idx_env_builds_parent_build_id", "finds what was made on a build by that build")
	assert.Contains(t, plan, "Index Cond: (parent_build_id = eb.id)", "one build's children at a time, not every link in the index")
	assert.Contains(t, plan, "idx_env_build_assignments_build", "finds a build's tags by the build")
	assert.Contains(t, plan, "Index Cond: (build_id = eb.id)", "one build's tags at a time")
	assert.NotContains(t, plan, "Seq Scan on env_builds", "does not scan the builds")
}
