package snapshots

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

type explainPlanNode struct {
	NodeType         string            `json:"Node Type"`
	RelationName     string            `json:"Relation Name"`
	IndexName        string            `json:"Index Name"`
	ActualLoops      int64             `json:"Actual Loops"`
	SharedHitBlocks  int64             `json:"Shared Hit Blocks"`
	SharedReadBlocks int64             `json:"Shared Read Blocks"`
	Plans            []explainPlanNode `json:"Plans"`
}

type explainDocument struct {
	Plan explainPlanNode `json:"Plan"`
}

func planUsesIndex(node explainPlanNode, indexName string) bool {
	if node.IndexName == indexName {
		return true
	}
	for _, child := range node.Plans {
		if planUsesIndex(child, indexName) {
			return true
		}
	}

	return false
}

func maxRelationScanLoops(node explainPlanNode, relation string) int64 {
	var maxLoops int64
	if node.RelationName == relation && node.NodeType != "ModifyTable" {
		maxLoops = node.ActualLoops
	}
	for _, child := range node.Plans {
		maxLoops = max(maxLoops, maxRelationScanLoops(child, relation))
	}

	return maxLoops
}

type errExplainRow struct{ err error }

func (r errExplainRow) Scan(...any) error { return r.err }

var errExplainCaptured = errors.New("explain captured")

type upsertExplainDBTX struct {
	queries.DBTX

	planJSON string
}

func (e *upsertExplainDBTX) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	err := e.DBTX.QueryRow(ctx, "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+sql, args...).Scan(&e.planJSON)
	if err != nil {
		return errExplainRow{err: err}
	}

	return errExplainRow{err: errExplainCaptured}
}

func TestUpsertSnapshot_FixedSizeBufferReadsStayConstantWithPauseHistory(t *testing.T) {
	t.Parallel()

	client := testutils.SetupDatabase(t)
	ctx := t.Context()

	teamID := testutils.CreateTestTeam(t, client)
	baseTemplateID := testutils.CreateTestTemplate(t, client, teamID)
	sourceBuildID := testutils.CreateTestBuild(t, ctx, client, baseTemplateID, types.BuildStatusGroupReady)

	totalDiskSize := int64(1024)
	envdVersion := "v1.0.0"
	sandboxID := "sandbox-" + uuid.New().String()
	params := queries.UpsertSnapshotParams{
		TemplateID:         "test-template-" + uuid.New().String(),
		TeamID:             teamID,
		SandboxID:          sandboxID,
		BaseTemplateID:     baseTemplateID,
		StartedAt:          pgtype.Timestamptz{Time: time.Now(), Valid: true},
		Vcpu:               2,
		RamMb:              512,
		TotalDiskSizeMb:    &totalDiskSize,
		Metadata:           types.JSONBStringMap{},
		KernelVersion:      "6.1.0",
		FirecrackerVersion: "1.4.0",
		EnvdVersion:        &envdVersion,
		Config:             &types.PausedSandboxConfig{Version: types.PausedSandboxConfigVersion},
		OriginNodeID:       "node-1",
		SourceBuildID:      sourceBuildID,
		StatusGroup:        types.BuildStatusGroupReady,
	}

	// Seed unrelated builds so public.env_builds spans enough heap pages for
	// Postgres's default planner (enable_seqscan = on) to choose the partial
	// index over a sequential scan.
	otherTemplateID := testutils.CreateTestTemplate(t, client, teamID)
	require.NoError(t, client.SqlcClient.TestsRawSQL(ctx, `
		INSERT INTO public.env_builds (
			id, env_id, team_id, updated_at, status_group,
			ram_mb, vcpu, kernel_version, firecracker_version, free_disk_size_mb, version
		)
		SELECT
			gen_random_uuid(), $1, $2, now(), 'ready',
			512, 2, '6.1.0', '1.4.0', 1024, 'v2'
		FROM generate_series(1, 500)
	`, otherTemplateID, teamID))

	measureExplain := func() (sharedBuffers int64, maxBuildLoops int64, maxAssignmentLoops int64, usedPartialIndex bool) {
		t.Helper()

		require.NoError(t, client.SqlcClient.TestsRawSQL(ctx,
			"ANALYZE public.snapshots, public.env_builds, public.env_build_assignments"))

		runOnce := func() explainDocument {
			_, tx, err := client.SqlcClient.WithTx(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()

			capDB := &upsertExplainDBTX{DBTX: tx}
			_, err = queries.New(capDB).UpsertSnapshot(ctx, params)
			require.ErrorIs(t, err, errExplainCaptured)

			var docs []explainDocument
			require.NoError(t, json.Unmarshal([]byte(capDB.planJSON), &docs))
			require.Len(t, docs, 1)

			return docs[0]
		}

		_ = runOnce()
		doc := runOnce()

		return doc.Plan.SharedHitBlocks + doc.Plan.SharedReadBlocks,
			maxRelationScanLoops(doc.Plan, "env_builds"),
			maxRelationScanLoops(doc.Plan, "env_build_assignments"),
			planUsesIndex(doc.Plan, "idx_env_builds_env_max_ram_mb")
	}

	for range 5 {
		row, err := client.SqlcClient.UpsertSnapshot(ctx, params)
		require.NoError(t, err)
		params.SourceBuildID = row.BuildID
	}
	buffersAt5, buildLoopsAt5, assignLoopsAt5, usedIdxAt5 := measureExplain()

	for range 95 {
		row, err := client.SqlcClient.UpsertSnapshot(ctx, params)
		require.NoError(t, err)
		params.SourceBuildID = row.BuildID
	}
	buffersAt100, buildLoopsAt100, assignLoopsAt100, usedIdxAt100 := measureExplain()

	t.Logf("UpsertSnapshot buffers: N=5 -> %d (buildLoops=%d, assignLoops=%d, partialIdx=%v), N=100 -> %d (buildLoops=%d, assignLoops=%d, partialIdx=%v), delta=%d",
		buffersAt5, buildLoopsAt5, assignLoopsAt5, usedIdxAt5, buffersAt100, buildLoopsAt100, assignLoopsAt100, usedIdxAt100, buffersAt100-buffersAt5)

	assert.True(t, usedIdxAt100)
	assert.LessOrEqual(t, buildLoopsAt100, int64(1))
	assert.Zero(t, assignLoopsAt100)
	assert.LessOrEqual(t, buffersAt100-buffersAt5, int64(25))
}
