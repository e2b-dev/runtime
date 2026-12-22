package handlers

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	dbtypes "github.com/e2b-dev/infra/packages/api/internal/db/pkg/types"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/api/internal/orchestrator"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/api/pkg/templatebuilds"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	sandboxredis "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
)

type deleteServiceFixture struct {
	buildServiceFixture

	sandboxes *sandbox.Store
}

func newDeleteServiceFixture(t *testing.T) deleteServiceFixture {
	t.Helper()

	f := newBuildServiceFixture(t)
	storage, err := sandboxredis.NewStorage(f.api.redisClient, noop.NewMeterProvider())
	require.NoError(t, err)
	go storage.Start(t.Context())
	t.Cleanup(func() { storage.Close(context.WithoutCancel(t.Context())) })
	sandboxes := sandbox.NewStore(storage, redisreservations.NewReservationStorage(f.api.redisClient, storage.Notifier()), sandbox.Callbacks{
		AsyncNewlyCreatedSandbox: func(context.Context, sandbox.Sandbox, sandbox.CreationMetadata) {},
	})
	f.api.orchestrator = orchestrator.NewTestOrchestratorWithStore(sandboxes)

	return deleteServiceFixture{buildServiceFixture: f, sandboxes: sandboxes}
}

func (f deleteServiceFixture) deleted(t *testing.T, teamID uuid.UUID, templateID string) bool {
	t.Helper()

	deleted, err := f.db.SqlcClient.IsDeletedTeamTemplate(t.Context(), queries.IsDeletedTeamTemplateParams{TemplateID: templateID, TeamID: teamID})
	require.NoError(t, err)

	return deleted
}

func (f deleteServiceFixture) runSandbox(t *testing.T, state sandbox.State, templateID string) {
	t.Helper()

	require.NoError(t, f.sandboxes.Add(t.Context(), sandbox.Sandbox{
		SandboxID:         "i" + id.Generate(),
		TemplateID:        templateID,
		ExecutionID:       uuid.NewString(),
		TeamID:            f.teamID,
		BaseTemplateID:    templateID,
		MaxInstanceLength: time.Hour,
		StartTime:         time.Now(),
		EndTime:           time.Now().Add(time.Hour),
		VCpu:              2,
		RamMB:             512,
		NodeID:            "test-node",
		State:             state,
	}, nil))
}

func TestTemplateBuildsDeleteTemplate(t *testing.T) {
	t.Parallel()

	t.Run("deletes the team's template, and a retry succeeds", func(t *testing.T) {
		t.Parallel()

		f := newDeleteServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")

		require.NoError(t, f.service.DeleteTemplate(t.Context(), f.teamID, build.TemplateID))
		assert.True(t, f.deleted(t, f.teamID, build.TemplateID))
		_, err := f.service.GetBuildStatus(t.Context(), f.teamID, build.TemplateID, build.BuildID)
		requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)

		require.NoError(t, f.service.DeleteTemplate(t.Context(), f.teamID, build.TemplateID))
	})

	t.Run("serves a blocked team", func(t *testing.T) {
		t.Parallel()

		f := newDeleteServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")
		f.block(t, f.teamID)

		require.NoError(t, f.service.DeleteTemplate(t.Context(), f.teamID, build.TemplateID))
		assert.True(t, f.deleted(t, f.teamID, build.TemplateID))
	})

	t.Run("refuses another team's template, deleted or not", func(t *testing.T) {
		t.Parallel()

		f := newDeleteServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")
		other := testutils.CreateTestTeam(t, f.db)

		err := f.service.DeleteTemplate(t.Context(), other, build.TemplateID)
		requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)
		assert.False(t, f.deleted(t, f.teamID, build.TemplateID))

		require.NoError(t, f.service.DeleteTemplate(t.Context(), f.teamID, build.TemplateID))
		err = f.service.DeleteTemplate(t.Context(), other, build.TemplateID)
		requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)

		err = f.service.DeleteTemplate(t.Context(), f.teamID, id.Generate())
		requireServiceRefusal(t, err, http.StatusNotFound, templatebuilds.ErrTemplateNotFound)
	})

	for _, state := range []sandbox.State{sandbox.StateRunning, sandbox.StatePausing, sandbox.StateSnapshotting} {
		t.Run("refuses a template a "+string(state)+" sandbox uses", func(t *testing.T) {
			t.Parallel()

			f := newDeleteServiceFixture(t)
			build := f.requestBuild(t, f.teamID, "")
			f.runSandbox(t, state, build.TemplateID)

			err := f.service.DeleteTemplate(t.Context(), f.teamID, build.TemplateID)
			requireServiceRefusal(t, err, http.StatusConflict, nil)
			assert.False(t, f.deleted(t, f.teamID, build.TemplateID))
		})
	}

	t.Run("refuses a template a snapshot uses", func(t *testing.T) {
		t.Parallel()

		f := newDeleteServiceFixture(t)
		build := f.requestBuild(t, f.teamID, "")
		envdVersion := "v1.0.0"
		_, err := f.db.SqlcClient.UpsertSnapshot(t.Context(), queries.UpsertSnapshotParams{
			TemplateID:         id.Generate(),
			TeamID:             f.teamID,
			SandboxID:          "i" + id.Generate(),
			BaseTemplateID:     build.TemplateID,
			StartedAt:          pgtype.Timestamptz{Time: time.Now(), Valid: true},
			Vcpu:               2,
			RamMb:              2048,
			Metadata:           dbtypes.JSONBStringMap{},
			KernelVersion:      "6.1.0",
			FirecrackerVersion: "1.4.0",
			EnvdVersion:        &envdVersion,
			OriginNodeID:       "test-node",
			StatusGroup:        dbtypes.BuildStatusGroupReady,
		})
		require.NoError(t, err)

		err = f.service.DeleteTemplate(t.Context(), f.teamID, build.TemplateID)
		requireServiceRefusal(t, err, http.StatusConflict, nil)
		assert.False(t, f.deleted(t, f.teamID, build.TemplateID))
	})
}
