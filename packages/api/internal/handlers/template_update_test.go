package handlers

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/testutils"
	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

func TestPatchTemplateConcurrentPromotion(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		otherTeam bool
		rollback  bool
		remove    bool
		status    int
	}{
		{name: "same template", status: http.StatusOK},
		{name: "another team wins", otherTeam: true, status: http.StatusConflict},
		{name: "another team rolls back", otherTeam: true, rollback: true, status: http.StatusOK},
		{name: "another team wins and drops the name", otherTeam: true, remove: true, status: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := t.Context()
			env := newV3TemplatesIdempotency(t, v3TemplatesIdempotencyOptions{})
			teamID, header := env.apiKeyTeam(t, "")
			slug := testutils.GetTeamSlug(t, ctx, env.db, teamID)
			templateID := testutils.CreateTestTemplate(t, env.db, teamID)
			testutils.CreateTestTemplateAliasWithName(t, env.db, templateID, "base", &slug)
			claimant := templateID
			if tc.otherTeam {
				claimant = testutils.CreateTestTemplate(t, env.db, testutils.CreateTestTeam(t, env.db))
			}

			var wg sync.WaitGroup
			defer wg.Wait()
			claim, tx, err := env.db.SqlcClient.WithTx(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			require.NoError(t, claim.CreateTemplateAlias(ctx, queries.CreateTemplateAliasParams{Alias: "base", TemplateID: claimant}))

			req := httptest.NewRequestWithContext(ctx, http.MethodPatch, "/templates/base", strings.NewReader(`{"public":true}`))
			req.Header = header
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			wg.Go(func() { env.router.ServeHTTP(w, req) })
			waitForBlockedBy(t, env.db, int(tx.Conn().PgConn().PID()))

			var removeErr error
			if tc.remove {
				wg.Go(func() { removeErr = removeAliasesAfterCurrentWriters(ctx, env.db, claimant) })
				testutils.WaitForLockWait(t, env.db, "LockAliases")
			}

			wantOwner := claimant
			if tc.rollback || tc.remove {
				wantOwner = templateID
			}
			if tc.rollback {
				require.NoError(t, tx.Rollback(ctx))
			} else {
				require.NoError(t, tx.Commit(ctx))
			}
			wg.Wait()

			require.NoError(t, removeErr)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			owner, err := env.db.SqlcClient.GetTemplateByAlias(ctx, queries.GetTemplateByAliasParams{Alias: "base"})
			require.NoError(t, err)
			require.Equal(t, wantOwner, owner.ID)
		})
	}
}

// removeAliasesAfterCurrentWriters removes the template's aliases between two
// statements of a concurrent request: the table lock queues behind every
// statement that already writes aliases and ahead of every later one.
func removeAliasesAfterCurrentWriters(ctx context.Context, db *testutils.Database, templateID string) error {
	client, tx, err := db.SqlcClient.WithTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))

	if _, err := tx.Exec(ctx, "-- name: LockAliases \nLOCK TABLE public.env_aliases IN SHARE ROW EXCLUSIVE MODE"); err != nil {
		return err
	}
	if _, err := client.DeleteOtherTemplateAliases(ctx, templateID); err != nil {
		return err
	}

	return tx.Commit(ctx)
}
