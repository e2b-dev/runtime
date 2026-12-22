package handlers

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	authqueries "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth/queries"
	"github.com/e2b-dev/infra/packages/api/pkg/apikeys"
)

const apiKeyPublishPageSize = 1000

// PublishAPIKeys atomically queues identifiers for one active source page.
func (a *APIStore) PublishAPIKeys(ctx context.Context, after uuid.UUID) (apikeys.PublishResult, error) {
	if a.authDB == nil || a.authDB.APIKeyEventProducer == nil {
		return apikeys.PublishResult{}, errors.New("key publishing unavailable")
	}
	// The primary key gives a stable order independent of creation time.
	// Live events cover new keys that sort before the cursor.
	rows, err := a.authDB.ListActiveAPIKeys(ctx, authqueries.ListActiveAPIKeysParams{
		AfterID: after, PageSize: apiKeyPublishPageSize,
	})
	if err != nil {
		return apikeys.PublishResult{}, fmt.Errorf("list active keys failed: %w", err)
	}
	if len(rows) == 0 {
		return apikeys.PublishResult{}, nil
	}
	_, tx, err := a.authDB.WithTx(ctx)
	if err != nil {
		return apikeys.PublishResult{}, fmt.Errorf("begin key publishing failed: %w", err)
	}
	defer tx.Rollback(ctx)
	for _, row := range rows {
		if err := a.authDB.APIKeyEventProducer(ctx, tx, apikeys.Change{ProjectID: row.TeamID, KeyID: row.ID, Operation: apikeys.Created, Backfill: true}); err != nil {
			return apikeys.PublishResult{}, fmt.Errorf("enqueue key page failed: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return apikeys.PublishResult{}, fmt.Errorf("commit key page failed: %w", err)
	}
	result := apikeys.PublishResult{Queued: len(rows)}
	if len(rows) == apiKeyPublishPageSize {
		result.NextAfter = &rows[len(rows)-1].ID
	}

	return result, nil
}
