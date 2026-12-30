package handlers

import (
	"context"

	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
)

// SandboxDataDeletionLook reads on the primary: a pass decides on what it
// returns, and the read replica can be behind a save, a fork or a snapshot.
func (a *APIStore) SandboxDataDeletionLook(ctx context.Context, recordIDs []string) ([]queries.LookAtDeletedSandboxRecordsRow, error) {
	return a.sqlcDB.LookAtDeletedSandboxRecords(ctx, recordIDs)
}

// SandboxDataDeletionMadeFrom reads on the primary, as the look does. It
// finds a record's builds by the team: a caller asks it only about a record
// whose look counts as many tagged builds as saves.
func (a *APIStore) SandboxDataDeletionMadeFrom(ctx context.Context, records queries.ListMadeFromSandboxRecordsParams) ([]queries.ListMadeFromSandboxRecordsRow, error) {
	return a.sqlcDB.ListMadeFromSandboxRecords(ctx, records)
}
