package handlers

import (
	"bytes"
	"context"
	"slices"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/db/queries"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
)

const sandboxDataDeletionTeamsPage = 500

// SandboxDataDeletionTeams reads on the read replica where the API has one:
// lag there only delays the pass's first sight of a team.
func (a *APIStore) SandboxDataDeletionTeams(ctx context.Context, clusterID, after uuid.UUID) ([]uuid.UUID, error) {
	if clusterID == consts.LocalClusterID {
		return a.sqlcReadDB.ListOwnClusterTeamIDs(ctx, queries.ListOwnClusterTeamIDsParams{AfterID: after, BatchSize: sandboxDataDeletionTeamsPage})
	}

	teams, err := a.sqlcReadDB.ListClusterTeamIDs(ctx, clusterID)
	if err != nil {
		return nil, err
	}

	// The statement returns every team of the cluster. PostgreSQL orders IDs
	// by their bytes.
	return slices.DeleteFunc(teams, func(id uuid.UUID) bool { return bytes.Compare(id[:], after[:]) <= 0 }), nil
}

// SandboxDataDeletionRecords reads on the read replica too: lag there only
// delays the pass's first sight of a deleted record.
func (a *APIStore) SandboxDataDeletionRecords(ctx context.Context, page queries.ListSandboxRecordsPageParams) ([]queries.ListSandboxRecordsPageRow, error) {
	return a.sqlcReadDB.ListSandboxRecordsPage(ctx, page)
}
