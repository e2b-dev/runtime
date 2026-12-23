package readmodel

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth"
	authqueries "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth/queries"
	"github.com/e2b-dev/infra/packages/auth/pkg/types"
)

func GetTeamsByUser(ctx context.Context, db *authdb.Client, userID uuid.UUID) ([]*types.TeamWithDefault, error) {
	teams, err := db.GetUserTeamsWithLimits(ctx, userID)
	if err != nil {
		return nil, fmt.Errorf("error when getting default team: %w", err)
	}

	teamsWithLimits := make([]*types.TeamWithDefault, 0, len(teams))
	for _, team := range teams {
		// A deleted team keeps its memberships but must not be selectable.
		if team.DeletedAt != nil {
			continue
		}
		resolved := NewTeam(teamRow(team))
		resolved.Role = team.Role
		teamsWithLimits = append(teamsWithLimits, &types.TeamWithDefault{
			Team:      resolved,
			IsDefault: team.IsDefault,
		})
	}

	return teamsWithLimits, nil
}

// teamRow drops is_default and role, the columns a single-team lookup lacks.
// TestTeamRowCopiesEveryColumn fails when a column is left behind.
func teamRow(row authqueries.GetUserTeamsWithLimitsRow) authqueries.GetTeamByTeamIDRow {
	return authqueries.GetTeamByTeamIDRow{
		ID:                                 row.ID,
		CreatedAt:                          row.CreatedAt,
		IsBlocked:                          row.IsBlocked,
		Name:                               row.Name,
		Email:                              row.Email,
		IsBanned:                           row.IsBanned,
		BlockedReason:                      row.BlockedReason,
		ClusterID:                          row.ClusterID,
		SandboxSchedulingLabels:            row.SandboxSchedulingLabels,
		SsoOrganizationID:                  row.SsoOrganizationID,
		SsoAutoJoin:                        row.SsoAutoJoin,
		DeletedAt:                          row.DeletedAt,
		Slug:                               row.Slug,
		Shard:                              row.Shard,
		SandboxDefaultAllowPublicTraffic:   row.SandboxDefaultAllowPublicTraffic,
		SandboxDefaultExposeLocalhostPorts: row.SandboxDefaultExposeLocalhostPorts,
		MaxLengthHours:                     row.MaxLengthHours,
		ConcurrentSandboxes:                row.ConcurrentSandboxes,
		ConcurrentTemplateBuilds:           row.ConcurrentTemplateBuilds,
		MaxVcpu:                            row.MaxVcpu,
		MaxRamMb:                           row.MaxRamMb,
		DiskMb:                             row.DiskMb,
		EventsTtlDays:                      row.EventsTtlDays,
		DefaultFreeDiskSizeMb:              row.DefaultFreeDiskSizeMb,
		MaxDiskSizeMb:                      row.MaxDiskSizeMb,
		MaxFreeDiskSizeMb:                  row.MaxFreeDiskSizeMb,
		ApiTeamRpsList:                     row.ApiTeamRpsList,
		ApiTeamRpsDelete:                   row.ApiTeamRpsDelete,
		MaxSecrets:                         row.MaxSecrets,
	}
}
