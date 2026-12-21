// Package identity resolves the public API's credentials for a binary built
// on the api, with the semantics of the REST API's security schemes.
package identity

import (
	"context"

	"github.com/google/uuid"
)

// Service resolves a credential to the team it acts for. Every error is a
// *httperror.APIError (package
// github.com/e2b-dev/infra/packages/shared/pkg/apierrors/httperror) carrying
// the REST status code and the client message: 401 for a credential it
// rejects or an unknown team or membership, 403 for a banned or deleted team, and
// 500 when it cannot verify the credential.
type Service interface {
	// ResolveAPIKey resolves an X-API-Key value to its team.
	ResolveAPIKey(ctx context.Context, key string) (Team, error)
	// ResolveTeam trusts the caller to have authenticated the team ID.
	ResolveTeam(ctx context.Context, teamID uuid.UUID) (Team, error)
	// ResolveUser verifies an auth provider access token and resolves the
	// team teamID names, a UUID or a public project ID, for a member of it.
	// A token whose signature cannot be checked, because the auth
	// provider's keys are unreachable, is 401 too.
	ResolveUser(ctx context.Context, token, teamID string) (User, error)
}

type Team struct {
	ID       uuid.UUID
	APIKeyID uuid.UUID
	// Blocked is set for a team that may not create or change billable
	// resources. The REST API still serves its reads.
	Blocked       bool
	BlockedReason string
	// RemoteCluster is set for a team whose sandboxes run in a remote
	// cluster.
	RemoteCluster bool
}

type User struct {
	ID   uuid.UUID
	Team Team
	// ReadOnly is set when the user's role on the team may only read.
	ReadOnly bool
	Owner    bool
}
