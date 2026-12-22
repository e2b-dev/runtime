package team

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/api/internal/authservice"
	authdb "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth"
	authqueries "github.com/e2b-dev/infra/packages/api/internal/db/pkg/auth/queries"
	"github.com/e2b-dev/infra/packages/api/pkg/apikeys"
	"github.com/e2b-dev/infra/packages/shared/pkg/keys"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

type CreateAPIKeyResponse struct {
	*authqueries.TeamApiKey

	RawAPIKey string
}

func CreateAPIKey(ctx context.Context, authDB *authdb.Client, teamID uuid.UUID, createdBy *uuid.UUID, name string) (CreateAPIKeyResponse, error) {
	teamApiKey, err := keys.GenerateKey(keys.ApiKeyPrefix)
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when generating team API key", err)

		return CreateAPIKeyResponse{}, fmt.Errorf("error when generating team API key: %w", err)
	}

	params := authqueries.CreateTeamAPIKeyParams{
		TeamID:           teamID,
		CreatedBy:        createdBy,
		ApiKeyHash:       teamApiKey.HashedValue,
		ApiKeyPrefix:     teamApiKey.Masked.Prefix,
		ApiKeyLength:     int32(teamApiKey.Masked.ValueLength),
		ApiKeyMaskPrefix: teamApiKey.Masked.MaskedValuePrefix,
		ApiKeyMaskSuffix: teamApiKey.Masked.MaskedValueSuffix,
		Name:             name,
	}
	var apiKey authqueries.TeamApiKey
	if producer := authDB.APIKeyEventProducer; producer != nil {
		apiKey, err = createAPIKeyWithEvent(ctx, authDB, params, producer)
	} else {
		apiKey, err = authDB.CreateTeamAPIKey(ctx, params)
	}
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when creating API key", err)

		return CreateAPIKeyResponse{}, fmt.Errorf("error when creating API key: %w", err)
	}

	return CreateAPIKeyResponse{
		TeamApiKey: &apiKey,
		RawAPIKey:  teamApiKey.PrefixedRawValue,
	}, nil
}

func DeleteAPIKey(ctx context.Context, authDB *authdb.Client, authService authservice.Service, teamID uuid.UUID, apiKeyID uuid.UUID) (bool, error) {
	params := authqueries.DeleteTeamAPIKeyParams{ID: apiKeyID, TeamID: teamID}
	var hashes []string
	var err error
	if producer := authDB.APIKeyEventProducer; producer != nil {
		hashes, err = deleteAPIKeyWithEvent(ctx, authDB, params, producer)
	} else {
		hashes, err = authDB.DeleteTeamAPIKey(ctx, params)
	}
	if err != nil {
		telemetry.ReportCriticalError(ctx, "error when deleting API key", err)

		return false, fmt.Errorf("error when deleting API key: %w", err)
	}

	// Invalidate the auth cache so the deleted key stops authenticating
	// immediately instead of after the cache TTL expires.
	for _, hash := range hashes {
		authService.InvalidateAPIKeyCache(ctx, hash)
	}

	return len(hashes) > 0, nil
}

func createAPIKeyWithEvent(ctx context.Context, db *authdb.Client, params authqueries.CreateTeamAPIKeyParams, producer apikeys.EventProducer) (authqueries.TeamApiKey, error) {
	q, tx, err := db.WithTx(ctx)
	if err != nil {
		return authqueries.TeamApiKey{}, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	project, err := q.LockManagedTeam(ctx, params.TeamID)
	if err != nil {
		return authqueries.TeamApiKey{}, err
	}
	if project.DeletedAt != nil {
		return authqueries.TeamApiKey{}, errors.New("cannot create API key for deleted team")
	}
	key, err := q.CreateTeamAPIKey(ctx, params)
	if err != nil {
		return authqueries.TeamApiKey{}, err
	}
	if err := producer(ctx, tx, apikeys.Change{ProjectID: params.TeamID, KeyID: key.ID, Operation: apikeys.Created}); err != nil {
		return authqueries.TeamApiKey{}, err
	}

	return key, tx.Commit(ctx)
}

func deleteAPIKeyWithEvent(ctx context.Context, db *authdb.Client, params authqueries.DeleteTeamAPIKeyParams, producer apikeys.EventProducer) ([]string, error) {
	q, tx, err := db.WithTx(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	hashes, err := q.DeleteTeamAPIKey(ctx, params)
	if err != nil {
		return nil, err
	}
	if len(hashes) > 0 {
		if err := producer(ctx, tx, apikeys.Change{ProjectID: params.TeamID, KeyID: params.ID, Operation: apikeys.Revoked}); err != nil {
			return nil, err
		}
	}

	return hashes, tx.Commit(ctx)
}
