// Package apikeys defines optional transactional notifications for API key changes.
package apikeys

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Operation string

const (
	Created Operation = "api_key_created"
	Revoked Operation = "api_key_revoked"
)

// Change contains identifiers only; credentials must never be included in jobs.
type Change struct {
	ProjectID uuid.UUID
	KeyID     uuid.UUID
	Operation Operation
	// Backfill marks a snapshot page event so its job can yield to live changes.
	Backfill bool
}

// EventProducer writes a key change through the mutation transaction without network delivery.
type EventProducer func(context.Context, pgx.Tx, Change) error
