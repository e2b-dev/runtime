// Package sandboxes is the api's sandbox lifecycle for a binary built on it,
// for a team the caller names, with the semantics of the REST API. The caller
// has verified that it may act for the team: the lifecycle checks no team
// permissions.
package sandboxes

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Service runs a team's sandbox lifecycle. Every error is a
// *httperror.APIError (package
// github.com/e2b-dev/infra/packages/shared/pkg/apierrors/httperror) carrying
// the REST status code and the client message.
type Service interface {
	Create(ctx context.Context, teamID uuid.UUID, req CreateSandboxRequest) (Sandbox, error)
	// Get leaves EnvdAccessToken empty.
	Get(ctx context.Context, teamID uuid.UUID, sandboxID string) (Sandbox, error)
	Kill(ctx context.Context, teamID uuid.UUID, sandboxID string) error
	Pause(ctx context.Context, teamID uuid.UUID, sandboxID string) error
	// Resume resumes a paused sandbox; a zero timeout is the REST default.
	Resume(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (Sandbox, error)
	// SetTimeout makes a running sandbox end timeout from now, capped at its
	// maximum lifetime, and returns the end time it set.
	SetTimeout(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (time.Time, error)
}

type CreateSandboxRequest struct {
	TemplateID string
	// Timeout is the sandbox's lifetime; zero is the REST default.
	Timeout  time.Duration
	Metadata map[string]string
	EnvVars  map[string]string
}

// Sandbox is a created, read or resumed sandbox. A field the REST API leaves
// out is empty.
type Sandbox struct {
	SandboxID          string
	TemplateID         string
	EnvdVersion        string
	EnvdAccessToken    string
	TrafficAccessToken string
	Domain             string
	State              State
	EndTime            time.Time
	Metadata           map[string]string
}

type State string

const (
	StateRunning State = "running"
	StatePaused  State = "paused"
)
