// Package sandboxes is the api's sandbox lifecycle for a binary built on it:
// create, kill, pause and resume with the semantics of the REST API, for a
// team the caller names. The caller has verified that it may act for the
// team: the lifecycle checks no team permissions.
package sandboxes

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Service creates, kills, pauses and resumes a team's sandboxes. Every error
// is a *httperror.APIError (package
// github.com/e2b-dev/infra/packages/shared/pkg/apierrors/httperror) carrying
// the REST status code and the client message. http.StatusNotImplemented
// marks a method the api does not implement yet.
type Service interface {
	Create(ctx context.Context, teamID uuid.UUID, req CreateSandboxRequest) (Sandbox, error)
	Kill(ctx context.Context, teamID uuid.UUID, sandboxID string) error
	Pause(ctx context.Context, teamID uuid.UUID, sandboxID string) error
	// Resume resumes a paused sandbox; a zero timeout is the REST default.
	Resume(ctx context.Context, teamID uuid.UUID, sandboxID string, timeout time.Duration) (Sandbox, error)
}

type CreateSandboxRequest struct {
	TemplateID string
	// Timeout is the sandbox's lifetime; zero is the REST default.
	Timeout  time.Duration
	Metadata map[string]string
	EnvVars  map[string]string
}

// Sandbox is a created or resumed sandbox. A field the REST API leaves out
// is empty.
type Sandbox struct {
	SandboxID          string
	TemplateID         string
	EnvdVersion        string
	EnvdAccessToken    string
	TrafficAccessToken string
	Domain             string
}
