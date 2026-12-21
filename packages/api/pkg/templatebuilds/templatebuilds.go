// Package templatebuilds runs template builds for a binary built on the api,
// for a team the caller names, as the REST template build API does. The
// caller has verified that it may act for the team: the builds check no team
// permissions, except that they refuse a banned or blocked team for a build
// request, a file upload and a build start, and serve it for a build status
// and a template delete.
package templatebuilds

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

// Service builds the templates of a team. Every error is a
// *httperror.APIError (package
// github.com/e2b-dev/infra/packages/shared/pkg/apierrors/httperror) carrying
// the REST status code and the client message. Its Err wraps ErrTeamBlocked,
// ErrTemplateNotFound or ErrBuildNotFound for those refusals.
type Service interface {
	// RequestBuild registers a waiting build, of a new template when
	// req.TemplateID is empty. A keyed retry answers the recorded result,
	// with an Err that wraps ErrTemplateNotFound when the recorded Err did.
	RequestBuild(ctx context.Context, teamID uuid.UUID, req RequestBuildRequest) (Build, error)
	// InitFileUpload returns where to upload the files with the given hash
	// for a build step, or that they are already present.
	InitFileUpload(ctx context.Context, teamID uuid.UUID, templateID, hash string) (FileUpload, error)
	// StartBuild starts a waiting build and cancels the template's other
	// running builds.
	StartBuild(ctx context.Context, teamID uuid.UUID, templateID string, buildID uuid.UUID, req StartBuildRequest) error
	// GetBuildStatus answers a failure that names no build step with a
	// generic message, as such a failure is not the template's.
	GetBuildStatus(ctx context.Context, teamID uuid.UUID, templateID string, buildID uuid.UUID) (BuildStatus, error)
	// DeleteTemplate soft-deletes a template of the team. A template of the
	// team that is already deleted is no error. A template that a running,
	// pausing or snapshotting sandbox or a snapshot uses is refused with 409.
	DeleteTemplate(ctx context.Context, teamID uuid.UUID, templateID string) error
}

// ErrTeamBlocked marks a build request, file upload or build start refused
// because the team is banned or blocked.
var ErrTeamBlocked = errors.New("team blocked")

// ErrTemplateNotFound marks a template that is not a template of the team.
var ErrTemplateNotFound = errors.New("template not found")

// ErrBuildNotFound marks a build that is not a build of the template.
var ErrBuildNotFound = errors.New("template build not found")

// ErrBuildAlreadyStarted distinguishes a lost start claim on an in-progress or
// ready build from a superseded or cancelled build.
var ErrBuildAlreadyStarted = errors.New("template build already started")

type RequestBuildRequest struct {
	// Key is the team's idempotency key, with the format of the REST
	// Idempotency-Key header and at most 240 characters: a retry with the
	// same key and request answers the recorded result. Empty requests the
	// build without idempotency.
	Key        string
	TemplateID string
	// CPUCount and MemoryMB are nil for the team's defaults.
	CPUCount *int32
	MemoryMB *int32
}

type Build struct {
	TemplateID string
	BuildID    uuid.UUID
	Status     Status
}

type FileUpload struct {
	Present bool
	// URL is empty when the files are present.
	URL     string
	Headers map[string]string
}

// StartBuildRequest names exactly one of FromImage and FromTemplate.
type StartBuildRequest struct {
	FromImage string
	// FromTemplate is a template reference, as the REST fromTemplate field
	// takes it.
	FromTemplate string
	Steps        []Step
	StartCmd     string
	ReadyCmd     string
	Force        bool
}

type Step struct {
	Type      string
	Args      []string
	Force     *bool
	FilesHash *string
}

type BuildStatus struct {
	TemplateID string
	BuildID    uuid.UUID
	Status     Status
	// Reason is nil when the build has none.
	Reason *Reason
}

type Reason struct {
	Message string
	// Step is empty when the reason names no build step.
	Step string
}

type Status string

const (
	StatusWaiting  Status = "waiting"
	StatusBuilding Status = "building"
	StatusReady    Status = "ready"
	StatusError    Status = "error"
)
