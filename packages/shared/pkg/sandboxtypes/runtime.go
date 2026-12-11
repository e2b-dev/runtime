// Package sandboxtypes provides execution metadata without worker resource ownership.
package sandboxtypes

import (
	"regexp"

	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
)

// SandboxType distinguishes build sandboxes from regular sandboxes.
type SandboxType string

const (
	SandboxTypeSandbox SandboxType = "sandbox"
	SandboxTypeBuild   SandboxType = "build"
)

// String returns the sandbox type as a string, defaulting to "sandbox" if empty.
func (t SandboxType) String() string {
	if t == "" {
		return string(SandboxTypeSandbox)
	}

	return string(t)
}

// EgressClass selects the configured egress DSCP for a sandbox.
type EgressClass uint8

const (
	// EgressClassSandbox is a regular, customer-facing sandbox.
	EgressClassSandbox EgressClass = iota
	// EgressClassBuild is a template-build sandbox.
	EgressClassBuild
)

func (c EgressClass) String() string {
	if c == EgressClassBuild {
		return "build"
	}

	return "sandbox"
}

// EgressClass maps build sandboxes to build traffic and defaults to regular sandbox traffic.
func (t SandboxType) EgressClass() EgressClass {
	if t == SandboxTypeBuild {
		return EgressClassBuild
	}

	return EgressClassSandbox
}

type RuntimeMetadata struct {
	TemplateID  string
	SandboxID   string
	ExecutionID string

	// TeamID is best-effort metadata; not always populated so do not use for
	// decisions or feature-flag targeting.
	TeamID string

	BuildID     string
	SandboxType SandboxType

	// Workload is what the sandbox's telemetry names as its workload. The
	// sandbox factory resolves it with ResolveWorkload.
	Workload Workload
}

// Workload names what runs a sandbox: a kind, an identifier of that kind and
// an optional revision of it.
type Workload struct {
	Type     string
	ID       string
	Revision string
}

const (
	WorkloadTypeSandbox = "sandbox"
	WorkloadTypeBuild   = "build"
)

var (
	workloadTypePattern  = regexp.MustCompile(`^[a-z][a-z0-9_]{0,31}$`)
	workloadValuePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
)

// ValidWorkloadType reports whether value is a lowercase letter followed by at
// most 31 lowercase letters, digits or underscores.
func ValidWorkloadType(value string) bool {
	return workloadTypePattern.MatchString(value)
}

// ValidWorkloadValue reports whether value can be a workload ID or revision: a
// letter or digit followed by at most 127 letters, digits, dots, underscores,
// colons or hyphens.
func ValidWorkloadValue(value string) bool {
	return workloadValuePattern.MatchString(value)
}

// ResolveWorkload returns the workload a sandbox's telemetry names. The
// requested workload applies when its type and ID are valid, with its revision
// only when that is valid too. Otherwise a build sandbox names its build and
// any other sandbox names itself, both without a revision.
func ResolveWorkload(sandboxType SandboxType, sandboxID, buildID string, requested Workload) Workload {
	if ValidWorkloadType(requested.Type) && ValidWorkloadValue(requested.ID) {
		resolved := Workload{Type: requested.Type, ID: requested.ID}
		if ValidWorkloadValue(requested.Revision) {
			resolved.Revision = requested.Revision
		}

		return resolved
	}
	if sandboxType == SandboxTypeBuild {
		return Workload{Type: WorkloadTypeBuild, ID: buildID}
	}

	return Workload{Type: WorkloadTypeSandbox, ID: sandboxID}
}

func (r RuntimeMetadata) LoggerMetadata() sbxlogger.SandboxMetadata {
	return sbxlogger.SandboxMetadata{
		SandboxID:        r.SandboxID,
		TemplateID:       r.TemplateID,
		TeamID:           r.TeamID,
		WorkloadType:     r.Workload.Type,
		WorkloadID:       r.Workload.ID,
		WorkloadRevision: r.Workload.Revision,
	}
}

// LogFields returns the identity fields for every line logged on this
// sandbox's behalf. Ids that are not populated are omitted rather than emitted
// blank.
func (r RuntimeMetadata) LogFields() []zap.Field {
	fields := make([]zap.Field, 0, 5)

	for _, f := range []struct {
		value string
		field func(string) zap.Field
	}{
		{r.SandboxID, logger.WithSandboxID},
		{r.TemplateID, logger.WithTemplateID},
		{r.TeamID, logger.WithTeamID},
		{r.BuildID, logger.WithBuildID},
		{r.ExecutionID, logger.WithExecutionID},
	} {
		if f.value != "" {
			fields = append(fields, f.field(f.value))
		}
	}

	return fields
}

// Logger returns the process logger tagged with LogFields.
func (r RuntimeMetadata) Logger() logger.Logger {
	return logger.L().With(r.LogFields()...)
}
