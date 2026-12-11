package sbxlogger

import (
	"go.uber.org/zap"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

type SandboxMetadata struct {
	SandboxID  string
	TemplateID string
	TeamID     string

	WorkloadType     string
	WorkloadID       string
	WorkloadRevision string
}

type LoggerMetadata interface {
	LoggerMetadata() SandboxMetadata
}

func (sm SandboxMetadata) LoggerMetadata() SandboxMetadata {
	return sm
}

func (sm SandboxMetadata) Fields() []zap.Field {
	fields := []zap.Field{
		logger.WithSandboxID(sm.SandboxID),
		logger.WithTemplateID(sm.TemplateID),
		logger.WithTeamID(sm.TeamID),

		// Fields for Vector, which reads these legacy names; its envID Loki
		// label comes only from envID.
		zap.String("instanceID", sm.SandboxID), //nolint:revive // read by Vector under this name
		zap.String("envID", sm.TemplateID),     //nolint:revive // read by Vector under this name
	}
	if sm.WorkloadType != "" {
		fields = append(fields,
			zap.String("workload_type", sm.WorkloadType),
			zap.String("workload_id", sm.WorkloadID),
			zap.String("workload_revision", sm.WorkloadRevision),
		)
	}

	return fields
}
