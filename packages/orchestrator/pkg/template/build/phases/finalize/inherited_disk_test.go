//go:build linux

package finalize

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/buildcontext"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
)

func TestWarnInheritedDisk(t *testing.T) {
	t.Parallel()

	for _, requested := range []bool{true, false} {
		core, logs := observer.New(zapcore.WarnLevel)
		ppb := &PostProcessingBuilder{BuildContext: buildcontext.BuildContext{DiskWriteback: requested}, logger: logger.NewTracedLoggerFromCore(core)}

		ppb.warnInheritedDisk(t.Context(), metadata.Template{DiskWriteback: requested})
		assert.Zero(t, logs.Len(), "the guest has the requested mode")

		ppb.warnInheritedDisk(t.Context(), metadata.Template{DiskWriteback: !requested})
		if assert.Equal(t, 1, logs.Len()) {
			fields := logs.All()[0].ContextMap()
			assert.Equal(t, requested, fields["requested_disk_writeback"])
			assert.Equal(t, !requested, fields["disk_writeback"])
		}
	}
}
