//go:build linux

package finalize

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/proxy"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/guest"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/buildcontext"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/layer"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/phases"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

type testBaseSource struct {
	buildcontext.BaseSource

	readyErr error
}

func (s testBaseSource) Boot(_ context.Context, _ *sandbox.Factory, _ sbxtemplate.Template, _ *sandbox.Config, runtime sandboxtypes.RuntimeMetadata, _ time.Time) (*sandbox.Sandbox, error) {
	return &sandbox.Sandbox{Metadata: &sandbox.Metadata{Runtime: runtime}}, nil
}

func (s testBaseSource) Ready(context.Context, *proxy.SandboxProxy, string, metadata.Context) error {
	return s.readyErr
}

func TestFinalizeBaseSource(t *testing.T) {
	t.Parallel()
	ppb := &PostProcessingBuilder{}
	require.IsType(t, &layer.CreateSandbox{}, ppb.sandboxCreator(&sandbox.Config{}))
	ppb.Config.Guest = resumingProfile{guest.Default()}
	require.IsType(t, &layer.ResumeSandbox{}, ppb.sandboxCreator(&sandbox.Config{}))

	probeErr := errors.New("base probe failed")
	ppb.Source = testBaseSource{readyErr: probeErr}
	ppb.Template.BuildID = "output"
	ppb.Config.TeamID = "project"
	creator := ppb.sandboxCreator(&sandbox.Config{})
	require.IsType(t, &layer.BaseSandbox{}, creator)
	sbx, err := creator.Sandbox(t.Context(), &layer.LayerExecutor{BuildContext: ppb.BuildContext}, nil)
	require.NoError(t, err)
	require.Equal(t, "output", sbx.Runtime.BuildID)
	require.Equal(t, "project", sbx.Runtime.TeamID)
	require.NotEmpty(t, sbx.Runtime.SandboxID)

	_, err = ppb.postProcessingFn(logger.NewNopLogger())(t.Context(), sbx, metadata.Template{})
	require.ErrorIs(t, err, probeErr)
	require.Nil(t, phases.UnwrapPhaseBuildError(err))
}
