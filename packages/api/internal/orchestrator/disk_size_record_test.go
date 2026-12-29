package orchestrator

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
)

func TestCreateSandbox_RecordsTheDiskContent(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct{ freeMB, want int64 }{
		"template build":                               {freeMB: 512, want: 30000},
		"snapshot build of a grown disk":               {freeMB: 10512, want: 20000},
		"snapshot build from before free was recorded": {want: 30512},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			o := newCreateSandboxTestOrchestrator(t)
			build := testBuild()
			build.TotalDiskSizeMb, build.FreeDiskSizeMb = new(int64(30512)), tt.freeMB
			team := testTeam()
			now := time.Now()
			sbx, apiErr := o.CreateSandbox(t.Context(), "i"+id.Generate(), uuid.NewString(), team,
				func(context.Context) (SandboxMetadata, *api.APIError) {
					return SandboxMetadata{TemplateID: "tpl", BaseTemplateID: "base-tpl", Build: build}, nil
				}, now, now.Add(time.Hour), time.Hour, false, false, sandbox.CreationMetadata{})
			require.Nil(t, apiErr)
			assert.Equal(t, tt.want, sbx.DiskContentMB)
			assert.Equal(t, int64(30512), sbx.TotalDiskSizeMB)
		})
	}
}

func TestDiskContentMB(t *testing.T) {
	t.Parallel()

	for name, tt := range map[string]struct{ totalMB, freeMB, want int64 }{
		"template build": {totalMB: 3512, freeMB: 512, want: 3000},
		"snapshot build from before the free part was recorded": {totalMB: 3512, want: 3512},
		"build whose sizes contradict each other":               {totalMB: 512, freeMB: 512, want: 512},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, diskContentMB(tt.totalMB, tt.freeMB))
		})
	}
}
