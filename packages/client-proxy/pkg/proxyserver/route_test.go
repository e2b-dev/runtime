package proxyserver

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	catalog "github.com/e2b-dev/infra/packages/shared/pkg/sandbox-catalog"
)

type stubCatalog struct {
	catalog.SandboxesCatalog

	info *catalog.SandboxInfo
	err  error
}

func (c stubCatalog) GetSandbox(context.Context, string) (*catalog.SandboxInfo, error) {
	return c.info, c.err
}

func TestLookupSandbox(t *testing.T) {
	t.Parallel()

	errRedis := errors.New("redis down")
	for name, tc := range map[string]struct {
		info    *catalog.SandboxInfo
		err     error
		want    SandboxRoute
		wantErr error
	}{
		"legacy route": {
			info: &catalog.SandboxInfo{OrchestratorIP: "10.0.0.1", ExecutionID: "exec", StartedAt: time.Now()},
			want: SandboxRoute{Address: "10.0.0.1:5007"},
		},
		"egress-router route": {
			info: &catalog.SandboxInfo{OrchestratorIP: "10.0.0.1", ExecutionID: "exec", NetworkPlacement: &catalog.NetworkPlacement{NetworkMode: catalog.NetworkModeEgressRouter}},
			want: SandboxRoute{Address: "10.0.0.1:5007"},
		},
		"full-router route": {
			info: &catalog.SandboxInfo{OrchestratorIP: "10.0.0.1", ExecutionID: "exec", NetworkPlacement: &catalog.NetworkPlacement{
				NetworkMode: catalog.NetworkModeFullRouter, IngressAddress: "10.0.0.9", IngressPort: 7443,
			}},
			want: SandboxRoute{Address: "10.0.0.9:7443", ExecutionID: "exec"},
		},
		"full-router route without its ingress": {
			info:    &catalog.SandboxInfo{OrchestratorIP: "10.0.0.1", ExecutionID: "exec", NetworkPlacement: &catalog.NetworkPlacement{NetworkMode: catalog.NetworkModeFullRouter}},
			wantErr: ErrSandboxRouteUnavailable,
		},
		"no node":       {info: &catalog.SandboxInfo{}, wantErr: ErrSandboxRouteUnavailable},
		"catalog miss":  {err: catalog.ErrSandboxNotFound, wantErr: ErrSandboxNotFound},
		"catalog error": {err: errRedis, wantErr: errRedis},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			route, err := lookupSandbox(stubCatalog{info: tc.info, err: tc.err}, 5007)(t.Context(), "sbx")
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)

				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, route)
		})
	}
}
