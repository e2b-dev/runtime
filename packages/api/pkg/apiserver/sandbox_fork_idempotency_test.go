package apiserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/api/internal/api"
	"github.com/e2b-dev/infra/packages/api/internal/cfg"
	"github.com/e2b-dev/infra/packages/shared/pkg/apierrors"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/id"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

func TestSandboxForkIdempotencyKeyRejectedBeforeHandler(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		key         string
		skipAuth    bool
		wantCode    int
		body        string
		chunked     bool
		repeatedKey bool
	}{
		{name: "unauthenticated", key: "valid-key", wantCode: http.StatusUnauthorized},
		{name: "uppercase key", key: "Invalid-Key", skipAuth: true, wantCode: http.StatusBadRequest},
		{name: "underscore key", key: "invalid_key", skipAuth: true, wantCode: http.StatusBadRequest},
		{name: "long key", key: strings.Repeat("a", 256), skipAuth: true, wantCode: http.StatusBadRequest},
		{name: "repeated key", key: "valid-key", skipAuth: true, repeatedKey: true, wantCode: http.StatusBadRequest},
		{name: "invalid body", body: `{"count":0}`, skipAuth: true, wantCode: http.StatusBadRequest},
		{name: "body limit", body: strings.Repeat(" ", maxUploadLimit+1), skipAuth: true, wantCode: http.StatusRequestEntityTooLarge},
		{name: "chunked body limit", body: strings.Repeat(" ", maxUploadLimit+1), skipAuth: true, chunked: true, wantCode: http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spec, err := api.GetSpec()
			require.NoError(t, err)
			if tc.skipAuth {
				spec.Paths.Value("/sandboxes/{sandboxID}/fork").Post.Security = nil
			}
			source := ldtestdata.DataSource()
			source.Update(source.Flag(featureflags.APIIdempotencyRoutes.Key()).ValueForAll(ldvalue.CopyArbitraryValue(map[string]bool{"POST /sandboxes/:sandboxID/fork": true})))
			flags, err := featureflags.NewClientWithDatasource(source)
			require.NoError(t, err)
			t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })
			server := NewGinServer(t.Context(), cfg.Config{}, telemetry.NewNoopClient(), logger.NewNopLogger(), nil, nil, nil, flags, spec)

			body := tc.body
			if body == "" {
				body = `{"count":1}`
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sandboxes/i"+id.Generate()+"/fork", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			if tc.key != "" {
				req.Header.Set("Idempotency-Key", tc.key)
			}
			if tc.repeatedKey {
				req.Header.Add("Idempotency-Key", "other-key")
			}
			if tc.chunked {
				req.ContentLength = -1
			}
			recorder := httptest.NewRecorder()
			server.Handler.ServeHTTP(recorder, req)

			require.Equal(t, tc.wantCode, recorder.Code, recorder.Body.String())
			if tc.wantCode == http.StatusBadRequest && tc.key != "" {
				assert.Contains(t, recorder.Body.String(), "Idempotency-Key")
			}
			assert.Empty(t, recorder.Result().Header.Values(apierrors.ShouldRetryHeader))
		})
	}
}
