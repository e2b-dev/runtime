package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/envd/internal/services/cgroups"
	"github.com/e2b-dev/infra/packages/envd/internal/services/fsgrow"
)

type fakeGrower struct {
	mountpoint string
	minBytes   uint64
	result     fsgrow.Result
	err        error
}

func (f *fakeGrower) Grow(_ context.Context, mountpoint string, minBytes uint64) (fsgrow.Result, error) {
	f.mountpoint, f.minBytes = mountpoint, minBytes

	return f.result, f.err
}

func postFsgrow(ctx context.Context, api *API, minBytes *int64) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	api.PostFsgrow(w, httptest.NewRequestWithContext(ctx, http.MethodPost, "/fsgrow", nil), PostFsgrowParams{MinBytes: minBytes})

	return w
}

func TestPostFsgrowReportsTheFilesystem(t *testing.T) {
	t.Parallel()
	grower := &fakeGrower{result: fsgrow.Result{Device: 100, Filesystem: 90, FreeBefore: 10, Free: 60, Reserved: 5}}
	api := newAPIWithCgroupManager(cgroups.NewNoopManager())
	api.fsGrower = grower

	minBytes := int64(100)
	w := postFsgrow(t.Context(), api, &minBytes)
	require.Equal(t, http.StatusOK, w.Code)
	var got FsGrowResult
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, FsGrowResult{DeviceBytes: 100, FilesystemBytes: 90, FreeBytes: 60, GainedBytes: 50, ReservedBytes: 5, ElapsedMs: got.ElapsedMs}, got)
	assert.Equal(t, "/", grower.mountpoint)
	assert.Equal(t, uint64(100), grower.minBytes)

	negative := int64(-1)
	require.Equal(t, http.StatusOK, postFsgrow(t.Context(), api, &negative).Code)
	assert.Zero(t, grower.minBytes, "a size that is none must not wrap into a huge one")
}

func TestPostFsgrowErrors(t *testing.T) {
	t.Parallel()
	for want, err := range map[int]error{
		http.StatusUnprocessableEntity: fmt.Errorf("resize: %w", fsgrow.ErrUnsupported),
		http.StatusConflict:            fmt.Errorf("wait: %w", fsgrow.ErrDeviceTooSmall),
		http.StatusInternalServerError: errors.New("no space"),
	} {
		t.Run(http.StatusText(want), func(t *testing.T) {
			t.Parallel()
			api := newAPIWithCgroupManager(cgroups.NewNoopManager())
			api.fsGrower = &fakeGrower{err: err}
			assert.Equal(t, want, postFsgrow(t.Context(), api, nil).Code)
		})
	}
}

func TestPostFsgrowRunsOneAtATime(t *testing.T) {
	t.Parallel()
	api := newAPIWithCgroupManager(cgroups.NewNoopManager())
	grower := &fakeGrower{}
	api.fsGrower = grower
	require.NoError(t, api.fsGrowLock.Acquire(t.Context(), 1))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.Equal(t, http.StatusServiceUnavailable, postFsgrow(ctx, api, nil).Code)
	assert.Empty(t, grower.mountpoint)
}

func TestFsgrowRoute(t *testing.T) {
	t.Parallel()
	const route = "/fsgrow"
	for _, tc := range []struct {
		name, method, target, token string
		want                        int
		minBytes                    uint64
	}{
		{name: "no token", method: http.MethodPost, target: route, want: http.StatusUnauthorized},
		{name: "another token", method: http.MethodPost, target: route, token: "wrong", want: http.StatusUnauthorized},
		{name: "no token and a bad size", method: http.MethodPost, target: route + "?minBytes=x", want: http.StatusUnauthorized},
		{name: "no size", method: http.MethodPost, target: route, token: "secret", want: http.StatusOK},
		{name: "a size", method: http.MethodPost, target: route + "?minBytes=4096", token: "secret", want: http.StatusOK, minBytes: 4096},
		{name: "a negative size is none", method: http.MethodPost, target: route + "?minBytes=-1", token: "secret", want: http.StatusOK},
		{name: "not a number", method: http.MethodPost, target: route + "?minBytes=x", token: "secret", want: http.StatusBadRequest},
		{name: "a fraction", method: http.MethodPost, target: route + "?minBytes=1.5", token: "secret", want: http.StatusBadRequest},
		{name: "past 64 bits", method: http.MethodPost, target: route + "?minBytes=9223372036854775808", token: "secret", want: http.StatusBadRequest},
		{name: "read", method: http.MethodGet, target: route, token: "secret", want: http.StatusMethodNotAllowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			api := newAPIWithCgroupManager(cgroups.NewNoopManager())
			grower := &fakeGrower{}
			api.fsGrower = grower
			require.NoError(t, api.accessToken.Set([]byte("secret")))
			r := httptest.NewRequestWithContext(t.Context(), tc.method, tc.target, nil)
			if tc.token != "" {
				r.Header.Set(accessTokenHeader, tc.token)
			}
			w := httptest.NewRecorder()
			api.WithAuthorization(Handler(api)).ServeHTTP(w, r)
			require.Equal(t, tc.want, w.Code, w.Body.String())
			if tc.want != http.StatusOK {
				require.Empty(t, grower.mountpoint, "the filesystem was touched")

				return
			}
			require.Equal(t, "/", grower.mountpoint)
			require.Equal(t, tc.minBytes, grower.minBytes)
		})
	}
}
