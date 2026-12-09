//go:build linux

package build

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	containerregistry "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/buildcontext"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/builderrors"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/config"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/oci"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/rootfs"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/metrics"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/phases"
	"github.com/e2b-dev/infra/packages/shared/pkg/dockerhub"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
)

func TestClassifyBuildResult(t *testing.T) {
	t.Parallel()

	userErr := phases.NewPhaseBuildError(phases.PhaseMeta{}, errors.New("exit status 2"))

	tests := []struct {
		name string
		r    *Result
		err  error
		want metrics.BuildResultType
	}{
		{name: "success", r: &Result{}, err: nil, want: metrics.BuildResultSuccess},
		{name: "nil result without error is internal", r: nil, err: nil, want: metrics.BuildResultInternalError},
		{name: "plain error is internal", err: errors.New("mmap memfd: cannot allocate memory"), want: metrics.BuildResultInternalError},
		{name: "phase build error is user", err: userErr, want: metrics.BuildResultUserError},
		{
			name: "wrapped phase build error is user",
			err:  fmt.Errorf("error while building template: %w", fmt.Errorf("error building step 10: %w", userErr)),
			want: metrics.BuildResultUserError,
		},
		{
			name: "user cancellation is user",
			err:  phases.NewPhaseBuildError(phases.PhaseMeta{}, builderrors.ErrCanceled),
			want: metrics.BuildResultUserError,
		},
		{
			name: "child-context timeout without build-level cancellation is internal",
			err:  fmt.Errorf("wait for envd: %w", context.DeadlineExceeded),
			want: metrics.BuildResultInternalError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, ClassifyBuildResult(tt.r, tt.err))
		})
	}
}

func TestBuiltVcpuSizing(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "none", builtVcpuSizing(nil, errors.New("boom"), 2))
	assert.Equal(t, "none", builtVcpuSizing(&Result{VcpuCount: 8}, errors.New("upload failed"), 2))
	assert.Equal(t, "not_resizable", builtVcpuSizing(&Result{VcpuCount: 2}, nil, 2))
	assert.Equal(t, "not_resizable", builtVcpuSizing(&Result{VcpuCount: 0}, nil, 2))
	assert.Equal(t, "resizable", builtVcpuSizing(&Result{VcpuCount: 8}, nil, 2))
}

func TestBuiltMemorySizing(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "none", builtMemorySizing(nil, errors.New("failed")))
	assert.Equal(t, "none", builtMemorySizing(nil, nil))
	assert.Equal(t, "not_resizable", builtMemorySizing(&Result{}, nil))
	assert.Equal(t, "resizable", builtMemorySizing(&Result{MemoryHotplugMB: 1024}, nil))
}

// TestBuildResultAttribute_MatchesMetricLabel pins the contract that the span
// attribute carries exactly the metric label value, so a TraceQL filter on
// build.result and a PromQL filter on result select the same builds.
func TestBuildResultAttribute_MatchesMetricLabel(t *testing.T) {
	t.Parallel()

	for _, rt := range []metrics.BuildResultType{
		metrics.BuildResultSuccess,
		metrics.BuildResultUserError,
		metrics.BuildResultInternalError,
	} {
		kv := metrics.BuildResultAttribute(rt)
		assert.Equal(t, metrics.BuildResultAttributeKey, kv.Key)
		assert.Equal(t, string(rt), kv.Value.AsString())
	}
}

// TestBuildResultAttribute_SetOnParentAndChild exercises the span plumbing
// used by Builder.Build: capture the caller's span, open a child, and stamp the
// same attribute on both so a filter on either span finds the build.
func TestBuildResultAttribute_SetOnParentAndChild(t *testing.T) {
	t.Parallel()

	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	tr := tp.Tracer("github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build")

	ctx, parent := tr.Start(t.Context(), "template-background-build")
	func(ctx context.Context) {
		parentSpan := trace.SpanFromContext(ctx)
		_, child := tr.Start(ctx, "build")
		defer child.End()

		attr := metrics.BuildResultAttribute(metrics.BuildResultUserError)
		child.SetAttributes(attr)
		parentSpan.SetAttributes(attr)
	}(ctx)
	parent.End()

	ended := rec.Ended()
	require.Len(t, ended, 2)
	for _, s := range ended {
		got, ok := findAttr(s.Attributes(), metrics.BuildResultAttributeKey)
		require.True(t, ok, "span %q missing build.result", s.Name())
		assert.Equal(t, "user_error", got.AsString(), "span %q", s.Name())
	}
}

func findAttr(attrs []attribute.KeyValue, key attribute.Key) (attribute.Value, bool) {
	for _, kv := range attrs {
		if kv.Key == key {
			return kv.Value, true
		}
	}

	return attribute.Value{}, false
}

type deniedImageRepository struct{ err error }

func (r deniedImageRepository) GetImage(context.Context, string, containerregistry.Platform) (containerregistry.Image, error) {
	return nil, r.err
}
func (deniedImageRepository) Close() error { return nil }

func TestImagePullFailureClassification(t *testing.T) {
	t.Parallel()
	denied := &transport.Error{StatusCode: http.StatusForbidden, Errors: []transport.Diagnostic{{Code: transport.DeniedErrorCode}}}
	for _, tc := range []struct {
		name string
		err  error
		want metrics.BuildResultType
	}{
		{"platform proxy access", fmt.Errorf("%w: %w", dockerhub.ErrRepositoryAccessDenied, denied), metrics.BuildResultInternalError},
		{"direct image access", denied, metrics.BuildResultUserError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			builder := rootfs.New(oci.NewPuller(deniedImageRepository{err: tc.err}), buildcontext.BuildContext{Config: config.TemplateConfig{FromImage: "ubuntu:24.04"}}, nil)
			_, err := builder.CreateExt4Filesystem(t.Context(), logger.NewNopLogger(), phases.PhaseMeta{}, "", "", "", "")
			require.Error(t, err)
			assert.Equal(t, tc.want, ClassifyBuildResult(nil, err))
		})
	}

	t.Run("unreachable registry proxy is internal error", func(t *testing.T) {
		t.Parallel()

		ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		deadAddr := ln.Addr().String()
		require.NoError(t, ln.Close())

		puller := oci.NewPuller(dockerhub.NewNoopRemoteRepository(), oci.WithProxy(&url.URL{Scheme: "http", Host: deadAddr}, mtls.ClientConfig{}))
		builder := rootfs.New(puller, buildcontext.BuildContext{Config: config.TemplateConfig{FromImage: "ubuntu:24.04"}}, nil)
		_, err = builder.CreateExt4Filesystem(t.Context(), logger.NewNopLogger(), phases.PhaseMeta{}, "", "", "", "")
		require.ErrorIs(t, err, oci.ErrRegistryProxyUnavailable)
		assert.Equal(t, metrics.BuildResultInternalError, ClassifyBuildResult(nil, err))
	})

	t.Run("proxy destination denial is user error", func(t *testing.T) {
		t.Parallel()

		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusProxyAuthRequired)
		}))
		t.Cleanup(proxy.Close)
		proxyURL, err := url.Parse(proxy.URL)
		require.NoError(t, err)

		puller := oci.NewPuller(dockerhub.NewNoopRemoteRepository(), oci.WithProxy(proxyURL, mtls.ClientConfig{}))
		builder := rootfs.New(puller, buildcontext.BuildContext{Config: config.TemplateConfig{FromImage: "ubuntu:24.04"}}, nil)
		_, err = builder.CreateExt4Filesystem(t.Context(), logger.NewNopLogger(), phases.PhaseMeta{}, "", "", "", "")
		require.Error(t, err)
		assert.Equal(t, metrics.BuildResultUserError, ClassifyBuildResult(nil, err))
	})
}
