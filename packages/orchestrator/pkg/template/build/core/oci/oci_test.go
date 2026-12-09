//go:build linux

package oci

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	containerregistry "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/e2b-dev/infra/packages/shared/pkg/dockerhub"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls/mtlstest"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

func createFileTar(t *testing.T, fileName string) *bytes.Buffer {
	t.Helper()

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)

	// Add a file to the tarball
	content := []byte("layer text")
	err := tw.WriteHeader(&tar.Header{
		Name: fileName + ".txt",
		Mode: 0o600,
		Size: int64(len(content)),
	})
	require.NoError(t, err)
	_, err = tw.Write(content)
	require.NoError(t, err)
	tw.Close()

	return &buf
}

func TestCreateExportLayersOrder(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	logger := logger.NewNopLogger()

	// Create a dummy image with some layers
	img := empty.Image
	layer1, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(createFileTar(t, "layer0").Bytes())), nil
	})
	require.NoError(t, err)
	img, err = mutate.AppendLayers(img, layer1)
	require.NoError(t, err)

	layer2, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(createFileTar(t, "layer1").Bytes())), nil
	})
	require.NoError(t, err)
	img, err = mutate.AppendLayers(img, layer2)
	require.NoError(t, err)

	layer3, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(createFileTar(t, "layer2").Bytes())), nil
	})
	require.NoError(t, err)
	img, err = mutate.AppendLayers(img, layer3)
	require.NoError(t, err)

	// Export the layers
	dir := t.TempDir()
	layers, err := createExport(ctx, logger, img, dir)
	require.NoError(t, err)
	require.NotNil(t, layers)

	// Layers should be in reverse order
	assert.Len(t, layers, 3)
	assert.Regexp(t, "/layer-2.*", strings.TrimPrefix(layers[0], dir))
	assert.FileExists(t, filepath.Join(layers[0], "layer2.txt"))
	assert.Regexp(t, "/layer-1.*", strings.TrimPrefix(layers[1], dir))
	assert.FileExists(t, filepath.Join(layers[1], "layer1.txt"))
	assert.Regexp(t, "/layer-0.*", strings.TrimPrefix(layers[2], dir))
	assert.FileExists(t, filepath.Join(layers[2], "layer0.txt"))
}

func createLayerWithWhiteout(t *testing.T, whiteoutPath string) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	err := tw.WriteHeader(&tar.Header{
		Name: ".wh." + whiteoutPath,
		Mode: 0o644,
		Size: 0,
	})
	require.NoError(t, err)
	require.NoError(t, tw.Close())

	return &buf
}

func TestCreateExportHandlesOCIWhiteout(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	logger := logger.NewNopLogger()

	layer0Content := []byte("old-version")
	layer0Buf := &bytes.Buffer{}
	tw0 := tar.NewWriter(layer0Buf)
	require.NoError(t, tw0.WriteHeader(&tar.Header{Name: "stale-file.txt", Mode: 0o644, Size: int64(len(layer0Content))}))
	_, err := tw0.Write(layer0Content)
	require.NoError(t, err)
	require.NoError(t, tw0.Close())

	layer1Buf := createLayerWithWhiteout(t, "stale-file.txt")

	img := empty.Image
	layer0, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(layer0Buf.Bytes())), nil
	})
	require.NoError(t, err)
	img, err = mutate.AppendLayers(img, layer0)
	require.NoError(t, err)

	layer1, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(layer1Buf.Bytes())), nil
	})
	require.NoError(t, err)
	img, err = mutate.AppendLayers(img, layer1)
	require.NoError(t, err)

	dir := t.TempDir()
	layerPaths, err := createExport(ctx, logger, img, dir)
	require.NoError(t, err)
	require.Len(t, layerPaths, 2)
	upperLayerDir := layerPaths[0]
	lowerLayerDir := layerPaths[1]

	lowerFile := filepath.Join(lowerLayerDir, "stale-file.txt")
	assert.FileExists(t, lowerFile)

	whPath := filepath.Join(upperLayerDir, ".wh.stale-file.txt")
	_, err = os.Stat(whPath)
	assert.True(t, os.IsNotExist(err), "whiteout entry .wh.stale-file.txt must not remain as a regular file; it should be processed by Untar with WhiteoutFormat")

	upperWhiteoutPath := filepath.Join(upperLayerDir, "stale-file.txt")
	info, err := os.Stat(upperWhiteoutPath)
	require.NoError(t, err, "upper layer must contain whiteout device at stale-file.txt so overlay merge hides lower layer's file")
	assert.NotEqual(t, os.FileMode(0), info.Mode()&os.ModeCharDevice, "stale-file.txt in upper layer must be a character device (OCI whiteout), got %s", info.Mode())
}

// interruptedLayer serves its layer's content and then fails with err, like a
// registry download cut off partway through. It serves the first half of the
// content, or all of it when afterTarEnd is set, so the cut falls after the
// tar end marker.
type interruptedLayer struct {
	containerregistry.Layer

	err         error
	afterTarEnd bool
}

func (l interruptedLayer) Uncompressed() (io.ReadCloser, error) {
	rc, err := l.Layer.Uncompressed()
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	content, err := io.ReadAll(rc)
	if err != nil {
		return nil, err
	}
	if !l.afterTarEnd {
		content = content[:len(content)/2]
	}

	return io.NopCloser(io.MultiReader(bytes.NewReader(content), iotest.ErrReader(l.err))), nil
}

func TestCreateExportInterruptedLayerDownload(t *testing.T) {
	t.Parallel()

	content := bytes.Repeat([]byte("x"), 64*1024)
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "big.bin", Mode: 0o644, Size: int64(len(content))}))
	_, err := tw.Write(content)
	require.NoError(t, err)
	require.NoError(t, tw.Close())

	tests := []struct {
		name         string
		readErr      error
		wantDownload bool
		afterTarEnd  bool
	}{
		{name: "connection error", readErr: errors.New("connection reset while reading layer"), wantDownload: true},
		{name: "truncated body", readErr: io.ErrUnexpectedEOF, wantDownload: true},
		{name: "truncated after tar end", readErr: io.ErrUnexpectedEOF, wantDownload: true, afterTarEnd: true},
		{name: "build cancelled", readErr: context.Canceled},
		{name: "build timed out", readErr: context.DeadlineExceeded},
		{name: "registry proxy unavailable", readErr: fmt.Errorf("%w: dial failed", ErrRegistryProxyUnavailable)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			small, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(createFileTar(t, "layer0").Bytes())), nil
			})
			require.NoError(t, err)
			big, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(buf.Bytes())), nil
			})
			require.NoError(t, err)
			bigSize, err := big.Size()
			require.NoError(t, err)

			img, err := mutate.AppendLayers(empty.Image, small, interruptedLayer{Layer: big, err: tc.readErr, afterTarEnd: tc.afterTarEnd})
			require.NoError(t, err)

			_, err = createExport(t.Context(), logger.NewNopLogger(), img, t.TempDir())
			require.Error(t, err)
			require.ErrorIs(t, err, tc.readErr)

			downloadErr, ok := errors.AsType[*LayerDownloadError](err)
			require.Equal(t, tc.wantDownload, ok, "LayerDownloadError in %v", err)
			if !tc.wantDownload {
				return
			}
			assert.Equal(t, 1, downloadErr.Index)
			assert.Equal(t, bigSize, downloadErr.Size)
			assert.NotContains(t, downloadErr.Error(), tc.readErr.Error(), "the message shown to the user must not carry the raw cause")
		})
	}
}

// TestCreateExportLayerDigestMismatch pulls an image whose registry serves a
// layer of the right size with one byte changed.
func TestCreateExportLayerDigestMismatch(t *testing.T) {
	t.Parallel()

	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(createFileTar(t, "layer0").Bytes())), nil
	}, tarball.WithCompressedCaching)
	require.NoError(t, err)
	image, err := mutate.AppendLayers(empty.Image, layer)
	require.NoError(t, err)
	cfg, err := image.ConfigFile()
	require.NoError(t, err)
	cfg.Architecture = utils.TargetArch()
	cfg.OS = "linux"
	image, err = mutate.ConfigFile(image, cfg)
	require.NoError(t, err)
	digest, err := layer.Digest()
	require.NoError(t, err)
	compressed, err := layer.Compressed()
	require.NoError(t, err)
	blob, err := io.ReadAll(compressed)
	require.NoError(t, err)
	require.NoError(t, compressed.Close())
	// Byte 4 is in the gzip header modification time, which gzip does not
	// check, so only the layer digest catches the change.
	blob[4] ^= 0xff

	registryHandler := registry.New()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/blobs/"+digest.String()) {
			_, _ = w.Write(blob)

			return
		}
		registryHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	imageRef := strings.TrimPrefix(server.URL, "http://") + "/test/image:latest"
	ref, err := name.ParseReference(imageRef)
	require.NoError(t, err)
	require.NoError(t, remote.Write(ref, image))

	img, err := NewPuller(dockerhub.NewNoopRemoteRepository()).Pull(t.Context(), imageRef, nil)
	require.NoError(t, err)
	_, err = createExport(t.Context(), logger.NewNopLogger(), img, t.TempDir())
	downloadErr, ok := errors.AsType[*LayerDownloadError](err)
	require.True(t, ok, "LayerDownloadError in %v", err)
	assert.Equal(t, 0, downloadErr.Index)
}

// TestCreateExportPreservesEscapingRelativeSymlink reproduces layers produced
// by `nix store optimise`: /nix/store/.links contains symlinks whose relative
// targets (e.g. ../../../../../etc/environment) lexically escape the layer
// directory but are clamped at / by the kernel at runtime
func TestCreateExportPreservesEscapingRelativeSymlink(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	logger := logger.NewNopLogger()

	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)

	for _, dir := range []string{"nix", "nix/store", "nix/store/.links", "etc"} {
		require.NoError(t, tw.WriteHeader(&tar.Header{
			Name:     dir + "/",
			Typeflag: tar.TypeDir,
			Mode:     0o755,
		}))
	}

	fileContent := []byte("PATH=/usr/bin\n")
	require.NoError(t, tw.WriteHeader(&tar.Header{
		Name:     "etc/environment",
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     int64(len(fileContent)),
	}))
	_, err := tw.Write(fileContent)
	require.NoError(t, err)

	// The problematic entry: 5 levels up from a directory only 3 levels deep.
	escapingTarget := "../../../../../etc/environment"
	require.NoError(t, tw.WriteHeader(&tar.Header{
		Name:     "nix/store/.links/abc",
		Typeflag: tar.TypeSymlink,
		Linkname: escapingTarget,
		Mode:     0o777,
	}))

	// A regular relative symlink that stays inside the layer.
	require.NoError(t, tw.WriteHeader(&tar.Header{
		Name:     "nix/store/link-within",
		Typeflag: tar.TypeSymlink,
		Linkname: "../../etc/environment",
		Mode:     0o777,
	}))

	require.NoError(t, tw.Close())

	img := empty.Image
	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(buf.Bytes())), nil
	})
	require.NoError(t, err)
	img, err = mutate.AppendLayers(img, layer)
	require.NoError(t, err)

	layerPaths, err := createExport(ctx, logger, img, t.TempDir())
	require.NoError(t, err)
	require.Len(t, layerPaths, 1)
	layerPath := layerPaths[0]

	target, err := os.Readlink(filepath.Join(layerPath, "nix/store/.links/abc"))
	require.NoError(t, err)
	assert.Equal(t, escapingTarget, target, "symlink target must be preserved verbatim")

	target, err = os.Readlink(filepath.Join(layerPath, "nix/store/link-within"))
	require.NoError(t, err)
	assert.Equal(t, "../../etc/environment", target)

	content, err := os.ReadFile(filepath.Join(layerPath, "etc/environment"))
	require.NoError(t, err)
	assert.Equal(t, fileContent, content)
}

// authHandler wraps a registry handler with basic authentication
func authHandler(handler http.Handler, username, password string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Allow certain endpoints without auth (like /v2/)
		if r.URL.Path == "/v2/" || r.URL.Path == "/v2" {
			handler.ServeHTTP(w, r)

			return
		}

		// Check for Authorization header
		authHeader := r.Header.Get("Authorization")
		if authHeader == "" {
			// Send WWW-Authenticate challenge
			w.Header().Set("WWW-Authenticate", `Basic realm="Registry"`)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)

			return
		}

		// Parse and validate credentials
		user, pass, ok := r.BasicAuth()
		if !ok || user != username || pass != password {
			w.Header().Set("WWW-Authenticate", `Basic realm="Registry"`)
			http.Error(w, "Unauthorized", http.StatusUnauthorized)

			return
		}

		// Credentials are valid, proceed to the handler
		handler.ServeHTTP(w, r)
	})
}

func TestGetPublicImageWithGeneralAuth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	// Create a test image
	testImage := empty.Image
	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(createFileTar(t, "test-layer").Bytes())), nil
	})
	require.NoError(t, err)

	testImage, err = mutate.AppendLayers(testImage, layer)
	require.NoError(t, err)

	// Set the config to include the proper platform
	configFile, err := testImage.ConfigFile()
	require.NoError(t, err)
	configFile.Architecture = utils.TargetArch()
	configFile.OS = "linux"
	testImage, err = mutate.ConfigFile(testImage, configFile)
	require.NoError(t, err)

	// Test credentials
	testUsername := "testuser"
	testPassword := "testpass"

	testRepository := "test/image"
	testImageRef := testRepository + ":latest"

	dockerhubRepository := dockerhub.NewNoopRemoteRepository()
	t.Cleanup(func() {
		err := dockerhubRepository.Close()
		assert.NoError(t, err, "error closing dockerhub repository")
	})

	puller := NewPuller(dockerhubRepository)

	t.Run("successful auth and pull", func(t *testing.T) {
		t.Parallel()
		reg := registry.New()

		// Wrap the registry with authentication handler
		authReg := authHandler(reg, testUsername, testPassword)

		// Start the test server with auth handler
		server := httptest.NewServer(authReg)
		defer server.Close()

		// Parse server URL to get registry host
		host := strings.TrimPrefix(server.URL, "http://")

		// Push test image to the mock registry first
		imageRef := path.Join(host, testImageRef)
		ref, err := name.ParseReference(imageRef, name.Insecure)
		require.NoError(t, err)

		// Push image to registry
		err = remote.Write(ref, testImage, remote.WithAuth(
			&authn.Basic{
				Username: testUsername,
				Password: testPassword,
			},
		))
		require.NoError(t, err)

		fromRegistry := &templatemanager.FromImageRegistry{
			Type: &templatemanager.FromImageRegistry_General{
				General: &templatemanager.GeneralRegistry{
					Username: testUsername,
					Password: testPassword,
				},
			},
		}

		img, err := puller.Pull(ctx, imageRef, fromRegistry)
		require.NoError(t, err)
		require.NotNil(t, img)

		// Verify we got the right image
		layers, err := img.Layers()
		require.NoError(t, err)
		assert.Len(t, layers, 1)
	})

	t.Run("incorrect auth", func(t *testing.T) {
		t.Parallel()
		reg := registry.New()

		// Wrap the registry with authentication handler
		authReg := authHandler(reg, testUsername, testPassword)

		// Start the test server with auth handler
		server := httptest.NewServer(authReg)
		defer server.Close()

		// Parse server URL to get registry host
		host := strings.TrimPrefix(server.URL, "http://")

		// Push test image to the mock registry first
		imageRef := path.Join(host, testImageRef)
		ref, err := name.ParseReference(imageRef, name.Insecure)
		require.NoError(t, err)

		// Push image to registry
		err = remote.Write(ref, testImage, remote.WithAuth(
			&authn.Basic{
				Username: testUsername,
				Password: testPassword,
			},
		))
		require.NoError(t, err)

		fromRegistry := &templatemanager.FromImageRegistry{
			Type: &templatemanager.FromImageRegistry_General{
				General: &templatemanager.GeneralRegistry{
					Username: "incorrect",
					Password: "incorrect",
				},
			},
		}

		img, err := puller.Pull(ctx, imageRef, fromRegistry)
		require.Error(t, err)
		require.Nil(t, img)
	})

	t.Run("works without auth for public registry", func(t *testing.T) {
		t.Parallel()
		// Create a mock registry without authentication (public)
		reg := registry.New()

		// Start the test server
		server := httptest.NewServer(reg)
		defer server.Close()

		// Parse server URL to get registry host
		host := strings.TrimPrefix(server.URL, "http://")

		// Push test image to the mock registry (no auth needed)
		imageRef := path.Join(host, testImageRef)
		ref, err := name.ParseReference(imageRef, name.Insecure)
		require.NoError(t, err)

		err = remote.Write(ref, testImage)
		require.NoError(t, err)

		img, err := puller.Pull(ctx, imageRef, nil)
		require.NoError(t, err)
		require.NotNil(t, img)

		// Verify we got the right image
		layers, err := img.Layers()
		require.NoError(t, err)
		assert.Len(t, layers, 1)
	})
}

func TestWrapImagePullErrorSanitizesOriginalError(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	imageRef := "registry.example.com/test/image:latest"

	remoteErr := &transport.Error{
		StatusCode: http.StatusTeapot,
		Errors: []transport.Diagnostic{
			{
				Code:    transport.UnknownErrorCode,
				Message: "registry-controlled message",
				Detail:  "registry-controlled detail",
			},
		},
	}

	err := wrapImagePullError(ctx, remoteErr, imageRef)
	require.EqualError(t, err, "failed to pull image 'registry.example.com/test/image:latest': registry returned status code 418")
	assert.NotContains(t, err.Error(), "registry-controlled message")
	assert.NotContains(t, err.Error(), "registry-controlled detail")
	assert.NotErrorIs(t, err, remoteErr)
}

func TestWrapImagePullErrorUsesPredefinedRegistryCodeMessage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	imageRef := "registry.example.com/test/image:latest"

	remoteErr := &transport.Error{
		StatusCode: http.StatusUnauthorized,
		Errors: []transport.Diagnostic{
			{
				Code:    transport.UnauthorizedErrorCode,
				Message: "registry-controlled message",
			},
		},
	}

	err := wrapImagePullError(ctx, remoteErr, imageRef)
	require.EqualError(t, err, "access denied to 'registry.example.com/test/image:latest': authentication required or insufficient permissions")
	assert.NotContains(t, err.Error(), "registry-controlled message")
	assert.NotErrorIs(t, err, remoteErr)
}

func TestWrapImagePullErrorKeepsProxyClassificationOnly(t *testing.T) {
	t.Parallel()
	original := &transport.Error{StatusCode: http.StatusForbidden, Errors: []transport.Diagnostic{{Code: transport.DeniedErrorCode, Message: "private registry details"}}}
	err := wrapImagePullError(t.Context(), fmt.Errorf("%w: %w", dockerhub.ErrRepositoryAccessDenied, original), "ubuntu:24.04")
	require.ErrorIs(t, err, dockerhub.ErrRepositoryAccessDenied)
	require.NotErrorIs(t, err, original)
	assert.NotContains(t, err.Error(), "private registry details")
	assert.NotContains(t, err.Error(), "you don't have permission")
}

//nolint:paralleltest // replaces the global logger to capture the trusted field
func TestWrapImagePullErrorLogsTrustedProxyClassification(t *testing.T) {
	core, logs := observer.New(zap.WarnLevel)
	t.Cleanup(logger.ReplaceGlobals(t.Context(), logger.NewTracedLoggerFromCore(core)))
	spoofed := &transport.Error{StatusCode: http.StatusForbidden, Errors: []transport.Diagnostic{{
		Code:    transport.DeniedErrorCode,
		Message: dockerhub.ErrRepositoryAccessDenied.Error() + ` {"dockerhub_proxy_access_denied":true}`,
	}}}
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{spoofed, false},
		{fmt.Errorf("%w: %w", dockerhub.ErrRepositoryAccessDenied, spoofed), true},
	} {
		err := wrapImagePullError(t.Context(), tc.err, "registry.example.com/test/image:latest")
		require.Error(t, err)
		entries := logs.TakeAll()
		require.Len(t, entries, 1)
		assert.Equal(t, tc.want, entries[0].ContextMap()["dockerhub_proxy_access_denied"])
	}
}

func TestPullerThroughProxy(t *testing.T) {
	t.Parallel()

	require.Nil(t, NewPuller(dockerhub.NewNoopRemoteRepository(), WithProxy(nil, mtls.ClientConfig{})).transport)

	const (
		builderID = "spiffe://test.e2b.internal/ns/e2b/sa/template-manager"
		proxyID   = "spiffe://test.e2b.internal/ns/e2b/sa/smokescreen"
	)

	var registryClientCerts atomic.Int64
	registryHandler := registry.New()
	registryServer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		registryClientCerts.Add(int64(len(r.TLS.PeerCertificates)))
		registryHandler.ServeHTTP(w, r)
	}))
	registryServer.TLS = &tls.Config{ClientAuth: tls.RequestClientCert, MinVersion: tls.VersionTLS12}
	registryServer.EnableHTTP2 = true
	registryServer.StartTLS()
	t.Cleanup(registryServer.Close)
	registryRoots := x509.NewCertPool()
	registryRoots.AddCert(registryServer.Certificate())

	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(createFileTar(t, "test-layer").Bytes())), nil
	})
	require.NoError(t, err)
	image, err := mutate.AppendLayers(empty.Image, layer)
	require.NoError(t, err)
	cfg, err := image.ConfigFile()
	require.NoError(t, err)
	cfg.Architecture = utils.TargetArch()
	cfg.OS = "linux"
	image, err = mutate.ConfigFile(image, cfg)
	require.NoError(t, err)

	// Loopback host ensures ProxyURL is used rather than ProxyFromEnvironment.
	imageRef := strings.TrimPrefix(registryServer.URL, "https://") + "/test/image:latest"
	ref, err := name.ParseReference(imageRef)
	require.NoError(t, err)
	require.NoError(t, remote.Write(ref, image, remote.WithTransport(registryServer.Client().Transport)))

	tunnel := func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			w.WriteHeader(http.StatusBadRequest)

			return
		}
		upstream, err := (&net.Dialer{}).DialContext(r.Context(), "tcp", r.Host)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)

			return
		}
		defer upstream.Close()
		downstream, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer downstream.Close()
		_, _ = io.WriteString(downstream, "HTTP/1.1 200 Connection Established\r\n\r\n")
		go func() { _, _ = io.Copy(upstream, downstream) }()
		_, _ = io.Copy(downstream, upstream)
	}

	pull := func(t *testing.T, proxyURL *url.URL, hop mtls.ClientConfig) {
		t.Helper()
		puller := NewPuller(dockerhub.NewNoopRemoteRepository(), WithProxy(proxyURL, hop))
		tr := puller.transport.(*http.Transport)
		if tr.TLSClientConfig == nil {
			tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		tr.TLSClientConfig.RootCAs = registryRoots
		t.Cleanup(tr.CloseIdleConnections)

		img, err := puller.Pull(t.Context(), imageRef, nil)
		require.NoError(t, err)
		got, err := img.Digest()
		require.NoError(t, err)
		want, err := image.Digest()
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}

	t.Run("plain proxy", func(t *testing.T) {
		t.Parallel()

		var proxied atomic.Int64
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			proxied.Add(1)
			tunnel(w, r)
		}))
		t.Cleanup(proxy.Close)
		proxyURL, err := url.Parse(proxy.URL)
		require.NoError(t, err)

		pull(t, proxyURL, mtls.ClientConfig{})
		assert.Positive(t, proxied.Load())
	})

	t.Run("mTLS proxy", func(t *testing.T) {
		t.Parallel()

		ca := mtlstest.NewRootCA(t, "root")
		clientRoots := x509.NewCertPool()
		clientRoots.AppendCertsFromPEM(ca.BundlePEM())
		var clients sync.Map
		proxy := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id, err := mtls.PeerID(r.TLS.PeerCertificates[0])
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)

				return
			}
			clients.Store(id, true)
			tunnel(w, r)
		}))
		proxy.TLS = &tls.Config{
			Certificates: []tls.Certificate{ca.Leaf(t, mtlstest.LeafSpec{SPIFFEID: proxyID, DNSNames: []string{"proxy.test"}}).TLS},
			ClientAuth:   tls.RequireAndVerifyClientCert,
			ClientCAs:    clientRoots,
			MinVersion:   tls.VersionTLS13,
		}
		proxy.StartTLS()
		t.Cleanup(proxy.Close)

		dir := mtlstest.WriteFiles(t, ca.Leaf(t, mtlstest.LeafSpec{SPIFFEID: builderID}), ca.BundlePEM())
		process, err := mtls.NewProcess(t.Context(), noop.NewMeterProvider(), nil, logger.NewNopLogger(),
			mtls.WithFileConfig(mtls.FileConfig{CertFile: dir.CertFile, KeyFile: dir.KeyFile, CAFile: dir.CAFile}))
		require.NoError(t, err)
		hop, err := process.Hop("registry-proxy", "", mtls.HopSettings{Mode: "on", Expect: []string{proxyID}, ServerName: "proxy.test"})
		require.NoError(t, err)

		pull(t, &url.URL{Scheme: "http", Host: proxy.Listener.Addr().String()}, hop)
		_, seen := clients.Load(builderID)
		assert.True(t, seen)
		assert.Zero(t, registryClientCerts.Load())
	})

	t.Run("no-mirror anonymous Docker Hub pull uses proxy and fails when proxy is down", func(t *testing.T) {
		t.Parallel()

		ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		deadAddr := ln.Addr().String()
		require.NoError(t, ln.Close())

		puller := NewPuller(dockerhub.NewNoopRemoteRepository(), WithProxy(&url.URL{Scheme: "http", Host: deadAddr}, mtls.ClientConfig{}))
		_, err = puller.Pull(t.Context(), "ubuntu:24.04", nil)
		require.ErrorIs(t, err, ErrRegistryProxyUnavailable)
	})

	t.Run("proxy mTLS failure returns ErrRegistryProxyUnavailable", func(t *testing.T) {
		t.Parallel()

		ca := mtlstest.NewRootCA(t, "client-ca")
		otherCA := mtlstest.NewRootCA(t, "untrusted-proxy-ca")
		proxy := httptest.NewUnstartedServer(http.HandlerFunc(tunnel))
		proxy.TLS = &tls.Config{
			Certificates: []tls.Certificate{otherCA.Leaf(t, mtlstest.LeafSpec{SPIFFEID: proxyID, DNSNames: []string{"proxy.test"}}).TLS},
			MinVersion:   tls.VersionTLS13,
		}
		proxy.StartTLS()
		t.Cleanup(proxy.Close)

		dir := mtlstest.WriteFiles(t, ca.Leaf(t, mtlstest.LeafSpec{SPIFFEID: builderID}), ca.BundlePEM())
		process, err := mtls.NewProcess(t.Context(), noop.NewMeterProvider(), nil, logger.NewNopLogger(),
			mtls.WithFileConfig(mtls.FileConfig{CertFile: dir.CertFile, KeyFile: dir.KeyFile, CAFile: dir.CAFile}))
		require.NoError(t, err)
		hop, err := process.Hop("registry-proxy", "", mtls.HopSettings{Mode: "on", Expect: []string{proxyID}, ServerName: "proxy.test"})
		require.NoError(t, err)

		puller := NewPuller(dockerhub.NewNoopRemoteRepository(), WithProxy(&url.URL{Scheme: "http", Host: proxy.Listener.Addr().String()}, hop))
		_, err = puller.Pull(t.Context(), imageRef, nil)
		require.ErrorIs(t, err, ErrRegistryProxyUnavailable)
	})

	t.Run("proxy policy denial stays distinct from proxy outage", func(t *testing.T) {
		t.Parallel()

		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("X-Smokescreen-Error", "denied by policy")
			w.WriteHeader(http.StatusProxyAuthRequired)
		}))
		t.Cleanup(proxy.Close)
		proxyURL, err := url.Parse(proxy.URL)
		require.NoError(t, err)

		puller := NewPuller(dockerhub.NewNoopRemoteRepository(), WithProxy(proxyURL, mtls.ClientConfig{}))
		_, err = puller.Pull(t.Context(), imageRef, nil)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrRegistryProxyUnavailable)
	})

	t.Run("registry auth rejection stays distinct from proxy outage", func(t *testing.T) {
		t.Parallel()

		authRegistry := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		}))
		t.Cleanup(authRegistry.Close)
		authRoots := x509.NewCertPool()
		authRoots.AddCert(authRegistry.Certificate())

		proxy := httptest.NewServer(http.HandlerFunc(tunnel))
		t.Cleanup(proxy.Close)
		proxyURL, err := url.Parse(proxy.URL)
		require.NoError(t, err)

		puller := NewPuller(dockerhub.NewNoopRemoteRepository(), WithProxy(proxyURL, mtls.ClientConfig{}))
		tr := puller.transport.(*http.Transport)
		tr.TLSClientConfig = &tls.Config{RootCAs: authRoots, MinVersion: tls.VersionTLS12}
		t.Cleanup(tr.CloseIdleConnections)

		authRef := strings.TrimPrefix(authRegistry.URL, "https://") + "/private/image:latest"
		_, err = puller.Pull(t.Context(), authRef, nil)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrRegistryProxyUnavailable)
	})

	t.Run("canceling context aborts a hanging registry pull", func(t *testing.T) {
		t.Parallel()

		started := make(chan struct{})
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })

		hangingRegistry := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-started:
			default:
				close(started)
			}
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}))
		t.Cleanup(hangingRegistry.Close)
		hangRoots := x509.NewCertPool()
		hangRoots.AddCert(hangingRegistry.Certificate())

		proxy := httptest.NewServer(http.HandlerFunc(tunnel))
		t.Cleanup(proxy.Close)
		proxyURL, err := url.Parse(proxy.URL)
		require.NoError(t, err)

		puller := NewPuller(dockerhub.NewNoopRemoteRepository(), WithProxy(proxyURL, mtls.ClientConfig{}))
		tr := puller.transport.(*http.Transport)
		tr.TLSClientConfig = &tls.Config{RootCAs: hangRoots, MinVersion: tls.VersionTLS12}
		t.Cleanup(tr.CloseIdleConnections)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() {
			<-started
			cancel()
		}()

		hangRef := strings.TrimPrefix(hangingRegistry.URL, "https://") + "/hang/image:latest"
		_, err = puller.Pull(ctx, hangRef, nil)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrRegistryProxyUnavailable)
	})
}

type configErrImage struct {
	containerregistry.Image

	err error
}

func (i configErrImage) ConfigFile() (*containerregistry.ConfigFile, error) {
	return nil, i.err
}

func TestVerifyImagePlatformPreservesProxyUnavailable(t *testing.T) {
	t.Parallel()

	internal := errors.New("dial tcp 10.0.0.5:4750: connection refused")
	err := verifyImagePlatform(
		t.Context(),
		configErrImage{err: fmt.Errorf("%w: %w", ErrRegistryProxyUnavailable, internal)},
		DefaultPlatform(),
		"registry.example.com/test/image:latest",
	)
	require.ErrorIs(t, err, ErrRegistryProxyUnavailable)
	require.NotErrorIs(t, err, internal)
	assert.NotContains(t, err.Error(), "10.0.0.5")

	other := errors.New("corrupt config json")
	err = verifyImagePlatform(t.Context(), configErrImage{err: other}, DefaultPlatform(), "registry.example.com/test/image:latest")
	require.Error(t, err)
	require.NotErrorIs(t, err, ErrRegistryProxyUnavailable)
	assert.NotContains(t, err.Error(), "corrupt config json")
}
