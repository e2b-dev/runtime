//go:build linux

package oci

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/shared/pkg/dockerhub"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

const testBlobPath = "/v2/test/image/blobs/sha256:test"

// abortAfter writes at most limit bytes of the response, then drops the
// connection, like a peer resetting the download partway through.
type abortAfter struct {
	http.ResponseWriter

	limit int
}

func (w *abortAfter) Write(p []byte) (int, error) {
	if len(p) > w.limit {
		n, _ := w.ResponseWriter.Write(p[:w.limit])
		w.limit -= n
		w.ResponseWriter.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}
	n, err := w.ResponseWriter.Write(p)
	w.limit -= n

	return n, err
}

func randomBlob(t *testing.T) []byte {
	t.Helper()

	blob := make([]byte, 1<<20)
	_, err := rand.Read(blob)
	require.NoError(t, err)

	return blob
}

func testResumingTransport() http.RoundTripper {
	tr := NewResumingTransport(nil).(*resumingTransport)
	tr.base = http.DefaultTransport.(*http.Transport).Clone()
	tr.backoff = 0

	return tr
}

func get(t *testing.T, tr http.RoundTripper, url string) ([]byte, error) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	require.NoError(t, err)
	client := &http.Client{Transport: tr}
	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	return io.ReadAll(resp.Body)
}

func TestResumingTransportContinuesInterruptedBody(t *testing.T) {
	t.Parallel()

	blob := randomBlob(t)

	const (
		honor  = "honors"
		ignore = "ignores"
		refuse = "refuses"
	)
	tests := []struct {
		rangeSupport string
		wantRanges   []string
	}{
		{rangeSupport: honor, wantRanges: []string{"", "bytes=300000-1048575", "bytes=600000-1048575"}},
		{rangeSupport: ignore, wantRanges: []string{"", "bytes=300000-1048575", "bytes=600000-1048575"}},
		{rangeSupport: refuse, wantRanges: []string{"", "bytes=300000-1048575", "", ""}},
	}

	for _, tc := range tests {
		t.Run("server "+tc.rangeSupport+" range", func(t *testing.T) {
			t.Parallel()

			var mu sync.Mutex
			var ranges []string
			served := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == testBlobPath {
					http.Redirect(w, r, "/download", http.StatusTemporaryRedirect)

					return
				}

				mu.Lock()
				defer mu.Unlock()
				ranges = append(ranges, r.Header.Get("Range"))

				ranged := r.Header.Get("Range") != ""
				if ranged && tc.rangeSupport == refuse {
					w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)

					return
				}
				if tc.rangeSupport != honor {
					r.Header.Del("Range")
					ranged = false
				}

				served++
				if served <= 2 {
					start := 0
					if ranged {
						start = 300000 * (served - 1)
					}
					w = &abortAfter{ResponseWriter: w, limit: 300000*served - start}
				}
				http.ServeContent(w, r, "blob", time.Time{}, bytes.NewReader(blob))
			}))
			t.Cleanup(server.Close)

			got, err := get(t, testResumingTransport(), server.URL+testBlobPath)
			require.NoError(t, err)
			assert.Equal(t, blob, got)
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, tc.wantRanges, ranges)
		})
	}
}

func TestResumingTransportGivesUp(t *testing.T) {
	t.Parallel()

	blob := randomBlob(t)
	tests := []struct {
		name         string
		path         string
		status       int
		contentRange string
		wantRequests int
	}{
		{name: "server unavailable", path: testBlobPath, status: http.StatusServiceUnavailable, wantRequests: 5},
		{name: "range refused and full retry fails", path: testBlobPath, status: http.StatusRequestedRangeNotSatisfiable, wantRequests: 5},
		{name: "incorrect range end", path: testBlobPath, status: http.StatusPartialContent, contentRange: fmt.Sprintf("bytes 1000-%d/%d", len(blob), len(blob)), wantRequests: 5},
		{name: "manifest is not resumed", path: "/v2/test/image/manifests/latest", status: http.StatusServiceUnavailable, wantRequests: 1},
		{name: "token response is not resumed", path: "/token", status: http.StatusServiceUnavailable, wantRequests: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var requests atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) == 1 {
					http.ServeContent(&abortAfter{ResponseWriter: w, limit: 1000}, r, "blob", time.Time{}, bytes.NewReader(blob))

					return
				}
				w.Header().Set("Content-Range", tc.contentRange)
				w.WriteHeader(tc.status)
				if tc.status == http.StatusPartialContent {
					_, _ = w.Write(blob[1000:])
				}
			}))
			t.Cleanup(server.Close)

			got, err := get(t, testResumingTransport(), server.URL+tc.path)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			assert.Equal(t, blob[:1000], got)
			assert.EqualValues(t, tc.wantRequests, requests.Load())
		})
	}
}

func TestResumingTransportStopsWhenRequestIsCancelled(t *testing.T) {
	t.Parallel()

	blob := randomBlob(t)
	var requests atomic.Int64
	ctx, cancel := context.WithCancel(t.Context())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.ServeContent(&abortAfter{ResponseWriter: w, limit: 1000}, r, "blob", time.Time{}, bytes.NewReader(blob))
	}))
	t.Cleanup(server.Close)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+testBlobPath, nil)
	require.NoError(t, err)
	resp, err := testResumingTransport().RoundTrip(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	cancel()

	_, err = io.ReadAll(resp.Body)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int64(1), requests.Load())
}

// The registry client verifies the layer digest over the resumed stream, so a
// layer that unpacks whole shows the resume spliced the right bytes.
func TestPullResumesInterruptedLayer(t *testing.T) {
	t.Parallel()

	for _, resume := range []bool{true, false} {
		t.Run(fmt.Sprintf("resume=%t", resume), func(t *testing.T) {
			t.Parallel()

			testPullResumesInterruptedLayer(t, resume)
		})
	}
}

func testPullResumesInterruptedLayer(t *testing.T, resume bool) {
	t.Helper()

	blob := randomBlob(t)
	var layerTar bytes.Buffer
	tw := tar.NewWriter(&layerTar)
	require.NoError(t, tw.WriteHeader(&tar.Header{Name: "blob", Mode: 0o644, Size: int64(len(blob))}))
	_, err := tw.Write(blob)
	require.NoError(t, err)
	require.NoError(t, tw.Close())

	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(layerTar.Bytes())), nil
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

	var interrupted atomic.Bool
	registryHandler := registry.New()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/blobs/"+digest.String()) && interrupted.CompareAndSwap(false, true) {
			w = &abortAfter{ResponseWriter: w, limit: 100000}
		}
		registryHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	imageRef := strings.TrimPrefix(server.URL, "http://") + "/test/image:latest"
	ref, err := name.ParseReference(imageRef)
	require.NoError(t, err)
	require.NoError(t, remote.Write(ref, image))

	source := ldtestdata.DataSource()
	source.Update(source.Flag(featureflags.BaseImageLayerDownloadResumeFlag.Key()).VariationForAll(resume))
	flags, err := featureflags.NewClientWithDatasource(source)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

	img, err := NewPuller(dockerhub.NewNoopRemoteRepository(), WithFeatureFlags(flags)).Pull(t.Context(), imageRef, nil)
	require.NoError(t, err)
	dirs, err := createExport(t.Context(), logger.NewNopLogger(), img, t.TempDir())
	if !resume {
		_, ok := errors.AsType[*LayerDownloadError](err)
		assert.True(t, ok, "LayerDownloadError in %v", err)

		return
	}
	require.NoError(t, err)
	require.Len(t, dirs, 1)

	got, err := os.ReadFile(filepath.Join(dirs[0], "blob"))
	require.NoError(t, err)

	assert.True(t, interrupted.Load(), "the layer download was never interrupted")
	assert.Equal(t, blob, got)
}
