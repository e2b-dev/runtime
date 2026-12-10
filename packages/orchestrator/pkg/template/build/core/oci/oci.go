//go:build linux

package oci

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/dustin/go-humanize"
	"github.com/google/go-containerregistry/pkg/name"
	containerregistry "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/moby/go-archive"
	"github.com/moby/go-archive/chrootarchive"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/filesystem"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/oci/auth"
	"github.com/e2b-dev/infra/packages/shared/pkg/dockerhub"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
	"github.com/e2b-dev/infra/packages/shared/pkg/units"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

var tracer = otel.Tracer("github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/core/oci")

// ErrRegistryProxyUnavailable identifies failures dialing or completing mutual
// TLS with the configured base-image registry proxy, as distinct from proxy
// destination denials or registry errors.
var ErrRegistryProxyUnavailable = errors.New("configured registry proxy is unavailable")

// ImageTooLargeError is returned when the uncompressed Docker image exceeds the maximum filesystem size.
type ImageTooLargeError struct {
	ImageSize int64 // actual uncompressed size in bytes, 0 if unknown
	MaxSize   int64 // maximum filesystem size in bytes
}

func (e *ImageTooLargeError) Error() string {
	if e.ImageSize > 0 {
		return fmt.Sprintf(
			"the uncompressed Docker image size (%s) exceeds the maximum filesystem size (%s). "+
				"Please reduce your Docker image size (e.g., use a smaller base image, multi-stage builds, or remove unnecessary files)",
			humanize.Bytes(uint64(e.ImageSize)),
			humanize.Bytes(uint64(e.MaxSize)),
		)
	}

	return fmt.Sprintf(
		"the Docker image is too large for the maximum filesystem size of %s. "+
			"Please reduce your Docker image size (e.g., use a smaller base image, multi-stage builds, or remove unnecessary files)",
		humanize.Bytes(uint64(e.MaxSize)),
	)
}

// LayerDownloadError is returned when reading an image layer from the registry
// fails partway through the download, or the layer does not match its digest.
// Error returns a message safe to show the user; the underlying cause stays
// reachable through Unwrap.
type LayerDownloadError struct {
	Index int
	Size  int64 // compressed size in bytes
	Err   error
}

func (e *LayerDownloadError) Error() string {
	return fmt.Sprintf(
		"image layer %d (%s) did not download completely and intact from the registry. "+
			"Please retry the build; if it keeps failing, check the image in the registry or split its largest layers into smaller ones",
		e.Index,
		humanize.Bytes(uint64(e.Size)),
	)
}

func (e *LayerDownloadError) Unwrap() error {
	return e.Err
}

// DefaultPlatform returns the OCI platform for image pulls, respecting TARGET_ARCH.
func DefaultPlatform() containerregistry.Platform {
	return containerregistry.Platform{
		OS:           "linux",
		Architecture: utils.TargetArch(),
	}
}

// wrapImagePullError converts technical Docker registry errors into user-friendly messages.
func wrapImagePullError(ctx context.Context, err error, imageRef string) error {
	if err == nil {
		return nil
	}

	proxyAccessDenied := errors.Is(err, dockerhub.ErrRepositoryAccessDenied)
	proxyUnavailable := errors.Is(err, ErrRegistryProxyUnavailable)
	logger.L().Warn(
		ctx,
		"failed to pull image",
		zap.String("image_ref", imageRef),
		zap.Bool("dockerhub_proxy_access_denied", proxyAccessDenied),
		zap.Bool("registry_proxy_unavailable", proxyUnavailable),
		zap.Error(err),
	)

	if proxyAccessDenied {
		// Keep the classification without exposing registry-controlled error details.
		return fmt.Errorf("failed to pull image '%s': %w", imageRef, dockerhub.ErrRepositoryAccessDenied)
	}

	if proxyUnavailable {
		return fmt.Errorf("failed to pull image '%s': %w", imageRef, ErrRegistryProxyUnavailable)
	}

	// Check for transport errors with specific error codes from the registry API
	if transportErr, ok := errors.AsType[*transport.Error](err); ok {
		for _, e := range transportErr.Errors {
			switch e.Code {
			case transport.ManifestUnknownErrorCode:
				return fmt.Errorf("image '%s' not found: the image or tag does not exist in the registry", imageRef)
			case transport.NameUnknownErrorCode:
				return fmt.Errorf("repository '%s' not found: verify the image name is correct", imageRef)
			case transport.UnauthorizedErrorCode:
				return fmt.Errorf("access denied to '%s': authentication required or insufficient permissions", imageRef)
			case transport.DeniedErrorCode:
				return fmt.Errorf("access denied to '%s': you don't have permission to pull this image", imageRef)
			}
		}

		if transportErr.StatusCode != 0 {
			return fmt.Errorf("failed to pull image '%s': registry returned status code %d", imageRef, transportErr.StatusCode)
		}
	}

	return fmt.Errorf("failed to pull image '%s': unable to retrieve image from registry", imageRef)
}

type Puller struct {
	dockerhubRepository dockerhub.RemoteRepository
	transport           http.RoundTripper
	featureFlags        *featureflags.Client
}

type PullerOption func(*Puller)

// NewProxyTransport builds an http.Transport that sends every request through
// proxyURL (including loopback hosts that ProxyFromEnvironment skips), using
// hop for proxy mTLS when configured. Failures dialing or handshaking with the
// proxy itself wrap ErrRegistryProxyUnavailable.
func NewProxyTransport(proxyURL *url.URL, hop mtls.ClientConfig) *http.Transport {
	if proxyURL == nil {
		return nil
	}

	base, ok := remote.DefaultTransport.(*http.Transport)
	if !ok || base == nil {
		base = http.DefaultTransport.(*http.Transport)
	}
	t := base.Clone()
	if hop.Name != "" {
		t = mtls.NewHTTPTransport(hop, base)
		// Hop disables HTTP/2 for direct HTTP/1.1 calls; keep base's setting
		// for the tunneled TLS connection to the registry.
		t.ForceAttemptHTTP2 = base.ForceAttemptHTTP2
	}
	t.Proxy = http.ProxyURL(proxyURL)

	// With t.Proxy set, net/http invokes t.DialContext exclusively to reach the
	// proxy (TCP dial plus proxy mTLS handshake when hop is configured); proxy
	// policy denials (407) and registry errors occur after DialContext succeeds.
	dial := t.DialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		conn, err := dial(ctx, network, addr)
		if err != nil {
			if ctx.Err() != nil {
				return nil, err
			}

			return nil, fmt.Errorf("%w: %w", ErrRegistryProxyUnavailable, err)
		}

		return conn, nil
	}

	return t
}

// WithTransport sets the HTTP RoundTripper used for client registry pulls.
func WithTransport(tr http.RoundTripper) PullerOption {
	if tr == nil {
		return func(*Puller) {}
	}

	return func(p *Puller) { p.transport = tr }
}

// WithProxy routes client registry pulls through proxyURL (including loopback
// hosts that ProxyFromEnvironment skips), using hop for proxy mTLS when
// configured.
func WithProxy(proxyURL *url.URL, hop mtls.ClientConfig) PullerOption {
	if proxyURL == nil {
		return func(*Puller) {}
	}

	return WithTransport(NewProxyTransport(proxyURL, hop))
}

// WithFeatureFlags lets direct pulls evaluate the resume flag. Without a
// client, direct pulls still resume interrupted layer downloads.
func WithFeatureFlags(ff *featureflags.Client) PullerOption {
	return func(p *Puller) { p.featureFlags = ff }
}

func NewPuller(dockerhubRepository dockerhub.RemoteRepository, opts ...PullerOption) *Puller {
	p := &Puller{dockerhubRepository: dockerhubRepository}
	for _, opt := range opts {
		opt(p)
	}

	return p
}

// Transport returns the configured proxy transport, or nil when direct pulls are used.
func (p *Puller) Transport() http.RoundTripper {
	return p.transport
}

func isConfiguredMirror(repo dockerhub.RemoteRepository) bool {
	if repo == nil {
		return false
	}
	_, isNoop := repo.(*dockerhub.NoopRemoteRepository)

	return !isNoop
}

func (p *Puller) Pull(ctx context.Context, tag string, registry *templatemanager.FromImageRegistry) (containerregistry.Image, error) {
	ctx, span := tracer.Start(ctx, "pull-public-docker-image")
	defer span.End()

	ref, err := name.ParseReference(tag)
	if err != nil {
		return nil, fmt.Errorf("invalid image reference '%s': %w", tag, err)
	}

	platform := DefaultPlatform()

	if registry == nil && ref.Context().RegistryStr() == name.DefaultRegistry && isConfiguredMirror(p.dockerhubRepository) {
		img, err := p.dockerhubRepository.GetImage(ctx, tag, platform)
		if err != nil {
			return nil, wrapImagePullError(ctx, err, tag)
		}

		telemetry.ReportEvent(ctx, "pulled public image through docker remote repository proxy")

		err = verifyImagePlatform(ctx, img, platform, tag)
		if err != nil {
			return nil, err
		}

		return img, nil
	}

	transport := p.transport
	if p.featureFlags == nil || p.featureFlags.BoolFlag(ctx, featureflags.BaseImageLayerDownloadResumeFlag) {
		transport = NewResumingTransport(p.transport)
	}

	// Build options
	opts := []remote.Option{remote.WithPlatform(platform), remote.WithContext(ctx)}
	if transport != nil {
		opts = append(opts, remote.WithTransport(transport))
	}
	var authHTTPClient *http.Client
	if p.transport != nil {
		authHTTPClient = &http.Client{Transport: p.transport}
	}

	// Use the auth provider if provided
	if authProvider := auth.NewAuthProvider(registry, authHTTPClient); authProvider != nil {
		authOption, err := authProvider.GetAuthOption(ctx)
		if err != nil {
			if errors.Is(err, ErrRegistryProxyUnavailable) {
				return nil, wrapImagePullError(ctx, err, tag)
			}

			return nil, fmt.Errorf("error getting auth option: %w", err)
		}
		if authOption != nil {
			opts = append(opts, authOption)
		}
	}

	img, err := remote.Image(ref, opts...)
	if err != nil {
		return nil, wrapImagePullError(ctx, err, tag)
	}

	telemetry.ReportEvent(ctx, "pulled public image")

	err = verifyImagePlatform(ctx, img, platform, tag)
	if err != nil {
		return nil, err
	}

	return img, nil
}

func GetImageSize(img containerregistry.Image) (int64, error) {
	imageSize := int64(0)

	layers, err := img.Layers()
	if err != nil {
		return 0, fmt.Errorf("error getting image layers: %w", err)
	}

	for index, layer := range layers {
		layerSize, err := layer.Size()
		if err != nil {
			return 0, fmt.Errorf("error getting layer (%d) size: %w", index, err)
		}
		imageSize += layerSize
	}

	return imageSize, nil
}

func ToExt4(ctx context.Context, logger logger.Logger, img containerregistry.Image, rootfsPath string, maxSize int64, blockSize int64, mkfsOpts filesystem.MakeOptions) (int64, error) {
	ctx, childSpan := tracer.Start(ctx, "oci-to-ext4")
	defer childSpan.End()

	err := filesystem.Make(ctx, rootfsPath, units.BytesToMB(maxSize), blockSize, mkfsOpts)
	if err != nil {
		return 0, fmt.Errorf("error creating ext4 file: %w", err)
	}

	err = ExtractToExt4(ctx, logger, img, rootfsPath, maxSize)
	if err != nil {
		return 0, fmt.Errorf("error extracting image to ext4 filesystem: %w", err)
	}

	// Check the FS integrity first so no errors occur during shrinking
	_, err = filesystem.CheckIntegrity(ctx, rootfsPath, true)
	if err != nil {
		return 0, fmt.Errorf("error checking filesystem integrity after ext4 creation: %w", err)
	}

	// The filesystem is first created with the maximum size, so we need to shrink it to the actual size
	size, err := filesystem.Shrink(ctx, rootfsPath)
	if err != nil {
		return 0, fmt.Errorf("error shrinking ext4 filesystem: %w", err)
	}

	// Check the FS integrity after shrinking
	_, err = filesystem.CheckIntegrity(ctx, rootfsPath, true)
	if err != nil {
		return 0, fmt.Errorf("error checking filesystem integrity after shrinking: %w", err)
	}

	return size, nil
}

func ExtractToExt4(ctx context.Context, l logger.Logger, img containerregistry.Image, rootfsPath string, maxSize int64) error {
	ctx, childSpan := tracer.Start(ctx, "extract-to-ext4")
	defer childSpan.End()

	tempRoot := filepath.Dir(rootfsPath)
	tmpMount, err := os.MkdirTemp(tempRoot, ".ext4-mount-")
	if err != nil {
		return fmt.Errorf("error creating temporary mount point: %w", err)
	}
	defer func() {
		if removeErr := os.RemoveAll(tmpMount); removeErr != nil {
			logger.L().Error(ctx, "error removing temporary mount point", zap.Error(removeErr))
		}
	}()

	err = filesystem.Mount(ctx, rootfsPath, tmpMount)
	if err != nil {
		return fmt.Errorf("error mounting ext4 filesystem: %w", err)
	}
	defer func() {
		if unmountErr := filesystem.Unmount(context.WithoutCancel(ctx), tmpMount); unmountErr != nil {
			logger.L().Error(ctx, "error unmounting ext4 filesystem", zap.Error(unmountErr))
		}
	}()

	logger.L().Debug(ctx, "extracting image to ext4 filesystem",
		zap.String("rootfs_path", rootfsPath),
		zap.String("tmp_mount", tmpMount),
	)

	err = unpackRootfs(ctx, l, img, tmpMount, tempRoot, maxSize)
	if err != nil {
		return fmt.Errorf("error extracting tar to directory: %w", err)
	}

	return nil
}

func ParseEnvs(envs []string) map[string]string {
	envMap := make(map[string]string, len(envs))
	for _, env := range envs {
		if strings.TrimSpace(env) == "" {
			continue
		}
		parts := strings.SplitN(env, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])
		if key != "" && value != "" {
			envMap[key] = value
		}
	}

	return envMap
}

func unpackRootfs(ctx context.Context, l logger.Logger, srcImage containerregistry.Image, destDir string, tempRoot string, maxSize int64) (err error) {
	ctx, childSpan := tracer.Start(ctx, "unpack-rootfs")
	defer childSpan.End()

	ociPath, err := os.MkdirTemp(tempRoot, ".oci-image-")
	if err != nil {
		return fmt.Errorf("while creating temporary file for squashed image: %w", err)
	}
	defer func() {
		if removeErr := os.RemoveAll(ociPath); removeErr != nil {
			logger.L().Error(ctx, "error removing temporary OCI image", zap.Error(removeErr))
		}
	}()

	// Create export of layers in the temporary directory
	layers, err := createExport(ctx, l, srcImage, ociPath)
	if err != nil {
		return fmt.Errorf("while creating export of source image: %w", err)
	}

	// Mount the overlay filesystem with the extracted layers
	mountPath, err := os.MkdirTemp(tempRoot, ".overlayfs-mount-")
	if err != nil {
		return fmt.Errorf("while creating temporary file for squashed image: %w", err)
	}
	defer func() {
		if removeErr := os.RemoveAll(mountPath); removeErr != nil {
			logger.L().Error(ctx, "error removing temporary overlayfs mount point", zap.Error(removeErr))
		}
	}()

	err = filesystem.MountOverlayFS(ctx, layers, mountPath)
	if err != nil {
		return fmt.Errorf("while mounting overlayfs with layers: %w", err)
	}
	defer func() {
		if unmountErr := filesystem.Unmount(context.WithoutCancel(ctx), mountPath); unmountErr != nil {
			logger.L().Error(ctx, "error unmounting overlayfs mount point", zap.Error(unmountErr))
		}
	}()

	// List files in the mount point
	files, err := listFiles(ctx, mountPath)
	if err != nil {
		return fmt.Errorf("while listing files in overlayfs: %w", err)
	}
	l.Info(ctx, "Root filesystem structure: "+strings.Join(files, ", "))

	// Copy files from the overlayfs mount point to the destination directory
	err = copyFiles(ctx, mountPath, destDir)
	if err != nil {
		if strings.Contains(err.Error(), "No space left on device") {
			imageSize, _ := getDirSize(ctx, mountPath)

			return &ImageTooLargeError{ImageSize: imageSize, MaxSize: maxSize}
		}

		return fmt.Errorf("while copying files from overlayfs to destination directory: %w", err)
	}

	return nil
}

func listFiles(ctx context.Context, dir string) ([]string, error) {
	_, childSpan := tracer.Start(ctx, "list-files")
	defer childSpan.End()

	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("while reading directory %s: %w", dir, err)
	}

	return utils.Map(files, func(file os.DirEntry) string {
		return file.Name()
	}), nil
}

// copyFiles uses rsync to copy files from the source directory to the destination directory.
func copyFiles(ctx context.Context, src, dest string) error {
	_, childSpan := tracer.Start(ctx, "copy-files")
	defer childSpan.End()

	// Does the following:
	// Recursion into directories
	// Symlinks
	// Permissions
	// Modification times
	// Group/owner (if possible)
	// Device files and special files
	// Hard links (-H)
	//
	// --whole-file: Copy files without using the delta algorithm, which is faster for local copies
	// --inplace: Update destination files in place, no need to create temporary files
	cmd := exec.CommandContext(ctx, "rsync", "-aH", "--whole-file", "--inplace", src+"/", dest)
	// Pin rsync's working directory to root. When template-manager is exec'd
	// via `nsenter -t 1 -m -u -i -n -w/` into PID 1's namespaces, a child
	// process's inherited CWD can land on a directory that has been unmounted
	// in another mount namespace, causing rsync's receiver to abort at
	// startup with `getcwd(): No such file or directory (2)`. `/` is always
	// present in the host mount namespace, so anchoring there is safe.
	cmd.Dir = "/"
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("while copying files from %s to %s: %w: %s", src, dest, err, string(out))
	}

	return nil
}

// createExport extracts the layers of the source image into a temporary directory
// and returns the paths of the extracted layers. The layers are extracted in reverse order
// to maintain the correct order for overlayFS.
// The layers are extracted in parallel to speed up the process.
func createExport(ctx context.Context, logger logger.Logger, srcImage containerregistry.Image, path string) ([]string, error) {
	ctx, childSpan := tracer.Start(ctx, "create-oci-export")
	defer childSpan.End()

	layers, err := srcImage.Layers()
	if err != nil {
		return nil, fmt.Errorf("while getting layers of source image: %w", err)
	}

	layerPaths := make([]string, len(layers))
	var eg errgroup.Group
	for i, l := range layers {
		digest, err := l.Digest()
		if err != nil {
			return nil, fmt.Errorf("failed to get digest of layer %d: %w", i, err)
		}
		size, err := l.Size()
		if err != nil {
			return nil, fmt.Errorf("failed to get size of layer %d: %w", i, err)
		}
		telemetry.ReportEvent(ctx, "uncompressing layer",
			attribute.Int("layer.index", i),
			attribute.String("layer.digest", digest.String()),
			attribute.Int64("layer.size", size),
		)
		logger.Info(ctx, fmt.Sprintf("Uncompressing layer %s %s", digest, humanize.Bytes(uint64(size))))

		// Each layer has to be uniquely named, even if the digest is the same across different layers
		layerPath := filepath.Join(path, fmt.Sprintf("layer-%d-%s", i, strings.ReplaceAll(digest.String(), ":", "-")))
		// Layers need to be reported in reverse order to maintain the correct layer order for overlayfs
		layerPaths[len(layers)-i-1] = layerPath
		eg.Go(func() error {
			err := os.MkdirAll(layerPath, 0o755)
			if err != nil {
				return fmt.Errorf("failed to create directory for layer %d: %w", i, err)
			}

			uncompressed, err := l.Uncompressed()
			if err != nil {
				return fmt.Errorf("failed to get uncompressed layer %d: %w", i, err)
			}
			defer uncompressed.Close()
			rc := &readErrorRecorder{r: uncompressed}
			err = unpackLayer(rc, layerPath)
			if err == nil {
				return nil
			}
			if !errors.Is(err, rc.err) {
				return fmt.Errorf("failed to untar layer %d: %w", i, err)
			}
			if downloadErr := layerDownloadError(ctx, rc.err, i, digest, size); downloadErr != nil {
				return downloadErr
			}

			return fmt.Errorf("failed to untar layer %d: %w", i, err)
		})
	}

	if err := eg.Wait(); err != nil {
		return nil, fmt.Errorf("while extracting layers: %w", err)
	}

	logger.Info(ctx, "Layers extracted")

	return layerPaths, nil
}

// readErrorRecorder keeps the first error, other than io.EOF, returned while
// reading a layer, so a failed unpack can tell a broken download from a local
// failure however the unpacker wraps the error.
type readErrorRecorder struct {
	r   io.Reader
	err error
}

func (r *readErrorRecorder) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if err != nil && r.err == nil && err != io.EOF {
		r.err = err
	}

	return n, err
}

// unpackLayer unpacks the layer, then reads the stream past the tar end marker
// so the registry reader verifies the layer digest.
func unpackLayer(rc *readErrorRecorder, layerPath string) error {
	// Use chrootarchive (same mechanism as the Docker daemon's layer unpacking).
	// Note: layers with redundant nested whiteouts (.wh.foo + foo/.wh.bar)
	// are not supported and fail here with ENOTDIR — same as stock Docker
	// (both overlay2 and containerd snapshotter reject such images).
	if err := chrootarchive.UntarUncompressed(rc, layerPath, &archive.TarOptions{
		WhiteoutFormat: archive.OverlayWhiteoutFormat,
	}); err != nil {
		return err
	}
	if rc.err != nil {
		return rc.err
	}
	_, err := io.Copy(io.Discard, rc)

	return err
}

// layerDownloadError returns a LayerDownloadError for readErr, the error that
// interrupted reading layer index, or nil when readErr is nil or must keep its
// own classification: a cancelled or timed-out build, or an unavailable
// registry proxy.
func layerDownloadError(ctx context.Context, readErr error, index int, digest containerregistry.Hash, size int64) error {
	if readErr == nil ||
		errors.Is(readErr, context.Canceled) ||
		errors.Is(readErr, context.DeadlineExceeded) ||
		errors.Is(readErr, ErrRegistryProxyUnavailable) {
		return nil
	}

	logger.L().Warn(ctx, "image layer download interrupted",
		zap.Int("layer_index", index),
		zap.String("layer_digest", digest.String()),
		zap.Int64("layer_size", size),
		zap.Error(readErr),
	)

	return &LayerDownloadError{Index: index, Size: size, Err: readErr}
}

// getDirSize returns the total disk usage of a directory in bytes using du -sb.
func getDirSize(ctx context.Context, dir string) (int64, error) {
	cmd := exec.CommandContext(ctx, "du", "-sb", dir)
	out, err := cmd.Output()
	if err != nil {
		return 0, fmt.Errorf("error running du: %w", err)
	}

	fields := strings.Fields(strings.TrimSpace(string(out)))
	if len(fields) == 0 {
		return 0, fmt.Errorf("unexpected du output: %s", string(out))
	}

	size, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("error parsing du output: %w", err)
	}

	return size, nil
}

func verifyImagePlatform(ctx context.Context, img containerregistry.Image, platform containerregistry.Platform, imageRef string) error {
	config, err := img.ConfigFile()
	if err != nil {
		proxyUnavailable := errors.Is(err, ErrRegistryProxyUnavailable)
		logger.L().Warn(
			ctx,
			"failed to get image config file",
			zap.String("image_ref", imageRef),
			zap.Bool("registry_proxy_unavailable", proxyUnavailable),
			zap.Error(err),
		)
		if proxyUnavailable {
			return fmt.Errorf("failed to inspect image '%s': %w", imageRef, ErrRegistryProxyUnavailable)
		}

		return fmt.Errorf("failed to inspect image '%s': unable to retrieve image metadata from registry", imageRef)
	}
	if config.Architecture != platform.Architecture {
		return fmt.Errorf("image architecture %q does not match expected %q", config.Architecture, platform.Architecture)
	}

	return nil
}
