//go:build linux

package smoketest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/config"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
)

// fullCacheEnv opts in to the tests that fill a sandbox cache volume. Its value
// is a directory that keeps the downloads and the built templates between runs.
const fullCacheEnv = "SMOKE_FULL_CACHE_DIR"

const (
	mib = int64(1) << 20

	smallCacheSize = 512 * mib
)

type cacheEnv struct {
	infra   *testInfra
	source  *ldtestdata.TestDataSource
	dataDir string
	// small is the volume that holds the writable disk caches.
	small string
	image func() string
}

// newCacheEnv sets up the infrastructure with the sandbox caches on a volume of
// their own of size bytes; 0 leaves them on the data directory's filesystem.
func newCacheEnv(t *testing.T, size int64, fcVersions ...string) (*cacheEnv, context.Context) {
	t.Helper()
	dataDir := os.Getenv(fullCacheEnv)
	if dataDir == "" {
		t.Skip(fullCacheEnv + " is not set")
	}
	checkPrerequisites(t, failWhenMissing)
	setupLocalDirs(t, dataDir)
	setupEnvVars(t, dataDir, findOrBuildEnvd(t, failWhenMissing))
	downloadKernel(t, dataDir, featureflags.DefaultKernelVersion)
	for _, version := range append(fcVersions, featureflags.DefaultFirecrackerVersion) {
		downloadFC(t, dataDir, version)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	t.Cleanup(cancel)
	e := &cacheEnv{dataDir: dataDir, source: ldtestdata.DataSource()}
	if size > 0 {
		e.small = mountVolume(t, size)
		t.Setenv("SANDBOX_CACHE_DIR", e.small)
	}
	flags, err := featureflags.NewClientWithDatasource(e.source)
	require.NoError(t, err)
	e.infra = newTestInfraWithFlags(t, ctx, flags)
	t.Cleanup(func() { e.infra.close(context.WithoutCancel(ctx)) })
	e.image = sync.OnceValue(func() string { return prepareSmokeImage(t, ctx) })

	return e, ctx
}

func mountVolume(t *testing.T, size int64) string {
	t.Helper()
	dir := t.TempDir()
	image, mount := filepath.Join(dir, "volume.img"), filepath.Join(dir, "volume")
	require.NoError(t, os.Mkdir(mount, 0o755))
	f, err := os.Create(image)
	require.NoError(t, err)
	require.NoError(t, f.Truncate(size))
	require.NoError(t, f.Close())
	fs := cmp.Or(os.Getenv("SMOKE_FULL_CACHE_FS"), "ext4")
	run := func(name string, args ...string) {
		out, err := exec.CommandContext(context.WithoutCancel(t.Context()), name, args...).CombinedOutput()
		require.NoError(t, err, "%s %v: %s", name, args, out)
	}
	run("mkfs."+fs, "-q", image)
	run("mount", "-o", "loop", image, mount)
	t.Cleanup(func() { run("umount", mount) })

	return mount
}

func (e *cacheEnv) freeMiB(t *testing.T) int64 {
	t.Helper()
	var st unix.Statfs_t
	require.NoError(t, unix.Statfs(e.small, &st))

	return int64(st.Bavail) * st.Bsize / mib
}

// template returns the named build with fcVersion, made on first use.
func (e *cacheEnv) template(t *testing.T, ctx context.Context, name, fcVersion string) string {
	t.Helper()
	idFile := filepath.Join(e.dataDir, name+"-"+fcVersion+".build")
	if id, err := os.ReadFile(idFile); err == nil {
		return string(id)
	}
	buildID, force := uuid.NewString(), true
	buildCtx, cancel := context.WithTimeout(ctx, smokeBuildTimeout)
	defer cancel()
	_, err := e.infra.builder.Build(buildCtx, storage.Paths{BuildID: buildID}, config.TemplateConfig{
		Version: templates.TemplateV2LatestVersion, TemplateID: name, Force: &force,
		VCpuCount: 2, MemoryMB: 512, DiskSizeMB: 4096, FreeDiskSizeMB: 4096, HugePages: true,
		KernelVersion: featureflags.DefaultKernelVersion, FirecrackerVersion: fcVersion, FromImage: e.image(),
	}, zaptest.NewLogger(t).Core())
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(idFile, []byte(buildID), 0o600))

	return buildID
}

type cacheGuest struct {
	*sandbox.Sandbox

	env   *cacheEnv
	close func(ctx context.Context) error
}

func (e *cacheEnv) start(t *testing.T, ctx context.Context, buildID string) *cacheGuest {
	t.Helper()
	tmpl, release, err := e.infra.templateCache.GetTemplatePinned(ctx, buildID, false, false)
	require.NoError(t, err)
	t.Cleanup(release)
	meta, err := tmpl.Metadata()
	require.NoError(t, err)
	token := "full-cache"
	sbxConfig := sandbox.NewConfig(sandbox.Config{
		BaseTemplateID: "full-cache", Vcpu: 2, RamMB: 512, HugePages: true,
		Envd: sandbox.EnvdMetadata{Vars: map[string]string{}, AccessToken: &token, Version: "1.0.0"},
		FirecrackerConfig: fc.Config{
			KernelVersion: meta.Template.KernelVersion, FirecrackerVersion: meta.Template.FirecrackerVersion,
		},
	})
	runtime := sandboxtypes.RuntimeMetadata{
		TemplateID: "full-cache", TeamID: "smoke", ExecutionID: uuid.NewString(),
		SandboxID: "sbx-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16],
	}
	var sbx *sandbox.Sandbox
	if meta.IsFilesystemOnly() {
		sbx, err = e.infra.factory.RebootSandbox(ctx, tmpl, sbxConfig, runtime, time.Now().Add(time.Hour), nil, false, false, nil)
	} else {
		sbx, err = e.infra.factory.ResumeSandbox(ctx, tmpl, sbxConfig, runtime, time.Now(), time.Now().Add(time.Hour), nil)
	}
	require.NoError(t, err)
	g := &cacheGuest{Sandbox: sbx, env: e}
	var once sync.Once
	var closeErr error
	g.close = func(ctx context.Context) error {
		once.Do(func() { closeErr = sbx.Close(ctx) })

		return closeErr
	}
	t.Cleanup(func() { _ = g.close(context.WithoutCancel(ctx)) })

	return g
}

// try runs a command in the guest as root and returns its combined output.
func (g *cacheGuest) try(ctx context.Context, command string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	stream, err := g.StartEnvdSystemShell(ctx, "/bin/bash", []string{"-c", command}, "root", 3*time.Minute)
	if err != nil {
		return "", err
	}
	defer stream.Close()
	var out strings.Builder
	for stream.Receive() {
		event := stream.Msg().GetEvent()
		if data := event.GetData(); data != nil {
			out.Write(data.GetStdout())
			out.Write(data.GetStderr())
		}
		if end := event.GetEnd(); end != nil {
			if end.GetExitCode() != 0 {
				return out.String(), fmt.Errorf("exit code %d: %s", end.GetExitCode(), out.String())
			}

			return strings.TrimSpace(out.String()), nil
		}
	}

	return out.String(), errors.Join(errors.New("the command stream ended early"), stream.Err())
}

func (g *cacheGuest) sh(t *testing.T, ctx context.Context, command string) string {
	t.Helper()
	out, err := g.try(ctx, command)
	require.NoError(t, err, command)

	return out
}

// pause snapshots the sandbox into a build the template cache can start.
func (g *cacheGuest) pause(ctx context.Context, opts ...sandbox.PauseOption) (string, error) {
	meta, err := g.Template.Metadata()
	if err != nil {
		return "", err
	}
	buildID := uuid.NewString()
	meta = meta.SameVersionTemplate(metadata.TemplateMetadata{
		BuildID: buildID, KernelVersion: g.Config.FirecrackerConfig.KernelVersion, FirecrackerVersion: g.Config.FirecrackerConfig.FirecrackerVersion,
	})
	snapshot, err := g.Pause(ctx, meta, sandbox.SnapshotUseCasePause, opts...)
	if err != nil {
		return "", err
	}
	_, err = g.env.infra.templateCache.AddSnapshot(ctx, buildID, sbxtemplate.SnapshotLineage{Origin: storage.ObjectOriginPause},
		snapshot.MemorySnapshot.DiffHeader, snapshot.RootfsDiffHeader, snapshot.Snapfile, snapshot.Metafile,
		snapshot.MemorySnapshot.Diff, snapshot.RootfsDiff, snapshot.MemorySnapshot.ProvisionalDiffHeader,
		snapshot.MemorySnapshot.ProvisionalDiff, snapshot.MemorySnapshot.ProvisionalCreatedAt, snapshot.MemorySnapshot.ProvisionalSwapDone)

	return buildID, err
}

// TestFailedFoldKeepsTheSandbox checks that a sandbox keeps its data when the
// fold after an in-place checkpoint fails.
func TestFailedFoldKeepsTheSandbox(t *testing.T) { //nolint:paralleltest // fills a volume
	e, ctx := newCacheEnv(t, smallCacheSize)
	build := e.template(t, ctx, "full-cache", featureflags.DefaultFirecrackerVersion)
	g := e.start(t, ctx, build)
	sum := g.sh(t, ctx, "head -c 96M /dev/urandom > /mine && sync && sha256sum /mine")
	paused, err := g.pause(ctx, sandbox.WithMaintainSandbox())
	require.NoError(t, err, "the device's buffers are written back")

	ballast, err := os.Create(filepath.Join(e.small, "ballast"))
	require.NoError(t, err)
	defer ballast.Close()
	require.NoError(t, unix.Fallocate(int(ballast.Fd()), 0, 0, (e.freeMiB(t)-48)*mib))

	unreserved := func(context.Context, int64) (func(), error) { return func() {}, nil }
	_, err = g.pause(ctx, sandbox.WithMaintainSandbox(), sandbox.WithDeferredRootfsExport(unreserved))
	require.NoError(t, err, "the checkpoint is taken before the fold")
	// The next capture waits for the fold.
	_, err = g.pause(ctx, sandbox.WithMaintainSandbox())
	t.Logf("the capture after the failed fold: %v", err)
	require.ErrorContains(t, err, "fold sealed rootfs cache")
	require.Equal(t, sum, g.sh(t, ctx, "echo 3 > /proc/sys/vm/drop_caches; sha256sum /mine"))
	t.Logf("close: %v", g.close(ctx))
	require.NoError(t, os.Remove(ballast.Name()))
	next := e.start(t, ctx, paused)
	require.Equal(t, sum, next.sh(t, ctx, "sha256sum /mine"))
	next.sh(t, ctx, "head -c 64M /dev/urandom > /works && sync")
}
