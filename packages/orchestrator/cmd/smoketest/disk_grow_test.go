//go:build linux && diskgrow

package smoketest

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-sdk-common/v3/ldvalue"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"golang.org/x/sys/unix"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template/peerclient"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/config"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/consts"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	sbxlogger "github.com/e2b-dev/infra/packages/shared/pkg/logger/sandbox"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	storageheader "github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// The disk growth tests grow the root disk of real microVMs. They are opt-in,
// with the build tag diskgrow, and belong on a disposable machine: they need
// root, KVM, NBD and huge pages, and some of them stop or kill the hypervisor.
//
// "make test-disk-grow HOST_ENVD_PATH=..." in this module runs them. The test of a
// full cache volume needs DISK_GROW_SMALL_CACHE besides, a directory on a
// filesystem of its own of about 6 GiB, and is skipped without it.
//
// DISK_GROW_DATA is where they keep their templates between runs. HOST_ENVD_PATH has
// to name an envd that reports at least utils.MinEnvdVersionForFsGrow.
// DISK_GROW_GUEST is a directory with diskload built for the guest.
const (
	diskGrowDataEnv  = "DISK_GROW_DATA"
	diskGrowGuestEnv = "DISK_GROW_GUEST"

	// oldestGrowKernel is the oldest guest kernel in the public artifact bucket.
	oldestGrowKernel = "vmlinux-6.1.102"

	growToken = "disk-grow"
	gib       = int64(1) << 30
)

type growTemplate struct {
	name, kernel, engine string
	firecracker          string // the default version when empty
	sparseSuper2         bool
	parent               string // the build it starts from, an image when empty
}

var (
	growable     = growTemplate{name: "growable", kernel: featureflags.DefaultKernelVersion, engine: "Sync"}
	growableOld  = growTemplate{name: "growable-old-kernel", kernel: oldestGrowKernel, engine: "Sync"}
	asBuiltToday = growTemplate{name: "sparse-super2", kernel: featureflags.DefaultKernelVersion, engine: "Sync", sparseSuper2: true}
)

type growEnv struct {
	infra   *testInfra
	source  *ldtestdata.TestDataSource
	uploads *sandbox.Uploads
	dataDir string
	image   func() string
}

func newGrowEnv(t *testing.T) (*growEnv, context.Context) {
	t.Helper()
	dataDir := os.Getenv(diskGrowDataEnv)
	if dataDir == "" {
		t.Skip(diskGrowDataEnv + " is not set")
	}
	checkPrerequisites(t, failWhenMissing)
	setupLocalDirs(t, dataDir)
	setupEnvVars(t, dataDir, findOrBuildEnvd(t, failWhenMissing))
	for _, kernel := range []string{featureflags.DefaultKernelVersion, oldestGrowKernel} {
		downloadKernel(t, dataDir, kernel)
	}
	for _, version := range featureflags.FirecrackerVersionMap {
		downloadFC(t, dataDir, version)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	t.Cleanup(cancel)
	e := &growEnv{dataDir: dataDir, source: ldtestdata.DataSource()}
	e.source.Update(e.source.Flag(featureflags.SandboxDiskGrowthFlag.Key()).BooleanFlag().VariationForAll(true))
	e.image = sync.OnceValue(func() string { return prepareSmokeImage(t, ctx) })
	flags, err := featureflags.NewClientWithDatasource(e.source)
	require.NoError(t, err)
	e.infra = newTestInfraWithFlags(t, ctx, flags)
	t.Cleanup(func() { e.infra.close(context.WithoutCancel(ctx)) })
	if path := os.Getenv("DISK_GROW_SANDBOX_LOG"); path != "" {
		f, err := os.Create(path)
		require.NoError(t, err)
		t.Cleanup(func() { _ = f.Close() })
		core := zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.Lock(f), zapcore.DebugLevel)
		sbxlogger.SetSandboxLoggerInternal(logger.NewTracedLoggerFromCore(core))
	}
	e.uploads = sandbox.NewUploads(e.infra.templateCache, e.infra.persistence, peerclient.NopResolver(), nil, flags)

	return e, ctx
}

func (e *growEnv) template(t *testing.T, ctx context.Context, tmpl growTemplate) string {
	t.Helper()
	idFile := filepath.Join(e.dataDir, tmpl.name+"-"+e.identity(t, tmpl)+".build")
	if id, err := os.ReadFile(idFile); err == nil {
		return string(id)
	}
	e.source.Update(e.source.Flag(featureflags.BuildExt4OnlineResize.Key()).BooleanFlag().VariationForAll(!tmpl.sparseSuper2))
	e.source.Update(e.source.Flag(featureflags.BuildIoEngine.Key()).ValueForAll(ldvalue.String(tmpl.engine)))

	buildID, force := uuid.NewString(), true
	buildCtx, cancel := context.WithTimeout(ctx, smokeBuildTimeout)
	defer cancel()
	cfg := config.TemplateConfig{
		Version: templates.TemplateV2LatestVersion, TemplateID: tmpl.name, Force: &force,
		VCpuCount: 2, MemoryMB: 512, DiskSizeMB: 512, FreeDiskSizeMB: 512, HugePages: true,
		KernelVersion: tmpl.kernel, FirecrackerVersion: cmp.Or(tmpl.firecracker, featureflags.DefaultFirecrackerVersion),
	}
	if tmpl.parent == "" {
		cfg.FromImage = e.image()
	} else {
		cfg.FromTemplate = &templatemanager.FromTemplateConfig{BuildID: tmpl.parent}
	}
	_, err := e.infra.builder.Build(buildCtx, storage.Paths{BuildID: buildID}, cfg, zaptest.NewLogger(t).Core())
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(idFile, []byte(buildID), 0o600))

	return buildID
}

// identity names everything a build of tmpl is made from: the options, the envd
// and the sources of the builder, which are in this test binary. A stored build
// of anything else is not used again.
func (e *growEnv) identity(t *testing.T, tmpl growTemplate) string {
	t.Helper()
	h := sha256.New()
	fmt.Fprintf(h, "%+v\n", tmpl)
	self, err := os.Executable()
	require.NoError(t, err)
	for _, path := range []string{self, os.Getenv("HOST_ENVD_PATH")} {
		f, err := os.Open(path)
		require.NoError(t, err)
		_, err = io.Copy(h, f)
		require.NoError(t, errors.Join(err, f.Close()))
	}

	return hex.EncodeToString(h.Sum(nil))[:16]
}

type guest struct {
	*sandbox.Sandbox

	env     *growEnv
	release func()
}

func (e *growEnv) config(t *testing.T, tmpl sbxtemplate.Template) (*sandbox.Config, metadata.Template) {
	t.Helper()
	meta, err := tmpl.Metadata()
	require.NoError(t, err)
	token := growToken

	return sandbox.NewConfig(sandbox.Config{
		BaseTemplateID: "disk-grow", Vcpu: 2, RamMB: 512, HugePages: true,
		Envd: sandbox.EnvdMetadata{Vars: map[string]string{}, AccessToken: &token, Version: utils.MinEnvdVersionForFsGrow},
		FirecrackerConfig: fc.Config{
			KernelVersion: meta.Template.KernelVersion, FirecrackerVersion: meta.Template.FirecrackerVersion,
		},
	}), meta
}

func (e *growEnv) start(t *testing.T, ctx context.Context, buildID string) *guest {
	t.Helper()
	g, err := e.tryStart(t, ctx, buildID, func(*sandbox.Config) {})
	require.NoError(t, err, "start %s", buildID)

	return g
}

func (e *growEnv) tryStart(t *testing.T, ctx context.Context, buildID string, configure func(*sandbox.Config)) (*guest, error) {
	t.Helper()
	tmpl, release, err := e.infra.templateCache.GetTemplatePinned(ctx, buildID, false, false)
	require.NoError(t, err)
	cfg, meta := e.config(t, tmpl)
	configure(cfg)
	runtime := sandboxtypes.RuntimeMetadata{
		TemplateID: "disk-grow", TeamID: "smoke", ExecutionID: uuid.NewString(),
		SandboxID: "sbx-" + strings.ReplaceAll(uuid.NewString(), "-", "")[:16],
	}
	var sbx *sandbox.Sandbox
	if meta.IsFilesystemOnly() {
		sbx, err = e.infra.factory.RebootSandbox(ctx, tmpl, cfg, runtime, time.Now().Add(time.Hour), nil, false, false, nil)
	} else {
		sbx, err = e.infra.factory.ResumeSandbox(ctx, tmpl, cfg, runtime, time.Now(), time.Now().Add(time.Hour), nil)
	}
	if err != nil {
		release()

		return nil, err
	}
	g := e.adopt(t, ctx, sbx)
	g.release = sync.OnceFunc(release)

	return g, nil
}

func (e *growEnv) adopt(t *testing.T, ctx context.Context, sbx *sandbox.Sandbox) *guest {
	t.Helper()
	g := &guest{Sandbox: sbx, env: e, release: func() {}}
	t.Cleanup(func() { g.stop(context.WithoutCancel(ctx)) })

	return g
}

func (g *guest) load(ctx context.Context, seconds int) (string, error) {
	content, err := os.ReadFile(filepath.Join(os.Getenv(diskGrowGuestEnv), "diskload"))
	if err != nil {
		return "", err
	}
	client := &http.Client{Timeout: envdRequestTimeout}
	status, err := retryTransportErrors(ctx, envdRequestTimeout, func() (int, error) {
		return writeGuestFile(ctx, client, fmt.Sprintf("http://%s:%d", g.Slot.HostIPString(), consts.DefaultEnvdServerPort), growToken, "/dev/shm/diskload", string(content))
	})
	if err != nil || status != http.StatusOK {
		return "", fmt.Errorf("copy diskload: %d: %w", status, err)
	}

	return g.try(ctx, fmt.Sprintf("chmod +x /dev/shm/diskload && mkdir -p /load && timeout -s KILL %d /dev/shm/diskload /load %d", seconds+40, seconds))
}

func (g *guest) stop(ctx context.Context) {
	_ = g.Close(ctx)
	g.release()
}

func (g *guest) try(ctx context.Context, command string) (string, error) {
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

func (g *guest) sh(t *testing.T, ctx context.Context, command string) string {
	t.Helper()
	out, err := g.try(ctx, command)
	require.NoError(t, err, command)

	return out
}

func (g *guest) num(t *testing.T, ctx context.Context, command string) int64 {
	t.Helper()
	n, err := strconv.ParseInt(g.sh(t, ctx, command), 10, 64)
	require.NoError(t, err, command)

	return n
}

func (g *guest) deviceSize(t *testing.T, ctx context.Context) int64 {
	t.Helper()

	return 512 * g.num(t, ctx, "cat /sys/block/vda/size")
}

// What statfs reports is less than the disk: it leaves out the inode tables.
func (g *guest) requireFilled(t *testing.T, ctx context.Context, size int64) {
	t.Helper()
	require.Equal(t, size, 4096*g.num(t, ctx, "dumpe2fs -h /dev/vda 2>/dev/null | sed -n 's/^Block count: *//p'"))
}

func (g *guest) fsFree(t *testing.T, ctx context.Context) int64 {
	t.Helper()

	return 4096 * g.num(t, ctx, "stat -f -c %a /")
}

func (g *guest) bootID(t *testing.T, ctx context.Context) string {
	t.Helper()

	return g.sh(t, ctx, "cat /proc/sys/kernel/random/boot_id")
}

func (g *guest) grow(t *testing.T, ctx context.Context, size int64) sandbox.DiskGrowth {
	t.Helper()
	took, err := g.GrowDisk(ctx, size)
	require.NoError(t, err)
	require.Equal(t, sandbox.DiskGrowthFilesystem, took.Stage)
	require.Equal(t, size, took.SizeBytes)
	require.Equal(t, size, g.deviceSize(t, ctx))
	g.requireFilled(t, ctx, size)
	g.requireSize(t, size)

	return took
}

func (g *guest) requireSize(t *testing.T, size int64) {
	t.Helper()
	mb, ok := g.DiskSizeMB()
	require.True(t, ok)
	require.Equal(t, size/mib, mb)
}

func (g *guest) writeData(t *testing.T, ctx context.Context, name string, n int) string {
	t.Helper()

	return g.sh(t, ctx, fmt.Sprintf("mkdir -p /data/%[1]s && cd /data/%[1]s && for i in $(seq %[2]d); do head -c 64M /dev/urandom > f$i || exit 1; done; sync; echo 3 > /proc/sys/vm/drop_caches; cat f* | sha256sum", name, n))
}

func (g *guest) checkData(t *testing.T, ctx context.Context, name, sum string) {
	t.Helper()
	assert.Equal(t, sum, g.sh(t, ctx, "echo 3 > /proc/sys/vm/drop_caches; cat /data/"+name+"/f* | sha256sum"), "data %q", name)
}

func (g *guest) capture(ctx context.Context, opts ...sandbox.PauseOption) (buildID string, size uint64, upload func() error, err error) {
	meta, err := g.Template.Metadata()
	if err != nil {
		return "", 0, nil, err
	}
	buildID = uuid.NewString()
	meta = meta.SameVersionTemplate(metadata.TemplateMetadata{
		BuildID: buildID, KernelVersion: g.Config.FirecrackerConfig.KernelVersion, FirecrackerVersion: g.Config.FirecrackerConfig.FirecrackerVersion,
	})
	snapshot, err := g.Pause(ctx, meta, sandbox.SnapshotUseCasePause, opts...)
	if err != nil {
		return "", 0, nil, fmt.Errorf("pause: %w", err)
	}
	header, err := snapshot.RootfsDiffHeader.WaitWithContext(ctx)
	if err != nil {
		return "", 0, nil, fmt.Errorf("rootfs header: %w", err)
	}
	if snapshot.DiskSizeBytes != int64(header.Metadata.Size) {
		return "", 0, nil, fmt.Errorf("the snapshot reports a disk of %d bytes, its header one of %d", snapshot.DiskSizeBytes, header.Metadata.Size)
	}
	finish, err := g.env.infra.templateCache.AddSnapshot(ctx, buildID, sbxtemplate.SnapshotLineage{Origin: storage.ObjectOriginPause},
		snapshot.MemorySnapshot.DiffHeader, snapshot.RootfsDiffHeader, snapshot.Snapfile, snapshot.Metafile,
		snapshot.MemorySnapshot.Diff, snapshot.RootfsDiff, snapshot.MemorySnapshot.ProvisionalDiffHeader,
		snapshot.MemorySnapshot.ProvisionalDiff, snapshot.MemorySnapshot.ProvisionalCreatedAt, snapshot.MemorySnapshot.ProvisionalSwapDone)
	if err != nil {
		return "", 0, nil, fmt.Errorf("add snapshot: %w", err)
	}

	return buildID, header.Metadata.Size, func() error {
		upload, err := sandbox.NewUpload(ctx, g.env.uploads, snapshot, g.env.infra.persistence, storage.CompressConfig{}, g.env.infra.flags, storage.UseCasePause, storage.ObjectMetadata{}, finish)
		if err != nil {
			return fmt.Errorf("new upload: %w", err)
		}
		err = upload.Run(ctx)
		upload.Finish(ctx, err)

		return err
	}, header.Mapping.Validate(header.Metadata.Size, storageheader.PageSize)
}

func (g *guest) pause(ctx context.Context, opts ...sandbox.PauseOption) (string, uint64, error) {
	buildID, size, upload, err := g.capture(ctx, opts...)
	if err != nil {
		return "", 0, err
	}
	if err := upload(); err != nil {
		return "", 0, fmt.Errorf("upload: %w", err)
	}

	stored, err := g.env.storedRootfsHeader(ctx, buildID)
	if err != nil {
		return "", 0, err
	}
	if stored.Metadata.Size != size {
		return "", 0, fmt.Errorf("the stored header says %d bytes, the snapshot's %d", stored.Metadata.Size, size)
	}

	return buildID, stored.Metadata.Size, stored.Mapping.Validate(stored.Metadata.Size, storageheader.PageSize)
}

func (e *growEnv) storedRootfsHeader(ctx context.Context, buildID string) (*storageheader.Header, error) {
	h, _, err := storageheader.LoadHeader(ctx, e.infra.persistence, storage.Paths{BuildID: buildID}.RootfsHeader())

	return h, err
}

// moreThanFits is a size in MiB that the volume of the disks has no room for,
// whatever the tests beside this one free meanwhile. On a volume that has room
// for the largest disk there is no such size, and the test is skipped.
func moreThanFits(t *testing.T, infra *testInfra) int64 {
	t.Helper()
	var st unix.Statfs_t
	require.NoError(t, unix.Statfs(infra.config.StorageConfig.SandboxCacheDir, &st))

	size := int64(st.Blocks)*st.Frsize/mib + 1
	if err := rootfs.CheckGrowth(0, size*mib); err != nil {
		t.Skipf("the cache volume has room for the largest disk there is: %v", err)
	}

	return size
}

// The journal is replayed first, as a mount would.
func (e *growEnv) fsck(t *testing.T, ctx context.Context, buildID string) {
	t.Helper()
	tmpl, release, err := e.infra.templateCache.GetTemplatePinned(ctx, buildID, false, false)
	require.NoError(t, err)
	defer release()
	disk, err := tmpl.Rootfs(ctx)
	require.NoError(t, err)
	size, err := disk.Size(ctx)
	require.NoError(t, err)

	path := filepath.Join(e.dataDir, "fsck-"+buildID+".img")
	defer os.Remove(path)
	f, err := os.Create(path)
	require.NoError(t, err)
	defer f.Close()
	require.NoError(t, f.Truncate(size))
	buf, zero := make([]byte, 4*mib), make([]byte, 4*mib)
	for off := int64(0); off < size; off += int64(len(buf)) {
		p := buf[:min(int64(len(buf)), size-off)]
		_, err := disk.ReadAt(ctx, p, off)
		require.NoError(t, err, "read at %d", off)
		if !bytes.Equal(p, zero[:len(p)]) {
			_, err = f.WriteAt(p, off)
			require.NoError(t, err)
		}
	}
	replay, _ := exec.CommandContext(ctx, "e2fsck", "-E", "journal_only", "-p", path).CombinedOutput()
	out, err := exec.CommandContext(ctx, "e2fsck", "-f", "-n", path).CombinedOutput()
	t.Logf("offline check of %d MiB: journal: %s; e2fsck -fn: err=%v\n%s", size/mib, bytes.TrimSpace(replay), err, out)
	require.NoError(t, err, "e2fsck")
}

func TestDiskGrowGuest(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	for _, tmpl := range []growTemplate{growable, growableOld} {
		e.template(t, ctx, tmpl)
		t.Run(tmpl.kernel, func(t *testing.T) {
			t.Parallel()
			g := e.start(t, ctx, e.template(t, ctx, tmpl))
			before, boot := g.deviceSize(t, ctx), g.bootID(t, ctx)
			g.requireSize(t, before)
			reserved := func() int64 {
				return 4096 * g.num(t, ctx, "dumpe2fs -h /dev/vda 2>/dev/null | sed -n 's/^Reserved block count: *//p'")
			}
			reservedBefore, freeBefore := reserved(), g.fsFree(t, ctx)
			old := g.writeData(t, ctx, "before", 2)

			want := before + 4*gib
			took := g.grow(t, ctx, want)
			fs := took.Filesystem
			t.Logf("guest %s, firecracker %s: %d -> %d MiB; host %s, drive %s, guest %s", g.sh(t, ctx, "uname -r"),
				g.Config.FirecrackerConfig.FirecrackerVersion, before/mib, want/mib, took.Host, took.Drive, took.Guest)
			t.Logf("free for users %d -> %d MiB; envd reports gained %d, free %d, reserved %d MiB; the superblock's reserve %d -> %d MiB",
				freeBefore/mib, g.fsFree(t, ctx)/mib, fs.GainedBytes/mib, fs.FreeBytes/mib, fs.ReservedBytes/mib, reservedBefore/mib, reserved()/mib)
			require.Equal(t, want, fs.DeviceBytes)
			require.Positive(t, fs.GainedBytes)
			// What users cannot have is the superblock's reserve and up to 4096 blocks the kernel keeps for itself.
			require.InDelta(t, reserved()+8*mib, fs.ReservedBytes, float64(8*mib))
			tail := g.sh(t, ctx, fmt.Sprintf("dd if=/dev/vda bs=1M skip=%d count=16 iflag=direct status=none | wc -c", want/mib-16))
			require.Equal(t, strconv.FormatInt(16*mib, 10), tail, "the last blocks can be read")
			g.grow(t, ctx, want)

			g.checkData(t, ctx, "before", old)
			sum := g.writeData(t, ctx, "after", 40)
			require.Equal(t, boot, g.bootID(t, ctx), "no reboot")
			t.Logf("guest kernel log:\n%s", g.sh(t, ctx, "dmesg | grep -iE 'vda|ext4|resiz|error' | tail -12"))

			id, size, err := g.pause(ctx, sandbox.WithFilesystemSnapshot())
			require.NoError(t, err)
			require.Equal(t, uint64(want), size)
			e.fsck(t, ctx, id)
			next := e.start(t, ctx, id)
			next.requireSize(t, want)
			next.checkData(t, ctx, "after", sum)
		})
	}
}

// The current version has to start a snapshot that an old one made after a
// grow.
func TestDiskGrowVersions(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	for _, version := range slices.Sorted(maps.Values(featureflags.FirecrackerVersionMap)) { //nolint:paralleltest // sequential, so a log line belongs to one version
		t.Run(version, func(t *testing.T) {
			g := e.start(t, ctx, e.template(t, ctx, growTemplate{name: "growable-" + version, kernel: featureflags.DefaultKernelVersion, engine: "Sync", firecracker: version}))
			boot, size := g.bootID(t, ctx), g.deviceSize(t, ctx)+2*gib
			t.Logf("firecracker %s, guest kernel %s, sandbox %s", g.Config.FirecrackerConfig.FirecrackerVersion, g.sh(t, ctx, "uname -r"), g.Runtime.SandboxID)
			g.sh(t, ctx, "dmesg -C")
			took := g.grow(t, ctx, size)
			sum := g.writeData(t, ctx, "first", 20)
			require.Equal(t, boot, g.bootID(t, ctx))
			t.Logf("no reboot, capacity seen, filesystem grown; host %s, drive %s; guest log:\n%s", took.Host, took.Drive, g.sh(t, ctx, "dmesg | grep -v WRITE_ZEROES | tail -6"))

			id, headerSize, err := g.pause(ctx)
			require.NoError(t, err)
			require.Equal(t, uint64(size), headerSize)
			g.stop(ctx)
			next := e.start(t, ctx, id)
			require.Equal(t, size, next.deviceSize(t, ctx))
			require.Equal(t, boot, next.bootID(t, ctx))
			next.checkData(t, ctx, "first", sum)
			next.grow(t, ctx, size+gib)
			t.Logf("memory pause and resume at the grown size, then a live grow: ok")
			next.stop(ctx)

			if version == featureflags.DefaultFirecrackerVersion {
				return
			}
			moved, err := e.tryStart(t, ctx, id, func(c *sandbox.Config) {
				c.FirecrackerConfig.FirecrackerVersion = featureflags.DefaultFirecrackerVersion
			})
			if !assert.NoError(t, err, "resume the snapshot of %s on %s", version, featureflags.DefaultFirecrackerVersion) { //nolint:testifylint // the other versions still run
				return
			}
			require.Equal(t, size, moved.deviceSize(t, ctx))
			require.Equal(t, boot, moved.bootID(t, ctx))
			moved.checkData(t, ctx, "first", sum)
			moved.grow(t, ctx, size+gib)
			t.Logf("the same snapshot on %s: resumed at the grown size, data ok, then a live grow: ok", featureflags.DefaultFirecrackerVersion)
		})
	}
}

// startBudget is what the API gives a start, the grow before it included.
const startBudget = 30 * time.Second

func (e *growEnv) tryStartGrown(t *testing.T, ctx, bootCtx context.Context, buildID string, from *guest, size int64) (*guest, error) {
	t.Helper()
	tmpl, release, err := e.infra.templateCache.GetTemplatePinned(ctx, buildID, false, false)
	require.NoError(t, err)
	t.Cleanup(release)
	sbx, err := e.infra.factory.RebootSandboxGrown(bootCtx, tmpl, from.Config.Clone(), from.Runtime, from.GetEndAt(), nil, false, nil, size)
	if err != nil {
		return nil, err
	}

	return e.adopt(t, ctx, sbx), nil
}

// The tools, the grow and the boot need their reads answered before they go on,
// so a read that fails ends a start in the middle.
type cutTemplate struct {
	sbxtemplate.Template

	left   int64 // the reads until then
	cancel context.CancelFunc
}

func (c *cutTemplate) Rootfs(ctx context.Context) (block.ReadonlyDevice, error) {
	device, err := c.Template.Rootfs(ctx)

	return &cutDevice{ReadonlyDevice: device, template: c}, err
}

type cutDevice struct {
	block.ReadonlyDevice

	template *cutTemplate
}

func (d *cutDevice) ReadAt(ctx context.Context, p []byte, off int64) (int, error) {
	if atomic.AddInt64(&d.template.left, -1) == 0 {
		d.template.cancel()
	}

	return d.ReadonlyDevice.ReadAt(ctx, p, off)
}

// The kernel does not grow this filesystem while it is mounted. Templates are
// built like this today.
func TestDiskGrowRestart(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	// The host's tools do this, not ones the orchestrator brings along.
	for _, version := range [][]string{{"e2fsck", "-V"}, {"systemctl", "--version"}} {
		out, err := exec.CommandContext(ctx, version[0], version[1:]...).CombinedOutput()
		require.NoError(t, err)
		t.Logf("%s", out)
	}
	build := e.template(t, ctx, asBuiltToday)

	t.Run("live refused, then restarted", func(t *testing.T) {
		t.Parallel()
		g := e.start(t, ctx, build)
		before, boot := g.deviceSize(t, ctx), g.bootID(t, ctx)
		size := before + 4*gib
		start := time.Now()
		took, err := g.GrowDisk(ctx, size)
		require.ErrorIs(t, err, sandbox.ErrGrowNeedsRestart)
		t.Logf("live, refused in %s: %v", time.Since(start), err)
		require.Equal(t, sandbox.DiskGrowthNone, took.Stage)
		require.Equal(t, before, hostDiskSize(t, g), "nothing was changed")
		require.Equal(t, before, g.deviceSize(t, ctx))
		g.requireSize(t, before)
		sum := g.writeData(t, ctx, "before", 6)

		inMemory, _, err := g.pause(ctx, sandbox.WithMaintainSandbox())
		require.NoError(t, err)
		_, err = e.tryStartGrown(t, ctx, ctx, inMemory, g, size)
		require.ErrorIs(t, err, sandbox.ErrGrowNeedsFilesystemSnapshot)

		start = time.Now()
		id, _, err := g.pause(ctx, sandbox.WithFilesystemSnapshot())
		require.NoError(t, err)
		g.stop(ctx)
		paused := time.Since(start)
		bootCtx, cancel := context.WithTimeout(ctx, startBudget)
		defer cancel()
		next, err := e.tryStartGrown(t, ctx, bootCtx, id, g, size)
		require.NoError(t, err)
		t.Logf("pause with its upload %s, grown and booted %s later", paused, time.Since(start)-paused)
		require.Equal(t, g.Runtime.SandboxID, next.Runtime.SandboxID)
		require.Equal(t, g.Runtime.ExecutionID, next.Runtime.ExecutionID)
		require.True(t, g.GetEndAt().Equal(next.GetEndAt()))
		require.NotEqual(t, boot, next.bootID(t, ctx))
		require.Equal(t, size, next.deviceSize(t, ctx))
		next.requireFilled(t, ctx, size)
		next.requireSize(t, size)
		require.Equal(t, size/mib, next.Config.TotalDiskSizeMB)
		next.checkData(t, ctx, "before", sum)
		after := next.writeData(t, ctx, "after", 20)

		id, headerSize, err := next.pause(ctx, sandbox.WithFilesystemSnapshot())
		require.NoError(t, err)
		require.Equal(t, uint64(size), headerSize)
		next.stop(ctx)
		e.fsck(t, ctx, id)
		last := e.start(t, ctx, id)
		require.Equal(t, size, last.deviceSize(t, ctx))
		last.checkData(t, ctx, "after", after)
	})

	t.Run("the grow is cut off, the snapshot still starts", func(t *testing.T) {
		t.Parallel()
		g := e.start(t, ctx, build)
		before := g.deviceSize(t, ctx)
		sum := g.writeData(t, ctx, "before", 2)
		id, _, err := g.pause(ctx, sandbox.WithFilesystemSnapshot())
		require.NoError(t, err)
		g.stop(ctx)
		for _, reads := range []int64{1, 20, 100} {
			short, cancel := context.WithCancel(ctx)
			tmpl, release, err := e.infra.templateCache.GetTemplatePinned(ctx, id, false, false)
			require.NoError(t, err)
			cut := &cutTemplate{Template: tmpl, left: reads, cancel: cancel}
			_, err = e.infra.factory.RebootSandboxGrown(short, cut, g.Config.Clone(), g.Runtime, g.GetEndAt(), nil, false, nil, before+4*gib)
			cancel()
			release()
			require.ErrorIs(t, err, context.Canceled)
			t.Logf("cut off at read %d of the snapshot's disk: %v", reads, err)
		}
		e.fsck(t, ctx, id)
		next := e.start(t, ctx, id)
		require.Equal(t, before, next.deviceSize(t, ctx))
		next.checkData(t, ctx, "before", sum)
		next.stop(ctx)
		grown, err := e.tryStartGrown(t, ctx, ctx, id, g, before+4*gib)
		require.NoError(t, err, "a later attempt")
		grown.requireFilled(t, ctx, before+4*gib)
		grown.checkData(t, ctx, "before", sum)
	})
}

// The disk keeps the filesystem its parent was made with, and what it can do is
// told by that.
func TestDiskGrowParentTemplate(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	child := growable
	child.name, child.parent = "child-of-sparse-super2", e.template(t, ctx, asBuiltToday)
	g := e.start(t, ctx, e.template(t, ctx, child))
	features := g.sh(t, ctx, "dumpe2fs -h /dev/vda 2>/dev/null | grep features")
	require.Contains(t, features, "sparse_super2")
	size := g.deviceSize(t, ctx)
	_, err := g.GrowDisk(ctx, size+gib)
	require.ErrorIs(t, err, sandbox.ErrGrowNeedsRestart)
	require.Equal(t, size, hostDiskSize(t, g))
	t.Logf("%s; %v", features, err)
}

// coldRecord is what TestDiskGrowColdNode checks in another process.
type coldRecord struct {
	Build string `json:"build"`
	Name  string `json:"name"`
	Sum   string `json:"sum"`
	Size  int64  `json:"size"`
}

func pauseModes() map[string][]sandbox.PauseOption {
	return map[string][]sandbox.PauseOption{
		"memory":              nil,
		"memory-deferred":     {sandbox.WithDeferredRootfsExport()},
		"filesystem":          {sandbox.WithFilesystemSnapshot()},
		"filesystem-deferred": {sandbox.WithFilesystemSnapshot(), sandbox.WithDeferredRootfsExport()},
		"checkpoint":          {sandbox.WithMaintainSandbox()},
		"checkpoint-deferred": {sandbox.WithMaintainSandbox(), sandbox.WithDeferredRootfsExport()},
	}
}

func TestDiskGrowPause(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	e.template(t, ctx, growable)
	var mu sync.Mutex
	var records []coldRecord
	t.Cleanup(func() {
		b, err := json.Marshal(records)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(e.dataDir, "cold.json"), b, 0o600))
	})
	for _, mode := range slices.Sorted(maps.Keys(pauseModes())) {
		opts := pauseModes()[mode]
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			g := e.start(t, ctx, e.template(t, ctx, growable))
			boot := g.bootID(t, ctx)
			old := g.writeData(t, ctx, "before", 1)
			size := g.deviceSize(t, ctx) + 2*gib
			g.grow(t, ctx, size)
			first := g.writeData(t, ctx, "first", 24)

			id, headerSize, err := g.pause(ctx, opts...)
			require.NoError(t, err)
			t.Logf("snapshot header: %d bytes, disk: %d bytes", headerSize, size)
			assert.Equal(t, uint64(size), headerSize)
			if strings.HasPrefix(mode, "checkpoint") {
				g.grow(t, ctx, size+gib)
				sum := g.writeData(t, ctx, "continued", 12)
				g.checkData(t, ctx, "first", first)
				later, laterSize, err := g.pause(ctx)
				require.NoError(t, err)
				require.Equal(t, uint64(size+gib), laterSize)
				cont := e.start(t, ctx, later)
				cont.checkData(t, ctx, "first", first)
				cont.checkData(t, ctx, "continued", sum)
				cont.stop(ctx)
			}
			g.stop(ctx)

			next := e.start(t, ctx, id)
			assert.Equal(t, size, next.deviceSize(t, ctx))
			next.checkData(t, ctx, "before", old)
			next.checkData(t, ctx, "first", first)
			if strings.HasPrefix(mode, "filesystem") {
				assert.NotEqual(t, boot, next.bootID(t, ctx), "a cold boot")
			} else {
				assert.Equal(t, boot, next.bootID(t, ctx), "the same boot")
			}
			size += 2 * gib
			next.grow(t, ctx, size)
			second := next.writeData(t, ctx, "second", 28)
			id, headerSize, err = next.pause(ctx, opts...)
			require.NoError(t, err)
			assert.Equal(t, uint64(size), headerSize)
			next.stop(ctx)
			e.fsck(t, ctx, id)
			last := e.start(t, ctx, id)
			last.checkData(t, ctx, "first", first)
			last.checkData(t, ctx, "second", second)
			assert.Equal(t, size, last.deviceSize(t, ctx))
			last.requireFilled(t, ctx, size)
			t.Logf("guest log: %s", last.sh(t, ctx, "dmesg | grep -iE 'I/O error|ext4.*error|corrupt' | tail -5; true"))
			mu.Lock()
			defer mu.Unlock()
			records = append(records, coldRecord{Build: id, Name: "second", Sum: second, Size: size})
		})
	}
}

// Another process has none of the first one's caches, so all of it comes from
// the template storage.
func TestDiskGrowColdNode(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	b, err := os.ReadFile(filepath.Join(e.dataDir, "cold.json"))
	require.NoError(t, err)
	var records []coldRecord
	require.NoError(t, json.Unmarshal(b, &records))
	require.NotEmpty(t, records)
	for _, r := range records {
		g := e.start(t, ctx, r.Build)
		assert.Equal(t, r.Size, g.deviceSize(t, ctx))
		g.checkData(t, ctx, r.Name, r.Sum)
		t.Logf("%s: %d MiB from storage, data ok", r.Build, r.Size/mib)
		g.stop(ctx)
	}
}

// The checks of a header from before NormalizeFixVersion are not strict.
func TestDiskGrowOldHeader(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	build := e.template(t, ctx, growTemplate{name: "growable-old-header", kernel: featureflags.DefaultKernelVersion, engine: "Sync"})
	h, err := e.storedRootfsHeader(ctx, build)
	require.NoError(t, err)
	was := h.Metadata.Version
	old := h.CloneForUpload(storageheader.NormalizeFixVersion - 1)
	_, _, _, err = storageheader.StoreHeader(ctx, e.infra.persistence, storage.Paths{BuildID: build}.RootfsHeader(), old) //nolint:dogsled // only err matters
	require.NoError(t, err)
	e.infra.templateCache.InvalidateAll()

	for _, mode := range slices.Sorted(maps.Keys(pauseModes())) {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			g := e.start(t, ctx, build)
			size := g.deviceSize(t, ctx) + 2*gib
			g.grow(t, ctx, size)
			sum := g.writeData(t, ctx, "first", 20)
			id, headerSize, err := g.pause(ctx, pauseModes()[mode]...)
			require.NoError(t, err)
			require.Equal(t, uint64(size), headerSize)
			g.stop(ctx)
			stored, err := e.storedRootfsHeader(ctx, id)
			require.NoError(t, err)
			next := e.start(t, ctx, id)
			require.Equal(t, size, next.deviceSize(t, ctx))
			next.checkData(t, ctx, "first", sum)
			next.stop(ctx)
			e.fsck(t, ctx, id)
			t.Logf("template header version %d stored as %d; the snapshot's is %d, %d bytes, mapping complete", was, old.Metadata.Version, stored.Metadata.Version, headerSize)
		})
	}
}

func TestDiskGrowPoweredOff(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	g := e.start(t, ctx, e.template(t, ctx, growable))
	size := g.deviceSize(t, ctx) + 2*gib
	g.grow(t, ctx, size)
	sum := g.writeData(t, ctx, "first", 20)
	// A guest shutdown that ends Firecracker. The default version has no
	// power-off device, so a power-off only halts the vCPUs.
	go func() { _, _ = g.try(ctx, "systemctl reboot") }()
	wait, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	t.Logf("the guest's exit: %v", g.Wait(wait))
	require.NoError(t, wait.Err(), "the guest did not shut down")
	g.HoldPoweredOff() // as the server does then
	id, headerSize, err := g.pause(ctx)
	require.NoError(t, err)
	require.Equal(t, uint64(size), headerSize)
	g.stop(ctx)
	next := e.start(t, ctx, id)
	require.Equal(t, size, next.deviceSize(t, ctx))
	next.requireFilled(t, ctx, size)
	next.checkData(t, ctx, "first", sum)
	t.Log("the powered-off pause keeps the grown size and the data")
}

// A migration's target reads this capture from the stopped guest's own memory
// and disk. It is not uploaded, so its disk is compared with the device.
func TestDiskGrowFrozenCapture(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	for _, files := range []int{1, 20} { //nolint:paralleltest // two sandboxes, one after the other
		t.Run(fmt.Sprintf("%d MiB written", 64*files), func(t *testing.T) {
			g := e.start(t, ctx, e.template(t, ctx, growable))
			size := g.deviceSize(t, ctx) + 2*gib
			g.grow(t, ctx, size)
			g.writeData(t, ctx, "first", files)
			require.True(t, g.FrozenCheckpointEligible(ctx))
			id, headerSize, _, err := g.capture(ctx, sandbox.WithPostCopyCapture(true))
			require.NoError(t, err, "the header covers the whole disk")
			require.Equal(t, uint64(size), headerSize)
			e.fsck(t, ctx, id)

			tmpl, release, err := e.infra.templateCache.GetTemplatePinned(ctx, id, false, false)
			require.NoError(t, err)
			defer release()
			captured, err := tmpl.Rootfs(ctx)
			require.NoError(t, err)
			device, err := os.Open(hostDiskLink(t, g))
			require.NoError(t, err)
			defer device.Close()
			want, got := make([]byte, 4*mib), make([]byte, 4*mib)
			for off := int64(0); off < size; off += int64(len(want)) {
				n := min(int64(len(want)), size-off)
				_, err := device.ReadAt(want[:n], off)
				require.NoError(t, err)
				_, err = captured.ReadAt(ctx, got[:n], off)
				require.NoError(t, err)
				require.True(t, bytes.Equal(want[:n], got[:n]), "the capture differs from the device in the 4 MiB at %d", off)
			}
			t.Logf("%d MiB captured, equal to the device", size/mib)
		})
	}
}

func TestDiskGrowUnhappy(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	build := e.template(t, ctx, growable)

	t.Run("the hypervisor stops, pause, resume, retry", func(t *testing.T) {
		t.Parallel()
		g := e.start(t, ctx, build)
		before := g.deviceSize(t, ctx)
		size := before + 2*gib
		sum := g.writeData(t, ctx, "before", 2)
		pid := firecrackerPID(t, ctx, g)
		start := time.Now()
		took, err := g.growSignalled(t, ctx, size, pid, unix.SIGSTOP)
		bounded := time.Since(start)
		require.Equal(t, "T", processState(t, pid), "it was stopped for the whole call")
		require.NoError(t, unix.Kill(pid, unix.SIGCONT))
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, sandbox.DiskGrowthHost, took.Stage)
		require.Less(t, bounded, 75*time.Second)
		require.Equal(t, size, hostDiskSize(t, g))
		require.Equal(t, size, took.SizeBytes)
		g.requireSize(t, size)
		t.Logf("gave up after %s at stage %q: %v; the guest sees %d MiB", bounded, took.Stage, err, g.deviceSize(t, ctx)/mib)
		id, headerSize, err := g.pause(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(size), headerSize)
		next := e.start(t, ctx, id)
		next.requireSize(t, size)
		next.requireFilled(t, ctx, size) // the start finished the grow
		next.grow(t, ctx, size)
		took, err = next.GrowDisk(ctx, before)
		require.NoError(t, err, "a size below the disk's asks for the disk's")
		require.Equal(t, size, took.SizeBytes)
		require.Equal(t, sandbox.DiskGrowthFilesystem, took.Stage)
		next.checkData(t, ctx, "before", sum)
	})

	pauseAtOnce := func(t *testing.T, opts ...sandbox.PauseOption) (string, *guest, int64) {
		t.Helper()
		g := e.start(t, ctx, build)
		before := g.deviceSize(t, ctx)
		size := before + 2*gib
		type outcome struct {
			took sandbox.DiskGrowth
			err  error
		}
		grown := make(chan outcome, 1)
		go func() {
			took, err := g.GrowDisk(ctx, size)
			grown <- outcome{took, err}
		}()
		if !hostGrew(t, g, before) {
			require.Fail(t, "the host's device did not grow", "the grow: %v", (<-grown).err)
		}
		id, headerSize, err := g.pause(ctx, opts...)
		require.NoError(t, err)
		g.stop(ctx)
		cut := <-grown
		t.Logf("the grow the pause cut into: stage %q, %v", cut.took.Stage, cut.err)
		require.Equal(t, uint64(size), headerSize)
		_, err = g.GrowDisk(ctx, size+gib)
		require.ErrorIs(t, err, sandbox.ErrSandboxUpdateClosed)
		next := e.start(t, ctx, id)
		next.requireFilled(t, ctx, size) // the start finished the grow
		next.grow(t, ctx, size)
		again, _, err := next.pause(ctx)
		require.NoError(t, err)
		e.fsck(t, ctx, again)

		return id, g, size
	}
	t.Run("pause at once, while the guest's filesystem grows", func(t *testing.T) {
		t.Parallel()
		pauseAtOnce(t)
	})
	t.Run("filesystem-only pause at once, while the guest's filesystem grows", func(t *testing.T) {
		t.Parallel()
		id, g, size := pauseAtOnce(t, sandbox.WithFilesystemSnapshot())
		booted, err := e.tryStartGrown(t, ctx, ctx, id, g, size)
		require.NoError(t, err)
		booted.requireSize(t, size)
		booted.requireFilled(t, ctx, size)
	})

	t.Run("two grows at once", func(t *testing.T) {
		t.Parallel()
		g := e.start(t, ctx, build)
		before := g.deviceSize(t, ctx)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, size := range []int64{before + 2*gib, before + 4*gib} {
			wg.Go(func() { _, errs[i] = g.GrowDisk(ctx, size) })
		}
		wg.Wait()
		t.Logf("smaller: %v; larger: %v", errs[0], errs[1])
		require.NoError(t, errs[1])
		require.NoError(t, errs[0], "behind the larger one it is a size the disk has already")
		require.Equal(t, before+4*gib, g.deviceSize(t, ctx))
		g.requireFilled(t, ctx, before+4*gib)
	})

	// A frozen filesystem keeps the grow waiting in the guest's kernel for as
	// long as the guest likes.
	t.Run("kill while the guest does not answer", func(t *testing.T) {
		t.Parallel()
		g := e.start(t, ctx, build)
		size := g.deviceSize(t, ctx)
		g.sh(t, ctx, "cp $(command -v fsfreeze) /dev/shm/ && sync && /dev/shm/fsfreeze -f /")
		type outcome struct {
			took sandbox.DiskGrowth
			err  error
		}
		grown := make(chan outcome, 1)
		go func() {
			took, err := g.GrowDisk(ctx, size+gib)
			grown <- outcome{took, err}
		}()
		time.Sleep(time.Second)
		require.Empty(t, grown, "the guest answered")
		start := time.Now()
		require.NoError(t, g.Close(ctx))
		took := time.Since(start)
		cut := <-grown
		require.Less(t, took, 5*time.Second)
		require.ErrorIs(t, cut.err, sandbox.ErrSandboxUpdateClosed)
		require.Equal(t, sandbox.DiskGrowthNone, cut.took.Stage)
		t.Logf("the kill took %s; the grow: %v", took, cut.err)
	})

	t.Run("the hypervisor dies", func(t *testing.T) {
		t.Parallel()
		g := e.start(t, ctx, build)
		before, pid := g.deviceSize(t, ctx), firecrackerPID(t, ctx, g)
		took, err := g.growSignalled(t, ctx, before+gib, pid, unix.SIGKILL)
		require.Error(t, err)
		require.Equal(t, sandbox.DiskGrowthHost, took.Stage)
		require.Eventually(t, func() bool { return slices.Contains([]string{"Z", "X"}, processState(t, pid)) }, 5*time.Second, 10*time.Millisecond, "it is dead or gone")
		t.Logf("grow: stage %q, %v; close: %v", took.Stage, err, g.Close(ctx))
		g.requireSize(t, before+gib)
	})

	t.Run("kill racing a grow", func(t *testing.T) {
		t.Parallel()
		outcomes := map[string]int{}
		for i := range 12 {
			g := e.start(t, ctx, build)
			size := g.deviceSize(t, ctx) + 2*gib
			done := make(chan error, 1)
			go func() {
				bounded, cancel := context.WithTimeout(ctx, 20*time.Second)
				defer cancel()
				_, err := g.GrowDisk(bounded, size)
				done <- err
			}()
			time.Sleep(time.Duration(i) * 3 * time.Millisecond)
			start := time.Now()
			closeErr := g.Close(ctx)
			err := <-done
			outcome := "grown"
			if err != nil {
				outcome = err.Error()
			}
			outcomes[outcome]++
			require.NoError(t, closeErr)
			require.Less(t, time.Since(start), 30*time.Second)
			g.release()
		}
		t.Logf("outcomes of the grow: %v", outcomes)
	})
}

func hostDiskLink(t *testing.T, g *guest) string {
	t.Helper()
	dir := cmp.Or(os.Getenv("SANDBOX_CACHE_DIR"), filepath.Join(g.env.dataDir, "orchestrator", "sandbox"))
	links, err := filepath.Glob(filepath.Join(dir, "rootfs-"+g.Runtime.SandboxID+"-*.link"))
	assert.NoError(t, err) //nolint:testifylint // also called off the test's goroutine
	if !assert.Len(t, links, 1) {
		return ""
	}

	return links[0]
}

func hostDiskSize(t *testing.T, g *guest) int64 {
	t.Helper()
	path, err := filepath.EvalSymlinks(hostDiskLink(t, g))
	assert.NoError(t, err) //nolint:testifylint // also called off the test's goroutine
	b, err := os.ReadFile(filepath.Join("/sys/class/block", filepath.Base(path), "size"))
	assert.NoError(t, err) //nolint:testifylint // also called off the test's goroutine
	sectors, err := strconv.ParseInt(strings.TrimSpace(string(b)), 10, 64)
	assert.NoError(t, err) //nolint:testifylint // also called off the test's goroutine

	return sectors * 512
}

// hostGrew waits until the device has another size than before. A refused grow
// never gives it one, so the wait ends.
func hostGrew(t *testing.T, g *guest, before int64) bool {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); time.Now().Before(deadline); runtime.Gosched() {
		if hostDiskSize(t, g) != before {
			return true
		}
	}

	return false
}

func (g *guest) growSignalled(t *testing.T, ctx context.Context, size int64, pid int, sig unix.Signal) (sandbox.DiskGrowth, error) {
	t.Helper()
	sent := make(chan error, 1)
	took, err := g.GrowDiskForTest(ctx, size, func() error {
		sent <- unix.Kill(pid, sig)

		return nil
	})
	require.Len(t, sent, 1, "the grow did not come to the drive: %v", err)
	require.NoError(t, <-sent)

	return took, err
}

func processState(t *testing.T, pid int) string {
	t.Helper()
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ESRCH) {
		return "X"
	}
	require.NoError(t, err)

	return strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))[0]
}

func firecrackerPID(t *testing.T, ctx context.Context, g *guest) int {
	t.Helper()
	out, err := exec.CommandContext(ctx, "pgrep", "-f", "firecracker.*"+g.Runtime.SandboxID).Output()
	require.NoError(t, err)
	for field := range strings.FieldsSeq(string(out)) {
		comm, _ := os.ReadFile("/proc/" + field + "/comm")
		if strings.HasPrefix(string(comm), "firecracker") {
			pid, err := strconv.Atoi(field)
			require.NoError(t, err)

			return pid
		}
	}
	require.Fail(t, "no firecracker process", "%s", out)

	return 0
}

func TestDiskGrowAsyncRefused(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	for _, version := range slices.Sorted(maps.Values(featureflags.FirecrackerVersionMap)) { //nolint:paralleltest // sequential by design
		t.Run(version, func(t *testing.T) {
			build := e.template(t, ctx, growTemplate{name: "growable-async-" + version, kernel: featureflags.DefaultKernelVersion, engine: "Async", firecracker: version})
			for _, when := range []string{"from the template", "resumed from its own snapshot"} {
				g := e.start(t, ctx, build)
				size := g.deviceSize(t, ctx)
				start := time.Now()
				_, err := g.GrowDisk(ctx, size+gib)
				took := time.Since(start)
				require.ErrorIs(t, err, sandbox.ErrGrowNeedsRestart)
				require.Equal(t, size, g.deviceSize(t, ctx))
				id, headerSize, pauseErr := g.pause(ctx)
				require.NoError(t, pauseErr)
				require.Equal(t, uint64(size), headerSize, "the host's disk is untouched")
				t.Logf("firecracker %s, %s: refused in %s: %v", version, when, took, err)
				g.stop(ctx)
				build = id
			}
			if version == featureflags.DefaultFirecrackerVersion {
				g := e.start(t, ctx, build)
				out, err := g.load(ctx, 20)
				require.NoError(t, err)
				t.Logf("control, the load on Async without a refresh: %s", out)
				require.Contains(t, out, `"errors":null`)
			}
		})
	}
}

func TestDiskGrowUnderLoad(t *testing.T) { //nolint:paralleltest,tparallel // shares one infrastructure
	e, ctx := newGrowEnv(t)
	g := e.start(t, ctx, e.template(t, ctx, growable))
	size := g.deviceSize(t, ctx)
	type result struct {
		out string
		err error
	}
	load := make(chan result, 1)
	go func() {
		out, err := g.load(ctx, 20)
		load <- result{out, err}
	}()
	time.Sleep(time.Second)
	refreshes, stop := 0, time.Now().Add(17*time.Second)
	for time.Now().Before(stop) {
		if refreshes%20 == 0 {
			size += gib / 4
		}
		bounded, cancel := context.WithTimeout(ctx, 20*time.Second)
		_, err := g.GrowDisk(bounded, size)
		cancel()
		require.NoError(t, err, "refresh %d", refreshes)
		refreshes++
		time.Sleep(50 * time.Millisecond)
	}
	select {
	case r := <-load:
		t.Logf("engine %s: %d refreshes; load: %s err=%v", growable.engine, refreshes, r.out, r.err)
		require.NoError(t, r.err)
		require.Contains(t, r.out, `"errors":null`)
	case <-time.After(70 * time.Second):
		require.Fail(t, "the guest's load never ended: a request was lost")
	}
	require.Equal(t, size, g.deviceSize(t, ctx))
	t.Logf("guest log: %s", g.sh(t, ctx, "dmesg | grep -iE 'error|hung|blocked' | tail -5; true"))
}

// TestDiskGrowFullCacheDisk needs DISK_GROW_SMALL_CACHE, a directory on a
// filesystem of 6 GiB of its own, to hold the sandbox caches.
//
// The grow is admitted while the volume can back it. Then something else fills
// the volume, which admission cannot prevent, and the guest writes on.
func TestDiskGrowFullCacheDisk(t *testing.T) { //nolint:paralleltest // its subtests fill and empty one volume in turn
	small := os.Getenv("DISK_GROW_SMALL_CACHE")
	if small == "" {
		t.Skip("DISK_GROW_SMALL_CACHE is not set")
	}
	t.Setenv("SANDBOX_CACHE_DIR", small)
	e, ctx := newGrowEnv(t)
	build := e.template(t, ctx, growable)
	free := func() int64 {
		var st unix.Statfs_t
		require.NoError(t, unix.Statfs(small, &st))

		return int64(st.Bavail) * st.Frsize
	}
	require.Less(t, free(), 7*gib, "the cache volume is not the small one")

	g := e.start(t, ctx, build)
	before := g.deviceSize(t, ctx)

	t.Run("admission", func(t *testing.T) { //nolint:paralleltest // one volume, in turn
		took, err := g.GrowDisk(ctx, 8*gib)
		require.ErrorIs(t, err, sandbox.ErrNoDiskSpace)
		require.Equal(t, sandbox.DiskGrowthNone, took.Stage)
		require.Equal(t, before, hostDiskSize(t, g), "nothing was changed")
		require.Equal(t, before, g.deviceSize(t, ctx))
		t.Logf("refused: %v", err)
	})

	g.grow(t, ctx, 4*gib)
	ballast, err := os.Create(filepath.Join(small, "ballast"))
	require.NoError(t, err)
	require.NoError(t, unix.Fallocate(int(ballast.Fd()), 0, 0, free()-gib))
	require.NoError(t, ballast.Close())
	t.Logf("another tenant left %d MiB of the volume; the guest's filesystem has %d MiB free", free()/mib, g.fsFree(t, ctx)/mib)

	// The tools and the checksums live in memory: the disk may stop to work.
	writes, err := g.try(ctx, `mkdir /fill; cp /bin/dd /bin/sha256sum /bin/cmp /bin/dmesg /bin/ls /dev/shm/; w=0; first=
for i in $(seq 128); do head -c 16M /dev/urandom > /dev/shm/x; /dev/shm/sha256sum < /dev/shm/x > /dev/shm/$i.sum
/dev/shm/dd if=/dev/shm/x of=/fill/$i bs=1M oflag=direct conv=fsync 2>/dev/null || { w=$((w+1)); rm -f /dev/shm/$i.sum; first=${first:-$i}; [ $w -ge 5 ] && break; }; done
echo "16 MiB direct writes with fsync: acknowledged $(/dev/shm/ls /dev/shm/*.sum | wc -l), failed $w, first failure at ${first:-none}"`)
	t.Logf("guest writes past the host's disk: err=%v %s; %d MiB left on the volume", err, writes, free()/mib)

	t.Run("integrity", func(t *testing.T) { //nolint:paralleltest // one volume, in turn
		readBack := func(when string) {
			out, err := g.try(ctx, `echo 3 > /proc/sys/vm/drop_caches; n=0; r=0; bad=0; why=
for s in /dev/shm/*.sum; do n=$((n+1)); i=${s##*/}; i=${i%.sum}; e=$(/dev/shm/dd if=/fill/$i bs=1M iflag=direct status=none 2>&1 >/dev/shm/x) || { r=$((r+1)); why=${why:-$e}; continue; }; /dev/shm/sha256sum < /dev/shm/x | /dev/shm/cmp -s - $s || bad=$((bad+1)); done
echo "of $n acknowledged files, unreadable: $r, other bytes: $bad; ${why}"`)
			t.Logf("%s: err=%v %s", when, err, out)
			assert.NoError(t, err) //nolint:testifylint // off the test's goroutine
			assert.Contains(t, out, "unreadable: 0, other bytes: 0", "an acknowledged and flushed write is lost, %s", when)
		}
		readBack("while the host has the data in memory")
		links, err := filepath.Glob(filepath.Join(small, "*.link"))
		require.NoError(t, err)
		require.Len(t, links, 1)
		device, err := os.Open(links[0])
		require.NoError(t, err)
		t.Logf("host flushes the device: %v", device.Sync())
		require.NoError(t, device.Close())
		require.NoError(t, os.WriteFile("/proc/sys/vm/drop_caches", []byte("1"), 0o200))
		readBack("after the host dropped its page cache")
	})

	t.Run("survival", func(t *testing.T) { //nolint:paralleltest // one volume, in turn
		_, _, err := g.pause(ctx)
		t.Logf("pause: %v; close: %v", err, g.Close(ctx))
		require.NoError(t, os.Remove(filepath.Join(small, "ballast")))
		next := e.start(t, ctx, build)
		next.sh(t, ctx, "head -c 64M /dev/urandom > /works && sync")
	})
}
