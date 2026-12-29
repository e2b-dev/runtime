//go:build linux

package smoketest

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/proxy"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/guest"
	sbxtemplate "github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/template"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/buildcontext"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/build/config"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	templatemanager "github.com/e2b-dev/infra/packages/shared/pkg/grpc/template-manager"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/templates"
)

func (e *cacheEnv) setFlag(flag featureflags.BoolFlag, on bool) {
	e.source.Update(e.source.Flag(flag.Key()).BooleanFlag().VariationForAll(on))
}

// buildFlushing returns a build whose guest was booted with a disk that takes
// flushes; buildPlain one whose guest was not.
func (e *cacheEnv) buildFlushing(t *testing.T, ctx context.Context, fcVersion string) string {
	t.Helper()
	e.setFlag(featureflags.GuestDiskFlushFlag, true)

	return e.template(t, ctx, "full-cache-flush", fcVersion)
}

func (e *cacheEnv) buildPlain(t *testing.T, ctx context.Context, fcVersion string) string {
	t.Helper()
	e.setFlag(featureflags.GuestDiskFlushFlag, false)

	return e.template(t, ctx, "full-cache", fcVersion)
}

// TestFullCacheVolume fills the volume that holds the disk caches from inside
// a guest whose disk takes flushes: an fsync that returned success means the
// data reads back once the host has dropped its caches. The capture of that
// guest is refused while it goes on running. A neighbour on the same volume
// keeps what it stored; what it writes meanwhile is refused as well.
func TestFullCacheVolume(t *testing.T) { //nolint:paralleltest // fills a volume and drops the host's caches
	for name, viaIoctl := range map[string]bool{"netlink": false, "ioctl": true} { //nolint:paralleltest // see above
		t.Run(name, func(t *testing.T) {
			e, ctx := newCacheEnv(t, smallCacheSize)
			build := e.buildFlushing(t, ctx, featureflags.DefaultFirecrackerVersion)
			e.setFlag(featureflags.NBDAttachViaIoctlFlag, viaIoctl)

			neighbour := e.start(t, ctx, build)
			sum := neighbour.sh(t, ctx, "head -c 32M /dev/urandom > /mine && sync && sha256sum /mine")
			paused, err := neighbour.pause(ctx, sandbox.WithMaintainSandbox())
			require.NoError(t, err)
			g := e.start(t, ctx, build)
			require.Equal(t, "write back", g.writeCache(t, ctx))

			acknowledged, failed := g.fill(t, ctx)
			t.Logf("cache volume after the writes: %d MiB free", e.freeMiB(t))
			e.dropHostCaches(t)
			got := g.check(t, ctx, "after the host dropped its caches")
			assert.Positive(t, acknowledged)
			assert.Positive(t, failed, "the guest wrote more than the volume holds and was never told")
			assert.Zero(t, got.failed, "acknowledged files that do not read back")
			assert.Zero(t, got.wrong, "acknowledged files that read back other bytes")

			for name, opts := range map[string][]sandbox.PauseOption{"pause": nil, "in-place checkpoint": {sandbox.WithMaintainSandbox()}} {
				_, err := g.pause(ctx, opts...)
				t.Logf("%s of the sandbox that lost writes: %v", name, err)
				require.ErrorIs(t, err, sandbox.ErrDiskWritesLost, name)
			}
			got = g.check(t, ctx, "after the refused captures")
			assert.Zero(t, got.failed+got.wrong, "a refused capture leaves the sandbox running with what it stored")

			require.Equal(t, sum, neighbour.sh(t, ctx, "echo 3 > /proc/sys/vm/drop_caches; sha256sum /mine"), "the neighbour keeps what it stored")

			t.Logf("close of the sandbox that lost writes: %v", g.close(ctx))
			t.Logf("cache volume after it: %d MiB free", e.freeMiB(t))
			next := e.start(t, ctx, paused)
			require.Equal(t, sum, next.sh(t, ctx, "sha256sum /mine"), "the neighbour's capture")
			next.sh(t, ctx, "head -c 64M /dev/urandom > /works && sync")
		})
	}
}

// TestGuestDiskFlushVersions checks on every served Firecracker that a guest
// booted with the flag has its fsync fail on a full volume, before and after a
// pause and a resume.
func TestGuestDiskFlushVersions(t *testing.T) { //nolint:paralleltest // fills a volume and drops the host's caches
	versions, err := featureflags.FirecrackerVersionsFallback(featureflags.FirecrackerVersionMap, os.Getenv(featureflags.FirecrackerVersionsEnv))
	require.NoError(t, err)
	for line, version := range versions { //nolint:paralleltest // see above
		t.Run(line, func(t *testing.T) {
			e, ctx := newCacheEnv(t, smallCacheSize, version)
			first := e.start(t, ctx, e.buildFlushing(t, ctx, version))
			require.Equal(t, "write back", first.writeCache(t, ctx))
			sum := first.sh(t, ctx, "head -c 32M /dev/urandom > /mine && sync && sha256sum /mine")
			paused, err := first.pause(ctx)
			require.NoError(t, err)
			tmpl, release, err := e.infra.templateCache.GetTemplatePinned(ctx, paused, false, false)
			require.NoError(t, err)
			defer release()
			meta, err := tmpl.Metadata()
			require.NoError(t, err)
			require.True(t, meta.DiskWriteback, "the snapshot records the mode")

			e.setFlag(featureflags.GuestDiskFlushFlag, false)
			g := e.start(t, ctx, paused)
			require.Equal(t, "write back", g.writeCache(t, ctx), "a snapshot keeps what its guest negotiated")
			require.True(t, g.DiskWriteback(ctx), "Firecracker reports it after a resume")
			require.Equal(t, sum, g.sh(t, ctx, "sha256sum /mine"))
			_, failed := g.fill(t, ctx)
			require.Positive(t, failed)
			e.dropHostCaches(t)
			got := g.check(t, ctx, version)
			require.Zero(t, got.failed+got.wrong)
		})
	}
}

// TestDiskFlushFollowsTheBuildFlag rebuilds one template with the flag off, on
// and off again: neither the guest a build produces nor the one its steps ran
// in comes from a cached layer of the other mode, and the build records the
// mode its guest really has.
func TestDiskFlushFollowsTheBuildFlag(t *testing.T) { //nolint:paralleltest // shares the build cache
	e, ctx := newCacheEnv(t, 0)
	run := "echo " + uuid.NewString() + "; cat /sys/block/vda/queue/write_cache > /mode; cat /proc/sys/kernel/random/uuid > /layer"
	build := func(flush bool) (mode, stepMode, layer string, recorded bool) {
		e.setFlag(featureflags.GuestDiskFlushFlag, flush)
		buildID := uuid.NewString()
		_, err := e.infra.builder.Build(ctx, storage.Paths{BuildID: buildID}, config.TemplateConfig{
			Version: templates.TemplateV2LatestVersion, TemplateID: "disk-flush-cache", TeamID: "smoke",
			VCpuCount: 2, MemoryMB: 512, DiskSizeMB: 2048, FreeDiskSizeMB: 2048, HugePages: true,
			KernelVersion: featureflags.DefaultKernelVersion, FirecrackerVersion: featureflags.DefaultFirecrackerVersion, FromImage: e.image(),
			Steps: []*templatemanager.TemplateStep{{Type: "RUN", Args: []string{run, "root"}}},
		}, zaptest.NewLogger(t).Core())
		require.NoError(t, err)
		// A resume keeps what the guest was booted with, whatever the flag says by then.
		e.setFlag(featureflags.GuestDiskFlushFlag, !flush)
		g := e.start(t, ctx, buildID)
		meta, err := g.Template.Metadata()
		require.NoError(t, err)
		mode, stepMode, layer, recorded = g.writeCache(t, ctx), g.sh(t, ctx, "cat /mode"), g.sh(t, ctx, "cat /layer"), meta.DiskWriteback
		t.Logf("flag %t: the guest's disk is %q, its step's was %q, layer %s, recorded %t", flush, mode, stepMode, layer, recorded)
		require.NoError(t, g.close(ctx))

		return mode, stepMode, layer, recorded
	}
	mode, stepMode, off, recorded := build(false)
	assert.Equal(t, []any{"write through", "write through", false}, []any{mode, stepMode, recorded})
	mode, stepMode, on, recorded := build(true)
	assert.Equal(t, []any{"write back", "write back", true}, []any{mode, stepMode, recorded})
	assert.NotEqual(t, off, on)
	mode, stepMode, again, recorded := build(false)
	assert.Equal(t, []any{"write through", "write through", false}, []any{mode, stepMode, recorded})
	assert.Equal(t, off, again, "turning the flag off finds the existing layers")
}

// diskMode is the flush mode of the guest's drive, on which the guest and
// Firecracker have to agree.
func (g *cacheGuest) diskMode(t *testing.T, ctx context.Context) bool {
	t.Helper()
	writeback := g.DiskWriteback(ctx)
	want := "write through"
	if writeback {
		want = "write back"
	}
	require.Equal(t, want, g.writeCache(t, ctx), "the guest sees the mode Firecracker reports")

	return writeback
}

// recordedDiskMode is the flush mode in the metadata of a snapshot.
func (e *cacheEnv) recordedDiskMode(t *testing.T, ctx context.Context, buildID string) bool {
	t.Helper()
	tmpl, release, err := e.infra.templateCache.GetTemplatePinned(ctx, buildID, false, false)
	require.NoError(t, err)
	defer release()
	meta, err := tmpl.Metadata()
	require.NoError(t, err)

	return meta.DiskWriteback
}

// TestFilesystemSnapshotFollowsTheFlagAtResume resumes a filesystem-only
// snapshot with the flag changed since it was taken. The guest boots anew, so
// its drive has the flag's mode of now, and so do the snapshots taken of it.
func TestFilesystemSnapshotFollowsTheFlagAtResume(t *testing.T) { //nolint:paralleltest // microVMs
	for _, before := range []bool{true, false} { //nolint:paralleltest // see above
		t.Run(fmt.Sprintf("flag %t then %t", before, !before), func(t *testing.T) {
			e, ctx := newCacheEnv(t, 0)
			build := e.buildPlain
			if before {
				build = e.buildFlushing
			}
			first := e.start(t, ctx, build(t, ctx, featureflags.DefaultFirecrackerVersion))
			require.Equal(t, before, first.diskMode(t, ctx))
			filesystem, err := first.pause(ctx, sandbox.WithFilesystemSnapshot())
			require.NoError(t, err)
			require.NoError(t, first.close(ctx))
			require.Equal(t, before, e.recordedDiskMode(t, ctx, filesystem))

			e.setFlag(featureflags.GuestDiskFlushFlag, !before)
			rebooted := e.start(t, ctx, filesystem)
			require.Equal(t, !before, rebooted.diskMode(t, ctx), "a cold boot takes the flag of now")
			memory, err := rebooted.pause(ctx, sandbox.WithMaintainSandbox())
			require.NoError(t, err)
			assert.Equal(t, !before, e.recordedDiskMode(t, ctx, memory), "the next memory snapshot")
			filesystem, err = rebooted.pause(ctx, sandbox.WithFilesystemSnapshot())
			require.NoError(t, err)
			assert.Equal(t, !before, e.recordedDiskMode(t, ctx, filesystem), "the next filesystem-only snapshot")
			require.NoError(t, rebooted.close(ctx))

			e.setFlag(featureflags.GuestDiskFlushFlag, before)
			require.Equal(t, !before, e.start(t, ctx, memory).diskMode(t, ctx), "a memory resume keeps the mode")
		})
	}
}

// resumedParent is a base source whose guest is its parent's memory.
type resumedParent struct {
	parent  string
	storage storage.StorageProvider
	// guestDisk is the flush mode of the resumed guest's drive.
	guestDisk bool
}

type resumedParentProfile struct{ guest.Profile }

func (resumedParentProfile) Template() guest.TemplateBuild {
	return guest.TemplateBuild{AlwaysResume: true, KeepGuestEnvd: true, HugePages: true, SkipPhases: []guest.Phase{guest.PhaseUser, guest.PhaseConfigure}}
}

func (s *resumedParent) Prepare(_ context.Context, bc *buildcontext.BuildContext, templates storage.StorageProvider, _ guest.Flags, _ logger.Logger) error {
	bc.Config.FromTemplate = &templatemanager.FromTemplateConfig{Alias: "parent", BuildID: s.parent}
	bc.Config.Guest = resumedParentProfile{guest.Default()}
	s.storage = templates

	return nil
}

func (s *resumedParent) Boot(ctx context.Context, factory *sandbox.Factory, parent sbxtemplate.Template, cfg *sandbox.Config, runtime sandboxtypes.RuntimeMetadata, end time.Time) (*sandbox.Sandbox, error) {
	sbx, err := factory.ResumeSandbox(ctx, parent, cfg, runtime, time.Now(), end, nil)
	if err == nil {
		s.guestDisk = sbx.DiskWriteback(ctx)
	}

	return sbx, err
}

func (*resumedParent) Ready(context.Context, *proxy.SandboxProxy, string, metadata.Context) error {
	return nil
}

// TestBuildOnInheritedMemoryRecordsItsDisk builds from a parent's memory with
// the flag set against the parent's mode: no boot applies the flag, so the
// template records the drive it inherited.
func TestBuildOnInheritedMemoryRecordsItsDisk(t *testing.T) { //nolint:paralleltest // microVMs
	for _, inherited := range []bool{true, false} { //nolint:paralleltest // see above
		t.Run(fmt.Sprintf("parent %t, flag %t", inherited, !inherited), func(t *testing.T) {
			e, ctx := newCacheEnv(t, 0)
			build := e.buildPlain
			if inherited {
				build = e.buildFlushing
			}
			source := &resumedParent{parent: build(t, ctx, featureflags.DefaultFirecrackerVersion)}
			e.setFlag(featureflags.GuestDiskFlushFlag, !inherited)
			buildID := uuid.NewString()
			_, err := e.infra.builder.BuildFrom(ctx, storage.Paths{BuildID: buildID}, config.TemplateConfig{
				Version: templates.TemplateV2LatestVersion, TemplateID: "inherited-memory", TeamID: "smoke",
				VCpuCount: 2, MemoryMB: 512, DiskSizeMB: 4096, HugePages: true,
				KernelVersion: featureflags.DefaultKernelVersion, FirecrackerVersion: featureflags.DefaultFirecrackerVersion,
			}, zaptest.NewLogger(t).Core(), source)
			require.NoError(t, err)
			require.Equal(t, inherited, source.guestDisk)

			stored, err := metadata.FromBuildID(ctx, source.storage, buildID)
			require.NoError(t, err)
			assert.Equal(t, inherited, stored.DiskWriteback, "the stored metadata")
			assert.Equal(t, inherited, e.recordedDiskMode(t, ctx, buildID))
			assert.Equal(t, inherited, e.start(t, ctx, buildID).diskMode(t, ctx))
		})
	}
}
