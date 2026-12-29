package sandbox

import (
	"context"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/block"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage/header"
)

type storedRootfs struct{ exportingRootfs }

func (storedRootfs) Writeback(context.Context) error { return nil }

func (storedRootfs) WriteRefusals() uint64 { return 0 }

// restoredTemplate opens its metadata file on every call, as a stored template does.
type restoredTemplate struct {
	rootfsTemplate

	metafile string
}

func (t restoredTemplate) Metadata() (metadata.Template, error) { return metadata.FromFile(t.metafile) }

// A pause of a restored VM whose drive cannot be read records the mode the
// restore read, and does not need its snapshot's metadata a second time.
func TestPauseOfARestoredGuestWithAnUnreadableDrive(t *testing.T) {
	t.Parallel()

	for name, recorded := range map[string]bool{"with a flush": true, "without": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			s, meta := restoredSandbox(t, recorded)
			reads := firecrackerFailingReads(t, s, math.MaxInt32)

			assert.Equal(t, recorded, pausedDiskMode(t, s, meta))
			assert.Positive(t, reads.Load(), "the pause asked the drive")
		})
	}
}

// A read that failed before the pause, as a build's finalize can have, does not
// keep the pause from recording what the drive then answers.
func TestPauseReadsADriveThatWasUnreadable(t *testing.T) {
	t.Parallel()

	s, meta := restoredSandbox(t, false)
	reads := firecrackerFailingReads(t, s, 1)

	require.False(t, s.DiskWriteback(t.Context()), "the failed read leaves the snapshot's record")
	assert.True(t, pausedDiskMode(t, s, meta))
	assert.Equal(t, int32(2), reads.Load())
}

// restoredSandbox is a sandbox restored from a snapshot that recorded the disk
// flush mode, and that snapshot's metadata, whose file is gone.
func restoredSandbox(t *testing.T, recorded bool) (*Sandbox, metadata.Template) {
	t.Helper()

	envd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	t.Cleanup(envd.Close)
	s := newFsFreezeSandbox(t, envd.URL)
	s.cleanup = NewCleanup()
	s.SetChecks(NewChecks(s))
	s.config = cfg.BuilderConfig{
		DefaultCacheDir: t.TempDir(), FirecrackerVersionsDir: t.TempDir(), HostKernelsDir: t.TempDir(),
		StorageConfig: storage.Config{TemplateCacheDir: t.TempDir(), SandboxCacheDir: t.TempDir()},
	}

	size := int64(header.PageSize)
	cache, err := block.NewCache(size, size, filepath.Join(t.TempDir(), "cow"), false)
	require.NoError(t, err)
	disk, err := header.NewHeader(header.NewTemplateMetadata(uuid.New(), uint64(size), uint64(size)), nil)
	require.NoError(t, err)
	s.Resources = &Resources{rootfs: storedRootfs{exportingRootfs{cache: cache}}}
	tmpl := restoredTemplate{rootfsTemplate{rootfs: headerDevice{header: disk}}, filepath.Join(t.TempDir(), "metadata.json")}
	s.Template = tmpl
	stored := metadata.Template{Version: metadata.CurrentVersion, Template: metadata.TemplateMetadata{BuildID: uuid.NewString()}, DiskWriteback: recorded}
	require.NoError(t, stored.ToFile(tmpl.metafile))

	meta, err := tmpl.Metadata()
	require.NoError(t, err)
	s.deviceDiskWriteback = meta.DiskWriteback
	require.NoError(t, os.Remove(tmpl.metafile))

	return s, meta
}

// pausedDiskMode pauses s and returns the disk flush mode its snapshot recorded.
func pausedDiskMode(t *testing.T, s *Sandbox, meta metadata.Template) bool {
	t.Helper()

	snapshot, err := s.Pause(t.Context(), meta, SnapshotUseCasePause, WithFilesystemSnapshot())
	require.NoError(t, err)
	t.Cleanup(func() { _ = snapshot.Close(context.WithoutCancel(t.Context())) })
	written, err := metadata.FromFile(snapshot.Metafile.Path())
	require.NoError(t, err)
	require.Equal(t, written.DiskWriteback, snapshot.Metadata.DiskWriteback)

	return written.DiskWriteback
}

// firecrackerFailingReads gives s a process whose Firecracker has a drive with a
// flush and fails the first reads of its configuration, which it counts.
func firecrackerFailingReads(t *testing.T, s *Sandbox, failing int32) *atomic.Int32 {
	t.Helper()

	versions := fc.Config{KernelVersion: "vmlinux-6.1.158", FirecrackerVersion: "v1.14.1_431f1fc"}
	for _, path := range []string{versions.FirecrackerPath(s.config), versions.HostKernelPath(s.config)} {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, nil, 0o600))
	}
	files := (storage.CachePaths{}).NewSandboxFiles("unreadable")
	process, err := fc.NewProcess(t.Context(), t.Context(), s.config, &network.Slot{}, files, "", versions, nil, fc.ConstantRootfsPaths)
	require.NoError(t, err)
	s.process = process

	socket := files.SandboxFirecrackerSocketPath()
	listener, err := new(net.ListenConfig).Listen(t.Context(), "unix", socket)
	require.NoError(t, err)
	reads := new(atomic.Int32)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { //nolint:gosec // no timeouts needed for a stub on a private socket
		switch {
		case r.URL.Path != "/vm/config":
			w.WriteHeader(http.StatusNoContent)
		case reads.Add(1) <= failing:
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"drives":[{"drive_id":"rootfs","is_root_device":true,"cache_type":"Writeback"}]}`))
		}
	})}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })

	return reads
}
