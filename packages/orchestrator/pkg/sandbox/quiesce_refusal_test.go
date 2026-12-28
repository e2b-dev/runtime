package sandbox

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/nbd"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/rootfs"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/template/metadata"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/envd/process"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/envd/process/processconnect"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
)

type refusingRootfs struct {
	rootfs.Provider

	err      error
	refusals uint64
}

func (r *refusingRootfs) Writeback(context.Context) error { return r.err }

func (r *refusingRootfs) WriteRefusals() uint64 { return r.refusals }

// A guest told of a refused write by its own flush fails its freeze. That is
// the disk's refusal, so the sandbox runs on, but only once it is known to
// write again.
func TestFailedQuiesceOnALostWrite(t *testing.T) {
	t.Parallel()

	lost := errors.Join(nbd.ErrFlushFailed, nbd.ErrLostWrite)
	for name, tc := range map[string]struct {
		disk       refusingRootfs
		thawFails  bool
		wantLost   bool
		wantKilled bool
	}{
		"the disk misses the write":       {disk: refusingRootfs{err: lost, refusals: 1}, wantLost: true},
		"the write was stored since":      {disk: refusingRootfs{refusals: 1}, wantLost: true},
		"the guest stays frozen":          {disk: refusingRootfs{err: lost, refusals: 1}, thawFails: true, wantLost: true, wantKilled: true},
		"the freeze failed on its own":    {},
		"the disk could not be asked yet": {disk: refusingRootfs{err: context.DeadlineExceeded}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var thaws atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/fsfreeze":
					http.Error(w, "FIFREEZE /: input/output error", http.StatusInternalServerError)
				case r.URL.Path == "/fsthaw" && tc.thawFails:
					http.Error(w, "FITHAW /: input/output error", http.StatusInternalServerError)
				default:
					if r.URL.Path == "/fsthaw" {
						thaws.Add(1)
					}
					w.WriteHeader(http.StatusNoContent)
				}
			}))
			t.Cleanup(srv.Close)
			s := newFsFreezeSandbox(t, srv.URL)
			s.cleanup = NewCleanup()
			s.Resources = &Resources{rootfs: &tc.disk}

			_, quiesceErr := s.guestPrepareFsForPause(t.Context(), NewCleanup(), nil)
			require.ErrorIs(t, quiesceErr, errFsfreeze)
			err := s.recoverFailedQuiesce(t.Context(), quiesceErr, 0)

			require.ErrorIs(t, err, quiesceErr)
			require.Equal(t, tc.wantLost, errors.Is(err, ErrDiskWritesLost))
			require.Equal(t, tc.wantKilled, errors.Is(err, ErrSandboxLost))
			if tc.wantKilled {
				require.Equal(t, StopReasonKilled, s.GetStopReason())
			}
			if tc.wantLost && !tc.wantKilled {
				require.EqualValues(t, 1, thaws.Load(), "the thaw is confirmed")
			}
		})
	}
}

// Firecracker's descriptor holds the error of a refused write also when the
// write was stored again before anything here checked the disk.
func TestDiskDescriptorStaleWithoutACheck(t *testing.T) {
	t.Parallel()

	disk := &refusingRootfs{}
	s := &Sandbox{Resources: &Resources{rootfs: disk}}
	_, stale := s.diskDescriptorStale()
	require.False(t, stale)

	disk.refusals = 3
	require.NoError(t, s.CheckDiskStored(t.Context()))
	refusals, stale := s.diskDescriptorStale()
	require.True(t, stale)

	s.diskRefusalsReopened.Store(refusals)
	_, stale = s.diskDescriptorStale()
	require.False(t, stale)
	disk.refusals++
	_, stale = s.diskDescriptorStale()
	require.True(t, stale, "a later refusal needs another descriptor")
}

// guestShell runs the scripts the exec fallback sends, with fsfreeze answering
// as told.
type guestShell struct {
	processconnect.UnimplementedProcessHandler

	bin   string
	thaws atomic.Int32
	hangs bool
}

func (g *guestShell) Start(ctx context.Context, r *connect.Request[process.StartRequest], s *connect.ServerStream[process.StartResponse]) error {
	args := r.Msg.GetProcess().GetArgs()
	if strings.Contains(args[1], "fsfreeze -u") {
		g.thaws.Add(1)
		if g.hangs {
			return connect.NewError(connect.CodeDeadlineExceeded, context.DeadlineExceeded)
		}
	}
	cmd := exec.CommandContext(ctx, "/bin/sh", args...)
	cmd.Env = []string{"PATH=" + g.bin}
	_ = cmd.Run()

	return s.Send(&process.StartResponse{Event: &process.ProcessEvent{Event: &process.ProcessEvent_End{
		End: &process.ProcessEvent_EndEvent{Exited: true, ExitCode: int32(cmd.ProcessState.ExitCode())},
	}}})
}

// The exec fallback of an older guest agent takes a guest for thawed only on
// the kernel's word: the thaw worked, or there was nothing to thaw.
func TestFailedQuiesceOnALostWriteWithoutNativeThaw(t *testing.T) {
	t.Parallel()

	lost := errors.Join(nbd.ErrFlushFailed, nbd.ErrLostWrite)
	for name, tc := range map[string]struct {
		thaw     string
		hangs    bool
		wantDead bool
	}{
		"the thaw works":              {thaw: "exit 0"},
		"the root was not frozen":     {thaw: "echo 'fsfreeze: /: unfreeze failed: Invalid argument' >&2; exit 1"},
		"the thaw fails":              {thaw: "echo 'fsfreeze: /: unfreeze failed: Input/output error' >&2; exit 1", wantDead: true},
		"the thaw cannot run":         {thaw: "exit 127", wantDead: true},
		"the thaw does not come back": {thaw: "exit 0", hangs: true, wantDead: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			shell := &guestShell{bin: t.TempDir(), hangs: tc.hangs}
			script := "#!/bin/sh\ncase $1 in -f) echo 'fsfreeze: /: freeze failed: Input/output error' >&2; exit 1;; esac\n" + tc.thaw + "\n"
			require.NoError(t, os.WriteFile(filepath.Join(shell.bin, "fsfreeze"), []byte(script), 0o755)) //nolint:gosec // executable
			mux := http.NewServeMux()
			mux.Handle(processconnect.NewProcessHandler(shell))
			mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)
			s := newFsFreezeSandbox(t, srv.URL)
			s.Config.Envd.Version = "0.1.0"
			s.cleanup = NewCleanup()
			s.Resources = &Resources{rootfs: &refusingRootfs{err: lost, refusals: 1}}

			freezeErr := s.guestFsfreezeViaExec(t.Context(), time.Second)
			require.Error(t, freezeErr)
			err := s.recoverFailedQuiesce(t.Context(), errors.Join(errFsfreeze, freezeErr), 0)

			require.ErrorIs(t, err, ErrDiskWritesLost)
			require.Equal(t, tc.wantDead, errors.Is(err, ErrSandboxLost), "%v", err)
			if tc.wantDead {
				require.Equal(t, StopReasonKilled, s.GetStopReason())
				require.EqualValues(t, fsthawAttempts, shell.thaws.Load())
			} else {
				require.EqualValues(t, 1, shell.thaws.Load())
			}
		})
	}
}

// losingRootfs holds every write until the capture has asked it once.
type losingRootfs struct {
	rootfs.Provider

	checks atomic.Int32
}

func (l *losingRootfs) Writeback(context.Context) error {
	if l.checks.Add(1) == 1 {
		return nil
	}

	return errors.Join(nbd.ErrFlushFailed, nbd.ErrLostWrite)
}

func (l *losingRootfs) WriteRefusals() uint64 { return uint64(l.checks.Load() - 1) }

// A capture that finds lost writes keeps the sandbox, but one whose guest then
// stays frozen or paused ends it: as killed, whatever reason the capture had
// recorded for its own end, closed once, and with no health checks started for it.
func TestCaptureThatLosesTheSandboxEndsItAsKilled(t *testing.T) {
	t.Parallel()

	for name, recorded := range map[string]StopReason{"pause": StopReasonPaused, "checkpoint": StopReasonCheckpointing} {
		for step, resumeFails := range map[string]bool{"the thaw fails": false, "the resume fails": true} {
			t.Run(name+"/"+step, func(t *testing.T) {
				t.Parallel()

				envd := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if !resumeFails && (r.URL.Path == "/fsfreeze" || r.URL.Path == "/fsthaw") {
						http.Error(w, "input/output error", http.StatusInternalServerError)

						return
					}
					w.WriteHeader(http.StatusNoContent)
				}))
				t.Cleanup(envd.Close)
				s := newFsFreezeSandbox(t, envd.URL)
				s.config = cfg.BuilderConfig{
					DefaultCacheDir: t.TempDir(), FirecrackerVersionsDir: t.TempDir(), HostKernelsDir: t.TempDir(),
					StorageConfig: storage.Config{TemplateCacheDir: t.TempDir(), SandboxCacheDir: t.TempDir()},
				}
				s.Resources = &Resources{rootfs: &losingRootfs{}}
				checks := NewChecks(s)
				s.SetChecks(checks)
				var closes atomic.Int32
				s.cleanup = NewCleanup()
				s.cleanup.AddNoContext(t.Context(), func() error {
					closes.Add(1)

					return nil
				})
				serveFirecracker(t, s, func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					if strings.Contains(string(body), "Resumed") {
						w.WriteHeader(http.StatusInternalServerError)

						return
					}
					w.WriteHeader(http.StatusNoContent)
				})
				s.SetStopReason(recorded)

				_, err := s.Pause(t.Context(), metadata.Template{Template: metadata.TemplateMetadata{BuildID: uuid.NewString()}}, SnapshotUseCasePause, WithFilesystemSnapshot())

				require.ErrorIs(t, err, ErrDiskWritesLost)
				require.ErrorIs(t, err, ErrSandboxLost)
				require.Equal(t, !resumeFails, errors.Is(err, ErrRootfsThawFailed), "%v", err)
				require.Equal(t, StopReasonKilled, s.GetStopReason())
				require.EqualValues(t, 1, closes.Load())
				require.Same(t, checks, s.Checks(), "no health checks for a sandbox that is gone")
			})
		}
	}
}

// serveFirecracker gives s a process whose Firecracker's API is handler.
func serveFirecracker(t *testing.T, s *Sandbox, handler http.HandlerFunc) {
	t.Helper()

	versions := fc.Config{KernelVersion: "vmlinux-6.1.158", FirecrackerVersion: "v1.14.1_431f1fc"}
	for _, path := range []string{versions.FirecrackerPath(s.config), versions.HostKernelPath(s.config)} {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, nil, 0o600))
	}
	files := (storage.CachePaths{}).NewSandboxFiles("stub")
	process, err := fc.NewProcess(t.Context(), t.Context(), s.config, &network.Slot{}, files, "", versions, nil, fc.ConstantRootfsPaths)
	require.NoError(t, err)
	s.process = process

	listener, err := new(net.ListenConfig).Listen(t.Context(), "unix", files.SandboxFirecrackerSocketPath())
	require.NoError(t, err)
	server := &http.Server{Handler: handler} //nolint:gosec // no timeouts needed for a stub on a private socket
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { _ = server.Close() })
}
