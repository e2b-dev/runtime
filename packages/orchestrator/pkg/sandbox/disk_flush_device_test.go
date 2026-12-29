//go:build linux

package sandbox

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/clickhouse/pkg/hoststats"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/cgroup"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/fc"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/storage"
	"github.com/e2b-dev/infra/packages/shared/pkg/utils"
)

// Every start opens its disk's device to take flushes only when its guest is
// given them. The start stops at the network hook, with the device open; the
// kernel then says whether it would send that device a flush.
func TestDeviceTakesFlushesOnlyForAGuestGivenThem(t *testing.T) {
	t.Parallel()

	type start func(ctx context.Context, f *Factory, runtime sandboxtypes.RuntimeMetadata, config *Config, template bootTemplate) (*Sandbox, error)
	coldBoot := func(given bool) start {
		return func(ctx context.Context, f *Factory, runtime sandboxtypes.RuntimeMetadata, config *Config, template bootTemplate) (*Sandbox, error) {
			return f.CreateSandbox(ctx, config, runtime, template, time.Minute, "", fc.ProcessOptions{DiskWriteback: given}, nil)
		}
	}
	filesystemOnly := func(ctx context.Context, f *Factory, runtime sandboxtypes.RuntimeMetadata, config *Config, template bootTemplate) (*Sandbox, error) {
		template.meta.FilesystemOnly = true

		return f.RebootSandbox(ctx, rebootHookTemplate{bootTemplate: template, buildID: uuid.NewString()}, config, runtime, time.Now().Add(time.Hour), nil, false, false, nil)
	}
	resume := func(recorded bool) start {
		return func(ctx context.Context, f *Factory, runtime sandboxtypes.RuntimeMetadata, config *Config, template bootTemplate) (*Sandbox, error) {
			template.meta.DiskWriteback = recorded

			return f.ResumeSandbox(ctx, template, config, runtime, time.Time{}, time.Time{}, nil)
		}
	}
	devices := startedDevicePool(t)
	if devices == nil {
		t.Skip("the nbd requires root privileges to run")
	}

	for name, tc := range map[string]struct {
		flag  bool
		start start
		want  string
	}{
		"cold boot with a flush":                    {start: coldBoot(true), want: "write back"},
		"cold boot without":                         {start: coldBoot(false), want: "write through"},
		"filesystem-only snapshot, flag on":         {flag: true, start: filesystemOnly, want: "write back"},
		"filesystem-only snapshot, flag off":        {start: filesystemOnly, want: "write through"},
		"resume of a recorded flush, flag off":      {start: resume(true), want: "write back"},
		"resume of a snapshot without one, flag on": {flag: true, start: resume(false), want: "write through"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			builder, versions := flushTestBinaries(t)
			atHook := errors.New("stop at the hook")
			var got string
			hook := networkAssignHookFunc(func(_ context.Context, sbx *Sandbox, _ NetworkAssignReason) (*orchestrator.SandboxNetworkPlacement, error) {
				path, err := sbx.rootfs.Path()
				if err != nil {
					return nil, err
				}
				mode, err := os.ReadFile(filepath.Join("/sys/block", filepath.Base(path), "queue/write_cache"))
				got = strings.TrimSpace(string(mode))

				return nil, errors.Join(atHook, err)
			})
			pool := &factoryNetworkPool{slot: testMapSandbox(t, "pool").Slot}
			factory := NewFactory(t.Context(), builder, pool, devices, diskFlushFlag(t, tc.flag), hoststats.NewNoopDelivery(), cgroup.NewNoopManager(), network.NewNoopEgressProxy(), hook, NewSandboxesMap())
			runtime := sandboxtypes.RuntimeMetadata{SandboxID: uuid.NewString(), ExecutionID: uuid.NewString(), SandboxType: sandboxtypes.SandboxTypeSandbox}
			config := NewConfig(Config{Vcpu: 1, RamMB: 1, Network: &orchestrator.SandboxNetworkConfig{}, FirecrackerConfig: versions, Envd: EnvdMetadata{Version: "0.9.0"}})

			_, err := tc.start(t.Context(), factory, runtime, config, bootTemplate{snapfile: filepath.Join(t.TempDir(), "snapfile")})
			require.ErrorIs(t, err, atHook)
			require.Equal(t, tc.want, got)
		})
	}
}

// A guest that resets in place boots on the device its last boot left open, so
// it keeps that device's flush mode, whatever the flag says by then.
func TestRebootInPlaceKeepsTheDevicesFlushMode(t *testing.T) {
	t.Parallel()

	for name, opened := range map[string]bool{"opened with a flush, flag off": true, "opened without, flag on": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			builder, versions := flushTestBinaries(t)
			from := testMapSandbox(t, "reset")
			from.Config = NewConfig(Config{Vcpu: 1, RamMB: 1, Network: &orchestrator.SandboxNetworkConfig{}, FirecrackerConfig: versions, Envd: EnvdMetadata{Version: "0.9.0"}})
			from.Runtime = sandboxtypes.RuntimeMetadata{SandboxID: uuid.NewString(), ExecutionID: uuid.NewString(), SandboxType: sandboxtypes.SandboxTypeSandbox}
			from.Template = rebootHookTemplate{bootTemplate: bootTemplate{snapfile: filepath.Join(t.TempDir(), "snapfile")}, buildID: uuid.NewString()}
			from.rootfs = &handedOverRootfs{path: filepath.Join(t.TempDir(), "rootfs")}
			from.process = &fc.Process{Exit: utils.NewErrorOnce()}
			require.NoError(t, from.process.Exit.SetError(nil))
			from.sandboxes = NewSandboxesMap()
			from.slotRelease = newHandover(func(context.Context) error { return nil })
			from.rootfsRelease = newHandover(func(context.Context) error { return nil })
			from.networkRelease = func(context.Context, string) error { return nil }
			from.deviceDiskWriteback = opened

			atHook := errors.New("stop at the hook")
			hook := networkAssignHookFunc(func(_ context.Context, next *Sandbox, _ NetworkAssignReason) (*orchestrator.SandboxNetworkPlacement, error) {
				assert.Equal(t, opened, next.deviceDiskWriteback)

				return nil, atHook
			})
			factory := NewFactory(t.Context(), builder, &factoryNetworkPool{slot: from.Slot}, nil, diskFlushFlag(t, !opened), hoststats.NewNoopDelivery(), cgroup.NewNoopManager(), network.NewNoopEgressProxy(), hook, from.sandboxes)

			_, err := factory.startInPlace(t.Context(), from, time.Now().Add(time.Hour))
			require.ErrorIs(t, err, atHook)
		})
	}
}

// flushTestBinaries are the files a start looks for before the hook runs.
func flushTestBinaries(t *testing.T) (cfg.BuilderConfig, fc.Config) {
	t.Helper()

	builder := cfg.BuilderConfig{
		FirecrackerVersionsDir: t.TempDir(), HostKernelsDir: t.TempDir(),
		StorageConfig: storage.Config{SandboxCacheDir: t.TempDir()},
	}
	versions := fc.Config{KernelVersion: "kernel", FirecrackerVersion: "firecracker"}
	for _, path := range []string{versions.FirecrackerPath(builder), versions.HostKernelPath(builder)} {
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, nil, 0o755))
	}

	return builder, versions
}

func diskFlushFlag(t *testing.T, on bool) *featureflags.Client {
	t.Helper()

	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.PrebootFsRecoveryFlag.Key()).VariationForAll(false))
	td.Update(td.Flag(featureflags.GuestDiskFlushFlag.Key()).VariationForAll(on))
	flags, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { _ = flags.Close(context.WithoutCancel(t.Context())) })

	return flags
}
