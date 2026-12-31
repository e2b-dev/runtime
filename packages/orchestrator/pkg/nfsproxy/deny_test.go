//go:build linux

package nfsproxy

import (
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/willscott/go-nfs-client/nfs"
	"github.com/willscott/go-nfs-client/nfs/rpc"
	"github.com/zeldovich/go-rpcgen/rfc1057"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/chrooted"
	nfscfg "github.com/e2b-dev/infra/packages/orchestrator/pkg/nfsproxy/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/portmap"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox/network"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxtypes"
)

// withDeny sets a volume mount's deny list.
func withDeny(m sandbox.VolumeMountConfig, deny []string) sandbox.VolumeMountConfig {
	m.Deny = deny

	return m
}

// mountDenyTestVolume serves one volume through the full NFS proxy (recovery,
// logging, metrics, tracing, mount cache, chroot) on loopback, and mounts it
// with an NFSv3 client, as a sandbox's envd does. The volume holds
//
//	public/a.md
//	public/to-q4 -> ../finance/q4.md
//	finance/q4.md
//	hr/handbook.md
//	hr/salaries.md
//
// and is mounted with the deny list deny. It returns the client's target and
// the volume's directory on the host.
func mountDenyTestVolume(t *testing.T, deny []string) (*nfs.Target, string) {
	t.Helper()

	sandboxID := uuid.NewString()
	teamID := uuid.New()
	volType := "volume-type"
	volID := uuid.New()
	volName := "docs"

	builder := chrooted.NewBuilder(cfg.Config{
		PersistentVolumeMounts: map[string]string{volType: t.TempDir()},
	})
	volumeDir, err := builder.BuildVolumePath(volType, teamID, volID)
	require.NoError(t, err)
	for _, dir := range []string{"public", "finance", "hr"} {
		require.NoError(t, os.MkdirAll(filepath.Join(volumeDir, dir), 0o755))
	}
	for _, file := range []string{"public/a.md", "finance/q4.md", "hr/handbook.md", "hr/salaries.md"} {
		require.NoError(t, os.WriteFile(filepath.Join(volumeDir, file), []byte("contents of "+file), 0o644))
	}
	require.NoError(t, os.Symlink("../finance/q4.md", filepath.Join(volumeDir, "public/to-q4")))

	sandboxes := sandbox.NewSandboxesMap()
	lifecycleID := uuid.NewString()
	sandboxes.AssignNetwork(t.Context(), &sandbox.Sandbox{
		LifecycleID: lifecycleID,
		Metadata: &sandbox.Metadata{
			Config: sandbox.NewConfig(sandbox.Config{
				VolumeMounts: []sandbox.VolumeMountConfig{
					withDeny(sandbox.VolumeMountConfig{ID: volID, Name: volName, Path: "/mnt/docs", Type: volType}, deny),
				},
			}),
			Runtime: sandboxtypes.RuntimeMetadata{SandboxID: sandboxID, TeamID: teamID.String()},
		},
		Resources: &sandbox.Resources{Slot: &network.Slot{Key: "deny", HostIP: net.IPv4(127, 0, 0, 1)}},
	})

	listenConfig := net.ListenConfig{}
	nfsListener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = nfsListener.Close() })

	proxy, err := NewProxy(t.Context(), builder, sandboxes, nfscfg.Config{})
	require.NoError(t, err)
	go func() { _ = proxy.Serve(nfsListener) }()

	host, portText, err := net.SplitHostPort(nfsListener.Addr().String())
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)

	pmListener, err := listenConfig.Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = pmListener.Close() })
	pm := portmap.NewPortMap(t.Context())
	pm.RegisterPort(t.Context(), uint32(port))
	go func() { _ = pm.Serve(t.Context(), pmListener) }()

	pmClient, err := dialRetry(func() (*rpc.Client, error) {
		return rpc.DialTCP("tcp", pmListener.Addr().String(), false)
	})
	require.NoError(t, err)
	portmapper := &rpc.Portmapper{Client: pmClient}
	t.Cleanup(func() { portmapper.Close() })
	nfsPort, err := portmapper.Getport(rpc.Mapping{Prog: nfs.Nfs3Prog, Vers: nfs.Nfs3Vers, Prot: rfc1057.IPPROTO_TCP})
	require.NoError(t, err)

	nfsClient, err := dialRetry(func() (*rpc.Client, error) {
		return nfs.DialServiceAtPort(host, nfsPort)
	})
	require.NoError(t, err)

	mount := &nfs.Mount{Client: nfsClient}
	target, err := mount.Mount("/"+lifecycleID+"/"+volName, rpc.NewAuthUnix("", 100, 101).Auth())
	require.NoError(t, err)

	return target, volumeDir
}

func readNFSFile(target *nfs.Target, name string) (string, error) {
	f, err := target.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()

	data, err := io.ReadAll(f)

	return string(data), err
}

func listNFSDir(t *testing.T, target *nfs.Target, dir string) []string {
	t.Helper()

	entries, err := target.ReadDirPlus(dir)
	require.NoError(t, err)

	var names []string
	for _, e := range entries {
		if e.Name() != "." && e.Name() != ".." {
			names = append(names, e.Name())
		}
	}

	return names
}

// TestVolumeMountDenyOverNFS mounts a volume with deny = ["finance",
// "hr/salaries.md"] through the real proxy and checks what an NFS client in
// the sandbox can see and do.
func TestVolumeMountDenyOverNFS(t *testing.T) { //nolint:paralleltest // runs a live loopback NFS server
	if syscall.Geteuid() != 0 {
		t.Skip("skipping test as it requires root privileges")
	}

	target, volumeDir := mountDenyTestVolume(t, []string{"finance", "hr/salaries.md"})

	t.Run("allowed file is readable", func(t *testing.T) { //nolint:paralleltest // the subtests share one live mount and run in order
		data, err := readNFSFile(target, "public/a.md")
		require.NoError(t, err)
		assert.Equal(t, "contents of public/a.md", data)

		data, err = readNFSFile(target, "hr/handbook.md")
		require.NoError(t, err)
		assert.Equal(t, "contents of hr/handbook.md", data)
	})

	t.Run("denied paths are not found on lookup", func(t *testing.T) { //nolint:paralleltest // the subtests share one live mount and run in order
		for _, name := range []string{"finance", "finance/q4.md", "hr/salaries.md"} {
			_, _, err := target.Lookup(name)
			assert.ErrorIs(t, err, os.ErrNotExist, "lookup %s", name)
		}
	})

	t.Run("denied files cannot be opened", func(t *testing.T) { //nolint:paralleltest // the subtests share one live mount and run in order
		for _, name := range []string{"finance/q4.md", "hr/salaries.md"} {
			data, err := readNFSFile(target, name)
			assert.ErrorIs(t, err, os.ErrNotExist, "open %s returned %q", name, data)
		}
	})

	t.Run("listings omit denied entries", func(t *testing.T) { //nolint:paralleltest // the subtests share one live mount and run in order
		assert.ElementsMatch(t, []string{"public", "hr"}, listNFSDir(t, target, "."))
		assert.ElementsMatch(t, []string{"handbook.md"}, listNFSDir(t, target, "hr"))
	})

	t.Run("symlink to a denied file cannot be read", func(t *testing.T) { //nolint:paralleltest // the subtests share one live mount and run in order
		data, err := readNFSFile(target, "public/to-q4")
		require.Error(t, err, "read through public/to-q4 returned %q", data)
		assert.NotContains(t, data, "finance")
	})

	t.Run("creating under a denied path is refused", func(t *testing.T) { //nolint:paralleltest // the subtests share one live mount and run in order
		_, err := target.Create("finance/new.md", 0o644)
		require.Error(t, err)
		_, err = target.Mkdir("finance/2027", 0o755)
		require.Error(t, err)
		_, err = os.Stat(filepath.Join(volumeDir, "finance/new.md"))
		assert.ErrorIs(t, err, os.ErrNotExist)
	})

	t.Run("renaming onto a denied path is refused", func(t *testing.T) { //nolint:paralleltest // the subtests share one live mount and run in order
		_, err := target.Create("public/overwrite.md", 0o644)
		require.NoError(t, err)

		require.Error(t, target.Rename("public/overwrite.md", "hr/salaries.md"))

		data, err := os.ReadFile(filepath.Join(volumeDir, "hr/salaries.md"))
		require.NoError(t, err)
		assert.Equal(t, "contents of hr/salaries.md", string(data), "the denied file is untouched")
	})

	t.Run("renaming a denied file out is refused", func(t *testing.T) { //nolint:paralleltest // the subtests share one live mount and run in order
		require.Error(t, target.Rename("hr/salaries.md", "public/salaries.md"))
		require.Error(t, target.Rename("hr", "hr-moved"), "hr has a denied file below it")
		_, err := os.Stat(filepath.Join(volumeDir, "hr/salaries.md"))
		assert.NoError(t, err)
	})

	t.Run("creating symlinks is refused", func(t *testing.T) { //nolint:paralleltest // the subtests share one live mount and run in order
		require.Error(t, target.Symlink("../finance/q4.md", "public/new-link"))
	})
}
