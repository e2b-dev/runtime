//go:build linux

package factories

import (
	"fmt"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/cfg"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/chrooted"
	"github.com/e2b-dev/infra/packages/orchestrator/pkg/sandbox"
)

func freeTCPPort(t *testing.T) uint16 {
	t.Helper()

	var lc net.ListenConfig
	lis, err := lc.Listen(t.Context(), "tcp", ":0")
	require.NoError(t, err)
	port := lis.Addr().(*net.TCPAddr).Port
	require.NoError(t, lis.Close())

	return uint16(port)
}

func TestNewNFSProxyServerReleasesPortmapperWhenNFSListenFails(t *testing.T) {
	t.Parallel()

	var lc net.ListenConfig
	busy, err := lc.Listen(t.Context(), "tcp", ":0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = busy.Close() })

	var config cfg.Config
	config.NetworkConfig.PortmapperPort = freeTCPPort(t)
	config.NetworkConfig.NFSProxyPort = uint16(busy.Addr().(*net.TCPAddr).Port)

	server, err := newNFSProxyServer(t.Context(), config, chrooted.NewBuilder(config), sandbox.NewSandboxesMap())
	require.ErrorContains(t, err, "failed to listen on nfs port")
	require.Nil(t, server)

	pmLis, err := lc.Listen(t.Context(), "tcp", fmt.Sprintf(":%d", config.NetworkConfig.PortmapperPort))
	require.NoError(t, err, "portmapper port is still held after the failed start")
	require.NoError(t, pmLis.Close())
}
