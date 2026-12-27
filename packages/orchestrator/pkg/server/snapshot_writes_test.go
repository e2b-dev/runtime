//go:build linux

package server

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/e2b-dev/infra/packages/orchestrator/pkg/service"
	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
)

// Asked over a connection, as a caller asks. The answer names the process
// that gives it, not the node. A snapshot with two holders is listed once and
// until the last of them ends, also when one of them ends twice, and under
// the spelling its files are stored under. An ID that is not a UUID is never
// listed: no snapshot can be taken under it.
func TestListSnapshotWrites(t *testing.T) {
	t.Parallel()

	s := &Server{info: &service.ServiceInfo{ClientId: "node-1", ServiceId: "process-1"}}
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	storagepb.RegisterSandboxStorageServiceServer(server, s)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///snapshot-writes",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	list := func() []string {
		resp, err := storagepb.NewSandboxStorageServiceClient(conn).ListSnapshotWrites(t.Context(), storagepb.ListSnapshotWritesRequest_builder{}.Build())
		require.NoError(t, err)
		require.Equal(t, "process-1", resp.GetServiceId())

		return resp.GetBuildIds()
	}

	const (
		stored = "550e8400-e29b-41d4-a716-446655440000"
		other  = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	)
	endCall := s.snapshotWrites.hold("550E8400-E29B-41D4-A716-446655440000")
	endUpload := s.snapshotWrites.hold(stored)
	endOther := s.snapshotWrites.hold(other)
	endRefused := s.snapshotWrites.hold("not-a-build-id")
	endEmpty := s.snapshotWrites.hold("")
	require.ElementsMatch(t, []string{stored, other}, list())

	endCall()
	endCall()
	require.ElementsMatch(t, []string{stored, other}, list(), "the upload still holds the snapshot its call has left")

	endUpload()
	require.Equal(t, []string{other}, list())

	endOther()
	endRefused()
	endEmpty()
	require.Empty(t, list())
}
