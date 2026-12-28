package orchestrator

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/api/integration/internal/setup"
	storagepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/sandbox/storage"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
)

func TestList(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	client := setup.GetOrchestratorClient(t, ctx)

	_, err := client.List(ctx, &emptypb.Empty{})
	require.NoError(t, err)
}

// A node that reports the capability serves the call, and answers with the
// process ID its service info reports.
func TestListSnapshotWrites(t *testing.T) {
	t.Parallel()

	conn, err := grpc.NewClient(setup.OrchestratorHost, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	info, err := orchestratorinfo.NewInfoServiceClient(conn).ServiceInfo(t.Context(), &emptypb.Empty{})
	require.NoError(t, err)
	require.NotEmpty(t, info.GetServiceId())
	require.Contains(t, info.GetCapabilities(), orchestratorinfo.CapabilitySandboxStorageListSnapshotWrites)

	writes, err := storagepb.NewSandboxStorageServiceClient(conn).ListSnapshotWrites(t.Context(), storagepb.ListSnapshotWritesRequest_builder{}.Build())
	require.NoError(t, err)
	assert.Equal(t, info.GetServiceId(), writes.GetServiceId())
}

// A node checks a DeleteSnapshotFiles request against the contract's field
// rules before anything else looks at it.
func TestDeleteSnapshotFilesRefusesAMalformedRequest(t *testing.T) {
	t.Parallel()

	conn, err := grpc.NewClient(setup.OrchestratorHost, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	_, err = storagepb.NewSandboxStorageServiceClient(conn).DeleteSnapshotFiles(t.Context(), storagepb.DeleteSnapshotFilesRequest_builder{}.Build())
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}
