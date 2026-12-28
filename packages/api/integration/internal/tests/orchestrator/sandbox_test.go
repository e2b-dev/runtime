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
	"google.golang.org/protobuf/types/known/timestamppb"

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

// A node that reports the capability answers a request that keeps every rule
// itself. The node these tests reach has no setting for deletes, so it
// refuses, and says why.
func TestDeleteSnapshotFilesIsOffWithoutTheSetting(t *testing.T) {
	t.Parallel()

	conn, err := grpc.NewClient(setup.OrchestratorHost, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	info, err := orchestratorinfo.NewInfoServiceClient(conn).ServiceInfo(t.Context(), &emptypb.Empty{})
	require.NoError(t, err)
	require.Contains(t, info.GetCapabilities(), orchestratorinfo.CapabilitySandboxStorageDeleteSnapshotFiles)

	_, err = storagepb.NewSandboxStorageServiceClient(conn).DeleteSnapshotFiles(t.Context(), storagepb.DeleteSnapshotFilesRequest_builder{
		ServiceId:      info.GetServiceId(),
		DecidedAt:      timestamppb.Now(),
		StorageAddress: "https://account.example/container",
		Snapshots: []*storagepb.SnapshotFiles{storagepb.SnapshotFiles_builder{
			BuildId:    "6ba7b810-9dad-41d1-80b4-00c04fd430c8",
			TeamId:     "7c9e6679-7425-40de-944b-e07fc1f90ae7",
			TemplateId: "template-1",
		}.Build()},
	}.Build())

	answer := status.Convert(err)
	require.Equal(t, codes.FailedPrecondition, answer.Code(), answer.Message())
	require.Len(t, answer.Details(), 1)
	detail, ok := answer.Details()[0].(*storagepb.DeleteSnapshotFilesErrorDetail)
	require.True(t, ok)
	assert.Equal(t, storagepb.DeleteSnapshotFilesErrorReason_DELETE_SNAPSHOT_FILES_ERROR_REASON_DELETES_OFF, detail.GetReason())
}
