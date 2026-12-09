package nodemanager

import (
	"context"
	"strconv"

	"google.golang.org/grpc/metadata"

	"github.com/e2b-dev/infra/packages/api/internal/clusters"
	grpcshared "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	"github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator"
	orchestratorinfo "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
)

type NodeMetadata struct {
	// Service instance ID is unique identifier for every orchestrator process, after restart it will change.
	// In the future, we want to migrate to using this ID instead of node ID for tracking orchestrators-
	ServiceInstanceID string

	Commit  string
	Version string
}

func metadataFromServiceInfo(info *orchestratorinfo.ServiceInfoResponse) NodeMetadata {
	return NodeMetadata{
		ServiceInstanceID: info.GetServiceId(),
		Commit:            info.GetServiceCommit(),
		Version:           info.GetServiceVersion(),
	}
}

func (n *Node) setMetadata(md NodeMetadata) {
	n.mutex.Lock()
	defer n.mutex.Unlock()

	n.meta = md
}

func (n *Node) Metadata() NodeMetadata {
	n.mutex.RLock()
	defer n.mutex.RUnlock()

	return n.meta
}

func (n *Node) GetSandboxCreateCtx(ctx context.Context, req *orchestrator.SandboxCreateRequest) (*clusters.GRPCClient, context.Context) {
	// Pass snapshot (is_resume) and the team via metadata so the server-side
	// stats handler can include them in otelgrpc metric attributes during TagRPC.
	ctx = metadata.AppendToOutgoingContext(ctx,
		grpcshared.IsResumeMetadataKey, strconv.FormatBool(req.GetSandbox().GetSnapshot()),
		grpcshared.TeamIDMetadataKey, req.GetSandbox().GetTeamId(),
	)

	return n.client, ctx
}

// GetSandboxClient returns the node client with the sandbox's team on the
// outgoing metadata, so the orchestrator's RPC metrics carry it.
func (n *Node) GetSandboxClient(ctx context.Context, teamID string) (*clusters.GRPCClient, context.Context) {
	return n.client, metadata.AppendToOutgoingContext(ctx, grpcshared.TeamIDMetadataKey, teamID)
}
