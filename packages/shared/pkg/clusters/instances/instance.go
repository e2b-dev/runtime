package instances

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	e2bgrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/machineinfo"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
)

const (
	// maxSyncFailuresBeforeUnhealthy defines the number of consecutive sync failures
	// before an instance is marked as unhealthy.
	maxSyncFailuresBeforeUnhealthy = 3

	maxInstanceSyncCallTimeout = 1 * time.Second
)

// Instance is one discovered service instance and the state it last reported
// over ServiceInfo.
type Instance struct {
	// Identifier that uniquely identifies the instance so it will not be registered multiple times.
	// Depending on service discovery used, it can be combination of different parameters, what service discovery gives us.
	workloadID string

	ClusterID uuid.UUID
	NodeID    string

	LocalIPAddress string

	// Backend is the discovery lister the instance came from, carried through
	// so a node built from this one can still say how it was found.
	Backend string

	info    infogrpc.InfoServiceClient
	closeFn func() error

	serviceInstanceID    string
	serviceVersion       string
	serviceVersionCommit string

	status          infogrpc.ServiceInfoStatus
	statusChangedAt time.Time
	machine         machineinfo.MachineInfo
	isBuilder       bool
	isOrchestrator  bool
	serviceInfo     *infogrpc.ServiceInfoResponse

	syncFailCount int

	mutex sync.RWMutex
}

// Info contains synchronized instance information
type Info struct {
	ServiceInstanceID    string
	ServiceVersion       string
	ServiceVersionCommit string
	Status               infogrpc.ServiceInfoStatus
	StatusChangedAt      time.Time
	IsOrchestrator       bool
	IsBuilder            bool
}

// From projects a discovered instance onto a pool entry without syncing it.
// The process identity becomes the pool's key, so a restart replaces rather
// than shadows; the machine is kept because a build persists the one it was
// placed on and resolves it again later. Close calls closeFn.
func From(clusterID uuid.UUID, sd servicediscovery.Instance, info infogrpc.InfoServiceClient, closeFn func() error) *Instance {
	return &Instance{
		workloadID:     sd.WorkloadID,
		NodeID:         sd.NodeID,
		ClusterID:      clusterID,
		LocalIPAddress: sd.IPAddress,
		Backend:        sd.Backend,

		info:    info,
		closeFn: closeFn,
	}
}

// New is From followed by a first Sync. When that sync fails it calls closeFn
// and returns the sync error.
func New(ctx context.Context, clusterID uuid.UUID, sd servicediscovery.Instance, info infogrpc.InfoServiceClient, closeFn func() error) (*Instance, error) {
	// Create with default values that will be updated on sync before returning the instance,
	// so we will never have uninitialized instance status or roles.
	//
	// For case with local cluster we will not receive instance ID from service discovery, but its not needed for proxy routing,
	// so it can be empty and will be filled after first sync.
	i := From(clusterID, sd, info, closeFn)

	err := i.Sync(ctx)
	if err != nil {
		closeErr := closeFn()
		if closeErr != nil {
			logger.L().Error(
				ctx, "Failed to close gRPC Connection after instance sync failure",
				zap.Error(closeErr),
				logger.WithNodeID(i.NodeID),
				logger.WithClusterID(i.ClusterID),
				logger.WithServiceInstanceID(i.serviceInstanceID),
			)
		}

		return nil, err
	}

	return i, nil
}

func (i *Instance) WorkloadID() string {
	return i.workloadID
}

func (i *Instance) GetNodeID() string {
	return i.NodeID
}

func (i *Instance) InfoClient() infogrpc.InfoServiceClient {
	return i.info
}

// Sync function can be called on freshly initialized instance to populate its data
// In initial case its possible that service instance id needed for proper remote cluster routing is not yet set.
func (i *Instance) Sync(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, maxInstanceSyncCallTimeout)
	defer cancel()

	info, err := i.info.ServiceInfo(ctx, &emptypb.Empty{})
	err = e2bgrpc.UnwrapError(err)
	if err != nil {
		i.mutex.Lock()
		defer i.mutex.Unlock()

		i.syncFailCount++
		if i.syncFailCount >= maxSyncFailuresBeforeUnhealthy {
			logger.L().Warn(ctx, "Instance sync failed multiple times, marking instance as unhealthy",
				logger.WithNodeID(i.NodeID),
				logger.WithClusterID(i.ClusterID),
				logger.WithServiceInstanceID(i.serviceInstanceID),
				zap.Int("counter", i.syncFailCount),
				zap.Error(err),
			)

			if i.status != infogrpc.ServiceInfoStatus_Unhealthy {
				i.status = infogrpc.ServiceInfoStatus_Unhealthy
				i.statusChangedAt = time.Now()
			}
		}

		return err
	}

	i.mutex.Lock()
	defer i.mutex.Unlock()

	i.syncFailCount = 0

	if ts := info.GetServiceStatusChangedAt(); ts.IsValid() {
		i.statusChangedAt = ts.AsTime()
	}

	i.status = info.GetServiceStatus()
	i.machine = machineinfo.FromGRPCInfo(info.GetMachineInfo())

	i.serviceInstanceID = info.GetServiceId()
	i.serviceVersion = info.GetServiceVersion()
	i.serviceVersionCommit = info.GetServiceCommit()

	// We don't want to check array every time,
	// this is why we are caching value during instance sync.
	roles := info.GetServiceRoles()
	i.isBuilder = slices.Contains(roles, infogrpc.ServiceInfoRole_TemplateBuilder)
	i.isOrchestrator = slices.Contains(roles, infogrpc.ServiceInfoRole_Orchestrator)

	// gRPC decodes each response into a new message, so it is stored as is;
	// ServiceInfo clones it on the way out.
	i.serviceInfo = info

	return nil
}

func (i *Instance) GetMachineInfo() machineinfo.MachineInfo {
	i.mutex.RLock()
	defer i.mutex.RUnlock()

	return i.machine
}

func (i *Instance) GetInfo() Info {
	i.mutex.RLock()
	defer i.mutex.RUnlock()

	return i.infoLocked()
}

func (i *Instance) infoLocked() Info {
	return Info{
		ServiceInstanceID:    i.serviceInstanceID,
		ServiceVersion:       i.serviceVersion,
		ServiceVersionCommit: i.serviceVersionCommit,
		Status:               i.status,
		StatusChangedAt:      i.statusChangedAt,
		IsOrchestrator:       i.isOrchestrator,
		IsBuilder:            i.isBuilder,
	}
}

// ServiceInfo is a copy of the last successful ServiceInfo response, or nil
// before the first one.
func (i *Instance) ServiceInfo() *infogrpc.ServiceInfoResponse {
	i.mutex.RLock()
	defer i.mutex.RUnlock()

	return i.lastServiceInfo()
}

// Snapshot returns GetInfo and ServiceInfo from the same sync.
func (i *Instance) Snapshot() (Info, *infogrpc.ServiceInfoResponse) {
	i.mutex.RLock()
	defer i.mutex.RUnlock()

	return i.infoLocked(), i.lastServiceInfo()
}

func (i *Instance) lastServiceInfo() *infogrpc.ServiceInfoResponse {
	if i.serviceInfo == nil {
		return nil
	}

	return proto.CloneOf(i.serviceInfo)
}

func (i *Instance) Close() error {
	return i.closeFn()
}
