package clusters

import (
	"context"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/instances"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
)

type Instance struct {
	*instances.Instance

	client *GRPCClient

	mutex sync.Mutex
	// Builds this API placed here recently, which the reports may not show yet.
	reservations []buildReservation
}

// InstanceInfo contains synchronized instance information
type InstanceInfo = instances.Info

type instanceSet = instances.Set[*Instance]

func newInstance(ctx context.Context, clusterID uuid.UUID, sd servicediscovery.Instance, client *GRPCClient) (*Instance, error) {
	client.Init(ctx)

	core, err := instances.New(ctx, clusterID, sd, client.Info, client.Close)
	if err != nil {
		return nil, err
	}

	return &Instance{Instance: core, client: client}, nil
}

// buildReservationTTL is how long a build placed on a builder counts toward
// its load. The builder reports every instance sync, but a build's VM, and so
// its vCPUs, appear only once the builder has pulled and unpacked its image.
// Expiry rather than an explicit release keeps a build that never starts from
// holding capacity.
const buildReservationTTL = time.Minute

type buildReservation struct {
	vcpus   int64
	expires time.Time
}

// reserveBuild counts vcpus against this instance for buildReservationTTL.
func (i *Instance) reserveBuild(vcpus int64) {
	if vcpus <= 0 {
		return
	}

	i.mutex.Lock()
	defer i.mutex.Unlock()

	i.reservations = append(i.reservations, buildReservation{vcpus: vcpus, expires: time.Now().Add(buildReservationTTL)})
}

// cpuLoad is the host's CPU demand per core: vCPUs allocated to its VMs and
// reserved by recent builds, plus cores busy right now, over its core count.
// An instance that has not reported a core count scores +Inf, so any instance
// reporting load is preferred to it.
func (i *Instance) cpuLoad() float64 {
	report := i.ServiceInfo()

	i.mutex.Lock()
	defer i.mutex.Unlock()

	if report.GetMetricCpuCount() == 0 {
		return math.Inf(1)
	}

	now := time.Now()
	i.reservations = slices.DeleteFunc(i.reservations, func(r buildReservation) bool { return now.After(r.expires) })

	reserved := int64(0)
	for _, r := range i.reservations {
		reserved += r.vcpus
	}

	return (float64(report.GetMetricCpuAllocated())+float64(reserved))/float64(report.GetMetricCpuCount()) + float64(report.GetMetricCpuPercent())/100
}

func (i *Instance) GetClient() *GRPCClient {
	return i.client
}
