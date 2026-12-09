package instances

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/machineinfo"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
)

type fakeInfoClient struct {
	infogrpc.InfoServiceClient

	resp     *infogrpc.ServiceInfoResponse
	err      error
	deadline time.Duration
}

func (f *fakeInfoClient) ServiceInfo(ctx context.Context, _ *emptypb.Empty, _ ...grpc.CallOption) (*infogrpc.ServiceInfoResponse, error) {
	if d, ok := ctx.Deadline(); ok {
		f.deadline = time.Until(d)
	}

	if f.err != nil {
		return nil, f.err
	}

	return proto.CloneOf(f.resp), nil
}

func noClose() error { return nil }

func TestFrom_ProjectsBothFacetsOntoThePoolEntry(t *testing.T) {
	t.Parallel()

	clusterID := uuid.New()
	instance := From(clusterID, servicediscovery.Instance{
		WorkloadID: "alloc-1", NodeID: "node-a", IPAddress: "10.0.0.1", Port: 5008, Backend: "nomad",
	}, nil, noClose)

	assert.Equal(t, "alloc-1", instance.WorkloadID())
	assert.Equal(t, "node-a", instance.NodeID)
	assert.Equal(t, "10.0.0.1", instance.LocalIPAddress)
	assert.Equal(t, "nomad", instance.Backend)
	assert.Equal(t, clusterID, instance.ClusterID)
	assert.Nil(t, instance.ServiceInfo())
}

func TestSync_AppliesTheReport(t *testing.T) {
	t.Parallel()

	changedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	resp := &infogrpc.ServiceInfoResponse{
		ServiceId:              "svc-1",
		ServiceVersion:         "1.2.3",
		ServiceCommit:          "abc",
		ServiceStatus:          infogrpc.ServiceInfoStatus_Draining,
		ServiceStatusChangedAt: timestamppb.New(changedAt),
		ServiceRoles:           []infogrpc.ServiceInfoRole{infogrpc.ServiceInfoRole_TemplateBuilder},
		MachineInfo:            &infogrpc.MachineInfo{CpuArchitecture: "amd64", CpuModel: "106"},
		MetricCpuCount:         8,
	}
	instance := From(uuid.New(), servicediscovery.Instance{}, &fakeInfoClient{resp: resp}, noClose)

	require.NoError(t, instance.Sync(t.Context()))

	assert.Equal(t, Info{
		ServiceInstanceID:    "svc-1",
		ServiceVersion:       "1.2.3",
		ServiceVersionCommit: "abc",
		Status:               infogrpc.ServiceInfoStatus_Draining,
		StatusChangedAt:      changedAt,
		IsBuilder:            true,
		IsOrchestrator:       false,
	}, instance.GetInfo())
	assert.Equal(t, machineinfo.MachineInfo{CPUArchitecture: "amd64", CPUModel: "106"}, instance.GetMachineInfo())
	assert.True(t, proto.Equal(resp, instance.ServiceInfo()))

	instance.ServiceInfo().MetricCpuCount = 1
	assert.Equal(t, uint32(8), instance.ServiceInfo().GetMetricCpuCount())
}

func TestSync_BoundsTheCall(t *testing.T) {
	t.Parallel()

	client := &fakeInfoClient{resp: &infogrpc.ServiceInfoResponse{}}
	instance := From(uuid.New(), servicediscovery.Instance{}, client, noClose)

	require.NoError(t, instance.Sync(t.Context()))
	assert.Positive(t, client.deadline)
	assert.LessOrEqual(t, client.deadline, maxInstanceSyncCallTimeout)
}

func TestSync_MarksUnhealthyAfterThreeFailuresAndResetsOnSuccess(t *testing.T) {
	t.Parallel()

	client := &fakeInfoClient{resp: &infogrpc.ServiceInfoResponse{ServiceVersion: "1.0.0", ServiceStatus: infogrpc.ServiceInfoStatus_Healthy}}
	instance := From(uuid.New(), servicediscovery.Instance{}, client, noClose)
	require.NoError(t, instance.Sync(t.Context()))

	client.err = status.Error(codes.Unavailable, "down")
	for range 2 {
		require.EqualError(t, instance.Sync(t.Context()), "[Unavailable] down")
		assert.Equal(t, infogrpc.ServiceInfoStatus_Healthy, instance.GetInfo().Status)
	}

	require.Error(t, instance.Sync(t.Context()))
	info := instance.GetInfo()
	assert.Equal(t, infogrpc.ServiceInfoStatus_Unhealthy, info.Status)
	assert.False(t, info.StatusChangedAt.IsZero())
	assert.Equal(t, "1.0.0", info.ServiceVersion)

	client.err = nil
	require.NoError(t, instance.Sync(t.Context()))
	assert.Equal(t, infogrpc.ServiceInfoStatus_Healthy, instance.GetInfo().Status)

	client.err = errors.New("down")
	for range 2 {
		require.EqualError(t, instance.Sync(t.Context()), "down")
		assert.Equal(t, infogrpc.ServiceInfoStatus_Healthy, instance.GetInfo().Status)
	}
}

func TestNew_ClosesTheClientWhenTheFirstSyncFails(t *testing.T) {
	t.Parallel()

	closed := 0
	instance, err := New(t.Context(), uuid.New(), servicediscovery.Instance{}, &fakeInfoClient{err: errors.New("down")}, func() error {
		closed++

		return errors.New("close failed")
	})

	require.EqualError(t, err, "down")
	assert.Nil(t, instance)
	assert.Equal(t, 1, closed)
}

func TestNew_ReturnsASyncedInstance(t *testing.T) {
	t.Parallel()

	closed := 0
	instance, err := New(t.Context(), uuid.New(), servicediscovery.Instance{WorkloadID: "alloc-1"},
		&fakeInfoClient{resp: &infogrpc.ServiceInfoResponse{ServiceId: "svc-1"}},
		func() error {
			closed++

			return nil
		})

	require.NoError(t, err)
	assert.Equal(t, "svc-1", instance.GetInfo().ServiceInstanceID)
	assert.Zero(t, closed)

	require.NoError(t, instance.Close())
	assert.Equal(t, 1, closed)
}
