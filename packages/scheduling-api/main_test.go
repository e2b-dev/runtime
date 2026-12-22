package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/launchdarkly/go-server-sdk/v7/testhelpers/ldtestdata"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/e2b-dev/infra/packages/scheduling-api/internal/config"
	"github.com/e2b-dev/infra/packages/shared/pkg/featureflags"
	nodepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/node"
	reservationpb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/reservation"
	statepb "github.com/e2b-dev/infra/packages/shared/pkg/grpc/contracts/scheduling/state"
	"github.com/e2b-dev/infra/packages/shared/pkg/mtls"
	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	redisreservations "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/reservations/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

const hangTimeout = 30 * time.Second

var (
	reservationServiceName = reservationpb.ReservationService_ServiceDesc.ServiceName
	stateServiceName       = statepb.StateService_ServiceDesc.ServiceName
	nodeServiceName        = nodepb.NodeService_ServiceDesc.ServiceName
)

func newTestFeatureFlags(t *testing.T, sharded bool) *featureflags.Client {
	t.Helper()
	td := ldtestdata.DataSource()
	td.Update(td.Flag(featureflags.ValkeyShardedTeamSlotsFlag.Key()).VariationForAll(sharded))
	flags, err := featureflags.NewClientWithDatasource(td)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, flags.Close(context.WithoutCancel(t.Context()))) })

	return flags
}

func TestServe(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		layout  string
		sharded bool
	}{
		{"legacy", false},
		{"sharded", true},
	} {
		t.Run(tc.layout, func(t *testing.T) {
			t.Parallel()
			testServe(t, tc.sharded, tc.layout)
		})
	}
}

func testServe(t *testing.T, sharded bool, wantLayout string) {
	t.Helper()
	redisClient := redis_utils.SetupInstance(t)
	flags := newTestFeatureFlags(t, sharded)
	cfg := config.Config{TLS: mtls.ListenerSettings{Mode: "off"}, GRPCAddress: freeAddress(t)}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	served := make(chan error, 1)
	go func() { served <- serve(ctx, cfg, telemetry.NewNoopClient(), flags, 2*time.Second, redisClient) }()

	conn, err := grpc.NewClient(cfg.GRPCAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	callCtx, cancelCalls := context.WithTimeout(t.Context(), hangTimeout)
	defer cancelCalls()

	// Watches, not Check polling: the result must not depend on the drain's length.
	healthClient := healthv1.NewHealthClient(conn)
	watches := map[string]healthv1.Health_WatchClient{}
	for _, service := range []string{"", reservationServiceName, stateServiceName, nodeServiceName, sandboxtypes.ReservationOwnershipHealthService} {
		watch, err := healthClient.Watch(callCtx, &healthv1.HealthCheckRequest{Service: service}, grpc.WaitForReady(true))
		require.NoError(t, err)
		response, err := watch.Recv()
		require.NoError(t, err)
		require.Equal(t, healthv1.HealthCheckResponse_SERVING, response.GetStatus(), service)
		watches[service] = watch
	}

	client := reservationpb.NewReservationServiceClient(conn)
	teamID, sandbox, execution := uuid.New(), "sbx-"+uuid.NewString(), uuid.NewString()
	reserved, err := client.Reserve(callCtx, reservationpb.ReserveRequest_builder{TeamId: teamID.String(), SandboxId: sandbox, ExecutionId: execution, Limit: 1000}.Build())
	require.NoError(t, err)
	require.Equal(t, reservationpb.ReserveOutcome_RESERVE_OUTCOME_RESERVED, reserved.GetOutcome())
	usage, err := redisreservations.CountActive(callCtx, redisClient, teamID)
	require.NoError(t, err)
	require.EqualValues(t, 1, usage, "management usage must include the scheduler's pending start")
	_, err = client.FinishStart(callCtx, reservationpb.FinishStartRequest_builder{TeamId: teamID.String(), SandboxId: sandbox, ExecutionId: uuid.NewString(), Result: []byte("stale")}.Build())
	require.NoError(t, err)
	_, err = client.FinishStart(callCtx, reservationpb.FinishStartRequest_builder{TeamId: teamID.String(), SandboxId: sandbox, ExecutionId: execution, Result: []byte("result")}.Build())
	require.NoError(t, err)
	waited, err := client.WaitForStart(callCtx, reservationpb.WaitForStartRequest_builder{TeamId: teamID.String(), SandboxId: sandbox}.Build())
	require.NoError(t, err)
	require.Equal(t, reservationpb.WaitForStartOutcome_WAIT_FOR_START_OUTCOME_FINISHED, waited.GetOutcome())
	require.Equal(t, []byte("result"), waited.GetResult())

	state := statepb.NewStateServiceClient(conn)
	start := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	record, err := json.Marshal(sandboxtypes.Sandbox{
		SandboxID:   sandbox,
		TeamID:      teamID,
		ExecutionID: execution,
		StartTime:   start,
		EndTime:     start.Add(time.Hour),
		State:       sandboxtypes.StateRunning,
	})
	require.NoError(t, err)
	added, err := state.Add(callCtx, statepb.AddRequest_builder{Record: record}.Build())
	require.NoError(t, err)
	require.Equal(t, statepb.StateOutcome_STATE_OUTCOME_OK, added.GetOutcome())
	layout, err := redisClient.Get(callCtx, "sandbox:storage:{"+sandbox+"}:slot_mode").Result()
	require.NoError(t, err)
	require.Equal(t, wantLayout, layout)
	usage, err = redisreservations.CountActive(callCtx, redisClient, teamID)
	require.NoError(t, err)
	require.EqualValues(t, 1, usage, "management usage must include the running sandbox")
	got, err := state.Get(callCtx, statepb.GetRequest_builder{TeamId: teamID.String(), SandboxId: sandbox}.Build())
	require.NoError(t, err)
	require.Equal(t, statepb.StateOutcome_STATE_OUTCOME_OK, got.GetOutcome())
	require.JSONEq(t, string(record), string(got.GetRecord()), "Get returns the added record")

	items, err := state.TeamItems(callCtx, statepb.TeamItemsRequest_builder{TeamId: teamID.String()}.Build())
	require.NoError(t, err)
	var streamed [][]byte
	for {
		resp, err := items.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		require.NoError(t, err)
		streamed = append(streamed, resp.GetRecords()...)
	}
	require.Len(t, streamed, 1, "TeamItems streams the added record")
	require.JSONEq(t, string(record), string(streamed[0]))

	counts, err := state.TeamsWithSandboxCount(callCtx, statepb.TeamsWithSandboxCountRequest_builder{}.Build())
	require.NoError(t, err)
	require.Equal(t, int64(1), counts.GetCounts()[teamID.String()])

	begun, err := state.BeginRemoving(callCtx, statepb.BeginRemovingRequest_builder{
		TeamId:    teamID.String(),
		SandboxId: sandbox,
		Options:   statepb.RemoveOptions_builder{Action: statepb.RemoveAction_REMOVE_ACTION_KILL}.Build(),
	}.Build())
	require.NoError(t, err)
	require.Equal(t, statepb.StateOutcome_STATE_OUTCOME_OK, begun.GetOutcome())
	transitionID := begun.GetTransition().GetId()
	require.NotEmpty(t, transitionID, "this call started the kill")
	finished, err := state.FinishTransition(callCtx, statepb.FinishTransitionRequest_builder{
		TeamId:       teamID.String(),
		SandboxId:    sandbox,
		TransitionId: transitionID,
		Action:       statepb.RemoveAction_REMOVE_ACTION_KILL,
		Result:       statepb.TransitionResult_builder{}.Build(),
	}.Build())
	require.NoError(t, err)
	require.Equal(t, statepb.StateOutcome_STATE_OUTCOME_OK, finished.GetOutcome())
	transitionWait, err := state.WaitForTransition(callCtx, statepb.WaitForTransitionRequest_builder{TeamId: teamID.String(), SandboxId: sandbox, TransitionId: transitionID}.Build())
	require.NoError(t, err)
	require.Equal(t, statepb.WaitForTransitionOutcome_WAIT_FOR_TRANSITION_OUTCOME_FINISHED, transitionWait.GetOutcome())

	stop()
	for service, watch := range watches {
		response, err := watch.Recv()
		require.NoError(t, err, service)
		assert.Equal(t, healthv1.HealthCheckResponse_NOT_SERVING, response.GetStatus(), service)
	}
	cancelCalls()

	select {
	case err := <-served:
		require.NoError(t, err)
	case <-time.After(shutdownTimeout + hangTimeout):
		require.Fail(t, "serve did not return after shutdown")
	}
}

func TestServeListenerInUse(t *testing.T) {
	t.Parallel()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, listener.Close()) })

	err = serve(t.Context(), config.Config{TLS: mtls.ListenerSettings{Mode: "off"}, GRPCAddress: listener.Addr().String()}, telemetry.NewNoopClient(), newTestFeatureFlags(t, false), 0, nil)
	require.ErrorContains(t, err, "gRPC listener initialization failed")
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())

	return address
}
