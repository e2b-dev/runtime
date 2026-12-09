package clusters

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/e2b-dev/infra/packages/shared/pkg/clusters/instances"
	infogrpc "github.com/e2b-dev/infra/packages/shared/pkg/grpc/orchestrator-info"
	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery"
	"github.com/e2b-dev/infra/packages/shared/pkg/telemetry"
)

// Cluster.Start's mode decides whether discovery runs immediately or waits for
// the first scheduled tick. A startup remote already applied its snapshot, so
// running one immediately would be a second, overlapping discovery round.
func TestClusterStartRunsInitialDiscoveryOnlyForSyncImmediately(t *testing.T) {
	t.Parallel()

	// The scheduled interval is far longer than this window, so any discovery
	// observed here is the initial round rather than a periodic one.
	const initialRoundWindow = 250 * time.Millisecond

	for _, tc := range []struct {
		name            string
		mode            initialSyncMode
		expectDiscovery bool
	}{
		{name: "syncImmediately runs the initial round", mode: syncImmediately, expectDiscovery: true},
		{name: "syncOnNextTick skips the initial round", mode: syncOnNextTick, expectDiscovery: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			discovered := make(chan struct{}, 1)
			clusterID := uuid.New()
			cluster := NewCluster(
				clusterID,
				nil,
				"",
				instances.NewSet(clusterID, listInstancesFunc{list: func(context.Context) ([]servicediscovery.Instance, error) {
					select {
					case discovered <- struct{}{}:
					default:
					}

					return nil, nil
				}}, func(ctx context.Context, _ servicediscovery.Instance) (*Instance, error) {
					return newTestInstance(ctx, uuid.Nil, servicediscovery.Instance{}, nil, nil), nil
				}, nil),
				nil,
			)
			t.Cleanup(func() { _ = cluster.Close(t.Context()) })
			cluster.initialSync = tc.mode

			cluster.Start(t.Context())

			select {
			case <-discovered:
				require.True(t, tc.expectDiscovery, "discovery must not run before the first scheduled tick")
			case <-time.After(initialRoundWindow):
				require.False(t, tc.expectDiscovery, "the initial discovery round did not run")
			}
		})
	}
}

//nolint:paralleltest // ReplaceGlobals mutates process state
func TestClusterStartLogsFailedDiscoveryWithClusterID(t *testing.T) {
	core, logs := observer.New(zap.ErrorLevel)
	t.Cleanup(logger.ReplaceGlobals(t.Context(), logger.NewTracedLoggerFromCore(core)))

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(server.Close)

	record := Record{ID: uuid.New(), Endpoint: strings.TrimPrefix(server.URL, "http://")}
	cluster, err := newRemoteCluster(nil, nil, record)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cluster.Close(t.Context()) })

	cluster.Start(t.Context())
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		failures := logs.FilterLevelExact(zap.ErrorLevel).All()
		require.NotEmpty(c, failures)
		fields := failures[0].ContextMap()
		assert.Equal(c, record.ID.String(), fields["cluster.id"])
		assert.Contains(c, fields["error"], "403 Forbidden")
	}, time.Second, 10*time.Millisecond)
}

func TestPoolClosePreventsLateStartupMutation(t *testing.T) {
	t.Parallel()

	t.Run("Pool Close cancels an in-flight startup probe", func(t *testing.T) {
		t.Parallel()

		lifecycleCtx, cancel := context.WithCancel(t.Context())
		pool := newLifecycleTestPool(cancel, nil)
		t.Cleanup(func() { pool.Close(t.Context()) })
		probeStarted := make(chan struct{})
		probeCanceled := make(chan error, 1)
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
			close(probeStarted)
			<-request.Context().Done()
			probeCanceled <- request.Context().Err()
		}))
		t.Cleanup(server.Close)
		target := Record{ID: uuid.New(), Endpoint: strings.TrimPrefix(server.URL, "http://")}
		startResult := make(chan error, 1)
		go func() { startResult <- pool.startInitialRemoteCluster(lifecycleCtx, target) }()

		completionCtx, completionCancel := context.WithTimeout(t.Context(), time.Second)
		defer completionCancel()
		select {
		case <-probeStarted:
		case <-completionCtx.Done():
			require.Fail(t, "startup probe did not reach its cancellation barrier")
		}

		closeFinished := make(chan struct{})
		go func() {
			pool.Close(completionCtx)
			close(closeFinished)
		}()
		select {
		case <-lifecycleCtx.Done():
		case <-completionCtx.Done():
			require.Fail(t, "Pool.Close did not cancel the lifecycle context")
		}
		select {
		case err := <-probeCanceled:
			require.ErrorIs(t, err, context.Canceled)
		case <-completionCtx.Done():
			require.Fail(t, "in-flight startup probe did not observe Pool.Close cancellation")
		}
		select {
		case err := <-startResult:
			require.ErrorIs(t, err, context.Canceled)
		case <-completionCtx.Done():
			require.Fail(t, "in-flight startup probe did not return after Pool.Close")
		}
		select {
		case <-closeFinished:
		case <-completionCtx.Done():
			require.Fail(t, "Pool.Close did not finish after canceling the startup probe")
		}

		pool.finishStartup(lifecycleCtx)

		assert.Empty(t, pool.clusters.Items(), "Pool.Close must prevent late insertion and background startup")
		select {
		case <-pool.StartupReady():
			require.Fail(t, "Pool.Close must prevent late readiness")
		default:
		}
	})

	t.Run("open pool positive control", func(t *testing.T) {
		t.Parallel()

		lifecycleCtx, cancel := context.WithCancel(t.Context())
		pool := newLifecycleTestPool(cancel, nil)
		remote, err := newRemoteCluster(nil, nil, Record{ID: uuid.New(), Endpoint: "127.0.0.1:1"})
		require.NoError(t, err)
		remote.initialSync = syncOnNextTick
		require.NoError(t, pool.clusters.Add(lifecycleCtx, remote.ID, remote))
		require.Len(t, pool.clusters.Items(), 1, "an open pool must accept startup insertion")
		pool.finishStartup(lifecycleCtx)

		select {
		case <-pool.StartupReady():
		case <-t.Context().Done():
			require.Fail(t, "open pool did not become ready")
		}
		pool.Close(t.Context())
	})
}

func newLifecycleTestPool(cancel context.CancelFunc, list func(context.Context) ([]Record, error)) *Pool {
	return newPool(cancel, clusterSource{tel: telemetry.NewNoopClient(), localCreds: insecure.NewCredentials()}, list)
}

func TestPoolLocalInstanceJoinedCoalescesAndKeepsTheToken(t *testing.T) {
	t.Parallel()

	_, cancel := context.WithCancel(t.Context())
	pool := newLifecycleTestPool(cancel, nil)

	for range 3 {
		pool.notifyLocalInstance()
	}

	select {
	case <-pool.LocalInstanceJoined():
	default:
		require.Fail(t, "a join sent before anyone received must be kept")
	}
	select {
	case <-pool.LocalInstanceJoined():
		require.Fail(t, "joins must coalesce into one token")
	default:
	}
}

// fakeInfoServer answers ServiceInfo as a healthy process serving both roles,
// which is what the local backend's one instance reports.
type fakeInfoServer struct {
	infogrpc.UnimplementedInfoServiceServer
}

func (s *fakeInfoServer) ServiceInfo(context.Context, *emptypb.Empty) (*infogrpc.ServiceInfoResponse, error) {
	return &infogrpc.ServiceInfoResponse{
		NodeId:        "local",
		ServiceId:     "svc-1",
		ServiceStatus: infogrpc.ServiceInfoStatus_Healthy,
		ServiceRoles:  []infogrpc.ServiceInfoRole{infogrpc.ServiceInfoRole_Orchestrator, infogrpc.ServiceInfoRole_TemplateBuilder},
	}, nil
}

// The real wiring, clusterSource.newCluster -> newLocalCluster -> newInstance ->
// PoolInsert, reports the local cluster's first instance. The server's cleanup
// is registered first so the pool, and with it the instance's connection,
// closes before the server stops.
func TestPoolReportsTheLocalClusterFirstInstance(t *testing.T) {
	t.Parallel()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := grpc.NewServer()
	infogrpc.RegisterInfoServiceServer(srv, &fakeInfoServer{})

	go func() { _ = srv.Serve(lis) }()

	t.Cleanup(srv.Stop)

	discovery, err := servicediscovery.NewLocal(lis.Addr().String())
	require.NoError(t, err)

	lifecycleCtx, cancel := context.WithCancel(t.Context())
	pool := newLifecycleTestPool(cancel, nil)
	t.Cleanup(func() { pool.Close(t.Context()) })
	pool.source.local = localClusterConfig()
	pool.source.localDiscovery = discovery

	local, err := pool.source.newCluster(*localClusterConfig())
	require.NoError(t, err)
	require.NoError(t, pool.clusters.Add(lifecycleCtx, local.ID, local))

	// The wait spans one failed round and the next one.
	select {
	case <-pool.LocalInstanceJoined():
	case <-time.After(instancesSyncTimeout + instancesSyncInterval):
		require.Fail(t, "the local cluster's first instance did not report a join")
	}

	_, found := pool.GetClusterById(local.ID)
	require.True(t, found, "a reported join must find its cluster in the pool")
	assert.Len(t, local.GetOrchestrators(), 1)
}
