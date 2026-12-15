package orchestrator

import (
	"context"
	"errors"
	"net"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	redis_utils "github.com/e2b-dev/infra/packages/shared/pkg/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	redisbackend "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
)

func TestReservationOwnershipPersistsAcrossRestarts(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	enabled, err := reservationOwnershipEnabled(ctx, client)
	require.NoError(t, err)
	require.False(t, enabled)

	for range 2 {
		enabled, err = persistReservationOwnership(ctx, client)
		require.NoError(t, err)
		require.True(t, enabled)
	}
	ttl, err := client.TTL(ctx, redisbackend.ReservationOwnershipKey).Result()
	require.NoError(t, err)
	require.Equal(t, time.Duration(-1), ttl)

	enabled, err = reservationOwnershipEnabled(ctx, client)
	require.NoError(t, err)
	require.True(t, enabled)
}

func TestReservationOwnershipRejectsInvalidMarker(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	client := redis_utils.SetupInstance(t)
	key := redisbackend.ReservationOwnershipKey
	require.NoError(t, client.Set(ctx, key, "invalid", 0).Err())
	_, err := reservationOwnershipEnabled(ctx, client)
	require.Error(t, err)
	_, err = persistReservationOwnership(ctx, client)
	require.Error(t, err)
	require.Equal(t, "invalid", client.Get(ctx, key).Val())
	require.NoError(t, client.Del(ctx, key).Err())
	require.NoError(t, client.HSet(ctx, key, "wrong", "type").Err())
	_, err = reservationOwnershipEnabled(ctx, client)
	require.ErrorContains(t, err, "WRONGTYPE")
}

type ownershipMarkerReader struct {
	redis.Cmdable

	reads      int
	activateAt int
}

func (c *ownershipMarkerReader) Get(context.Context, string) *redis.StringCmd {
	c.reads++
	if c.reads < c.activateAt {
		return redis.NewStringResult("", redis.Nil)
	}

	return redis.NewStringResult("1", nil)
}

func TestWaitForReservationWritersObservesPeerActivation(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct{ name, namespace, pod, target string }{
			{"unavailable discovery", "test", "api-1", "dns:///writers.test.svc.example.internal:6133"},
			{"external scheduler", "test", "api-1", "dns:///writers.example.net:6133"},
			{"no pod identity", "", "", ""},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), 11*time.Second)
			client := &ownershipMarkerReader{activateAt: 3}
			err := waitForReservationWriters(ctx, client, tc.namespace, tc.pod, tc.target)
			cancel()
			require.NoError(t, err, tc.name)
			require.Equal(t, 3, client.reads, tc.name)
		}
	})
}

func TestReservationDiscoveryBackoffKeepsPollingMarker(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
		defer cancel()
		client := &ownershipMarkerReader{activateAt: 15}
		start := time.Now()
		var probes []time.Duration
		err := pollReservationOwnership(ctx, client, true, func(context.Context) error {
			probes = append(probes, time.Since(start))

			return errors.New("writer not ready")
		})
		require.NoError(t, err)
		require.Equal(t, []time.Duration{0, 5 * time.Second, 15 * time.Second, 35 * time.Second, 65 * time.Second}, probes)
		require.Equal(t, 70*time.Second, time.Since(start))
	})
}

func TestLocalSchedulerTarget(t *testing.T) {
	t.Parallel()
	for _, host := range []string{"writers", "writers.test", "writers.test.svc", "writers.test.svc.example.internal"} {
		for _, prefix := range []string{"", "dns:///"} {
			target := prefix + host + ":6133"
			conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			got, port, err := localSchedulerTarget("test", conn.CanonicalTarget())
			require.NoError(t, err, target)
			require.Equal(t, host, got)
			require.Equal(t, "6133", port)
		}
	}

	for _, target := range []string{
		"dns:///:6133",
		"dns:///writers.:6133",
		"dns:///bad_name:6133",
		"dns:///writers.other:6133",
		"dns:///writers.other.svc:6133",
		"dns:///writers.other.svc.example.internal:6133",
		"dns:///writers.test.example.net:6133",
		"dns:///writers.test.svc.:6133",
		"dns://custom-authority/writers.test.svc.example.internal:6133",
		"dns:///writers.test.svc.example.internal",
		"dns:///127.0.0.1:6133",
		"dns:///[::1]:6133",
		"passthrough:///writers.test.svc.example.internal:6133",
	} {
		_, _, err := localSchedulerTarget("test", target)
		require.Error(t, err, target)
	}
}

func reservationWriterPod(t *testing.T, name, app, port string, status healthv1.HealthCheckResponse_ServingStatus) *corev1.Pod {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	h := health.NewServer()
	if status != healthv1.HealthCheckResponse_UNKNOWN {
		h.SetServingStatus(sandboxtypes.ReservationOwnershipHealthService, status)
	}
	server := grpc.NewServer()
	healthv1.RegisterHealthServer(server, h)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, UID: types.UID(name), Namespace: "test",
			Labels: map[string]string{"app.kubernetes.io/name": app},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{
			Name: app, Ports: []corev1.ContainerPort{{Name: port, ContainerPort: int32(listener.Addr().(*net.TCPAddr).Port)}},
		}}},
		Status: corev1.PodStatus{
			PodIP: "127.0.0.1", Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name: app, Ready: true, ContainerID: "containerd://" + name,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
}

func TestCheckReservationWriters(t *testing.T) {
	t.Parallel()
	self := reservationWriterPod(t, "api-1", "api", "grpc-internal", healthv1.HealthCheckResponse_SERVING)
	scheduler := reservationWriterPod(t, "scheduler-1", "scheduling-api", "grpc", healthv1.HealthCheckResponse_SERVING)
	old := reservationWriterPod(t, "api-2", "api", "grpc-internal", healthv1.HealthCheckResponse_UNKNOWN)
	unhealthy := reservationWriterPod(t, "scheduler-2", "scheduling-api", "grpc", healthv1.HealthCheckResponse_NOT_SERVING)
	peer := reservationWriterPod(t, "api-3", "api", "grpc-internal", healthv1.HealthCheckResponse_SERVING)
	failed := old.DeepCopy()
	failed.Status = corev1.PodStatus{Phase: corev1.PodFailed}
	succeeded := unhealthy.DeepCopy()
	succeeded.Status = corev1.PodStatus{Phase: corev1.PodSucceeded}
	pending := peer.DeepCopy()
	pending.Status = corev1.PodStatus{Phase: corev1.PodPending}
	unknown := peer.DeepCopy()
	unknown.Status = corev1.PodStatus{Phase: corev1.PodUnknown}
	dashboard := pending.DeepCopy()
	dashboard.Labels["app.kubernetes.io/name"] = "dashboard"
	unlabelled := old.DeepCopy()
	unlabelled.Labels = nil
	draining := peer.DeepCopy()
	draining.DeletionTimestamp = new(metav1.Now())
	unready := peer.DeepCopy()
	unready.Status.Conditions[0].Status = corev1.ConditionFalse
	renamed := peer.DeepCopy()
	renamed.Spec.Containers[0].Name = "renamed"
	restarted := scheduler.DeepCopy()
	restarted.Status.ContainerStatuses[0].ContainerID = "containerd://restarted"
	replaced := scheduler.DeepCopy()
	replaced.UID = "replacement"
	writers := []corev1.Pod{*self, *scheduler}
	address := func(p *corev1.Pod) string {
		return net.JoinHostPort(p.Status.PodIP, strconv.Itoa(int(p.Spec.Containers[0].Ports[0].ContainerPort)))
	}
	endpoints := sets.New(address(scheduler))
	pair := endpoints.Clone().Insert(address(unhealthy))

	for _, tc := range []struct {
		name          string
		first, second []corev1.Pod
		dns           sets.Set[string]
		wantOK        bool
	}{
		{"API only", []corev1.Pod{*self, *peer}, nil, nil, true},
		{"old API only", []corev1.Pod{*self, *old}, nil, nil, false},
		{"unconfigured scheduler present", writers, nil, nil, false},
		{"configured scheduler missing", []corev1.Pod{*self}, nil, sets.New[string](), false},
		{"unrelated api container", []corev1.Pod{*self, *scheduler, *dashboard}, writers, endpoints, true},
		{"unlabelled api container", []corev1.Pod{*self, *scheduler, *unlabelled}, nil, endpoints, false},
		{"compatible", writers, []corev1.Pod{*scheduler, *self}, endpoints, true},
		{"failed API", []corev1.Pod{*self, *scheduler, *failed}, writers, endpoints, true},
		{"succeeded scheduler", writers, []corev1.Pod{*self, *scheduler, *succeeded}, endpoints, true},
		{"only terminal scheduler", []corev1.Pod{*self, *succeeded}, nil, endpoints, false},
		{"pending", []corev1.Pod{*self, *scheduler, *pending}, nil, endpoints, false},
		{"unknown", []corev1.Pod{*self, *scheduler, *unknown}, nil, endpoints, false},
		{"empty DNS", writers, nil, nil, false},
		{"extra scheduler address", writers, nil, pair, false},
		{"wrong port", writers, nil, sets.New(address(self)), false},
		{"missing scheduler", []corev1.Pod{*self}, nil, endpoints, false},
		{"missing self", []corev1.Pod{*peer, *scheduler}, nil, endpoints, false},
		{"legacy replica", []corev1.Pod{*self, *scheduler, *old}, nil, endpoints, false},
		{"not serving", []corev1.Pod{*self, *scheduler, *unhealthy}, nil, pair, false},
		{"terminating", []corev1.Pod{*self, *scheduler, *draining}, nil, endpoints, false},
		{"unready", []corev1.Pod{*self, *scheduler, *unready}, nil, endpoints, false},
		{"missing writer container", []corev1.Pod{*self, *scheduler, *renamed}, nil, endpoints, false},
		{"list failed", nil, nil, endpoints, false},
		{"legacy replica joined", writers, []corev1.Pod{*self, *scheduler, *old}, endpoints, false},
		{"container restarted", writers, []corev1.Pod{*self, *restarted}, endpoints, false},
		{"pod replaced", writers, []corev1.Pod{*self, *replaced}, endpoints, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			client := fake.NewSimpleClientset()
			pods := tc.first
			client.PrependReactor("list", "pods", func(k8stesting.Action) (bool, runtime.Object, error) {
				if pods == nil {
					return true, nil, errors.New("list failed")
				}
				list := &corev1.PodList{Items: pods}
				if tc.second != nil {
					pods = tc.second
				}

				return true, list.DeepCopy(), nil
			})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			err := checkReservationWriters(ctx, client.CoreV1().Pods("test"), self.Name, tc.dns)
			if tc.wantOK {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}
