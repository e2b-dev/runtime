package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthv1 "google.golang.org/grpc/health/grpc_health_v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/util/wait"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"

	"github.com/e2b-dev/infra/packages/shared/pkg/logger"
	"github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/sandboxtypes"
	redisbackend "github.com/e2b-dev/infra/packages/shared/pkg/sandboxstore/storage/redis"
	"github.com/e2b-dev/infra/packages/shared/pkg/servicediscovery/kube"
)

func localSchedulerTarget(namespace, target string) (string, string, error) {
	endpoint, dns := strings.CutPrefix(target, "dns:///")
	host, port, err := net.SplitHostPort(endpoint)
	name, suffix, qualified := strings.Cut(host, ".")
	domain, full := strings.CutPrefix(suffix, namespace+".svc.")
	local := !qualified || suffix == namespace || suffix == namespace+".svc" ||
		(full && len(validation.IsDNS1123Subdomain(strings.TrimSuffix(domain, "."))) == 0)
	if !dns || err != nil || port == "" || namespace == "" || !local || len(validation.IsDNS1123Label(name)) != 0 {
		return "", "", errors.New("scheduler target must be a local Kubernetes service")
	}

	return host, port, nil
}

func reservationOwnershipEnabled(ctx context.Context, client redis.Cmdable) (bool, error) {
	value, err := client.Get(ctx, redisbackend.ReservationOwnershipKey).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if value != "1" {
		return false, errors.New("invalid reservation ownership marker")
	}

	return true, nil
}

func persistReservationOwnership(ctx context.Context, client redis.Cmdable) (bool, error) {
	won, err := client.SetNX(ctx, redisbackend.ReservationOwnershipKey, "1", 0).Result()
	if err != nil || won {
		return won, err
	}

	// Another replica may have completed the upgrade during our checks.
	return reservationOwnershipEnabled(ctx, client)
}

func waitForReservationWriters(ctx context.Context, client redis.Cmdable, namespace, podName, target string) error {
	host, port, targetErr := localSchedulerTarget(namespace, target)
	automatic := namespace != "" && podName != "" && (target == "" || targetErr == nil)
	if !automatic {
		logger.L().Warn(ctx, "Cannot verify local reservation writers, waiting for the store ownership marker")
	}

	var pods typedcorev1.PodInterface
	check := func(ctx context.Context) error {
		if pods == nil {
			k8s, err := kube.NewClient(ctx, "")
			if err != nil {
				return err
			}
			pods = k8s.CoreV1().Pods(namespace)
		}

		if target == "" {
			return checkReservationWriters(ctx, pods, podName, nil)
		}

		// A local service name alone cannot prove which pods receive RPCs.
		ips, err := net.DefaultResolver.LookupHost(ctx, host)
		if err != nil {
			return err
		}
		endpoints := sets.New[string]()
		for _, ip := range ips {
			endpoints.Insert(net.JoinHostPort(ip, port))
		}

		return checkReservationWriters(ctx, pods, podName, endpoints)
	}

	return pollReservationOwnership(ctx, client, automatic, check)
}

func pollReservationOwnership(ctx context.Context, client redis.Cmdable, automatic bool, check func(context.Context) error) error {
	// Back off discovery without delaying a marker written by another replica.
	const interval = 5 * time.Second
	backoff := wait.Backoff{Duration: interval, Factor: 2, Steps: 3, Cap: 30 * time.Second}
	var nextProbe time.Time
	nextWarning := time.Now().Add(time.Minute)

	return wait.PollUntilContextCancel(ctx, interval, true, func(ctx context.Context) (bool, error) {
		ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		now := time.Now()
		enabled, err := reservationOwnershipEnabled(ctx, client)
		if err == nil && !enabled && automatic && !now.Before(nextProbe) {
			if err = check(ctx); err == nil {
				enabled, err = persistReservationOwnership(ctx, client)
			} else {
				nextProbe = now.Add(backoff.Step())
			}
		}
		if err != nil {
			if time.Now().After(nextWarning) && !errors.Is(ctx.Err(), context.Canceled) {
				logger.L().Warn(ctx, "Waiting for reservation writers to support execution IDs", zap.Error(err))
				nextWarning = time.Now().Add(time.Minute)
			}

			return false, nil
		}

		return enabled && ctx.Err() == nil, nil
	})
}

func checkReservationWriters(ctx context.Context, pods typedcorev1.PodInterface, podName string, endpoints sets.Set[string]) error {
	before, err := reservationWriters(ctx, pods, podName, endpoints)
	if err != nil {
		return err
	}

	for name, writer := range before {
		if err := checkReservationHealth(ctx, writer.address); err != nil {
			return fmt.Errorf("check writer %s: %w", name, err)
		}
	}

	// A replacement pod or restarted container has not answered the probe.
	after, err := reservationWriters(ctx, pods, podName, endpoints)
	if err != nil {
		return err
	}
	if !maps.Equal(before, after) {
		return errors.New("reservation writers changed during the health checks")
	}

	return nil
}

type reservationWriter struct {
	uid         types.UID
	containerID string
	address     string
}

func reservationWriters(ctx context.Context, pods typedcorev1.PodInterface, podName string, endpoints sets.Set[string]) (map[string]reservationWriter, error) {
	list, err := pods.List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	if list.Continue != "" {
		return nil, errors.New("incomplete reservation writer list")
	}

	writers := make(map[string]reservationWriter)
	var self bool
	schedulers := sets.New[string]()
	for i := range list.Items {
		p := &list.Items[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		app := p.Labels["app.kubernetes.io/name"]
		// A label selector would hide unlabelled legacy writers from the upgrade check.
		if app != "" && app != "api" && app != "scheduling-api" {
			continue
		}
		for _, container := range p.Spec.Containers {
			var portName string
			switch container.Name {
			case "api":
				portName = "grpc-internal"
				self = self || p.Name == podName
			case "scheduling-api":
				portName = "grpc"
			default:
				continue
			}

			// A draining pod can still write after it leaves the service endpoints.
			if !kube.IsReadyPod(p) || p.UID == "" || p.Status.PodIP == "" {
				return nil, fmt.Errorf("writer %s is not ready", p.Name)
			}
			status := slices.IndexFunc(p.Status.ContainerStatuses, func(s corev1.ContainerStatus) bool {
				return s.Name == container.Name && s.Ready && s.State.Running != nil && s.ContainerID != ""
			})
			port := slices.IndexFunc(container.Ports, func(port corev1.ContainerPort) bool { return port.Name == portName })
			if status < 0 || port < 0 || app != container.Name {
				return nil, fmt.Errorf("cannot identify writer %s", p.Name)
			}

			address := net.JoinHostPort(p.Status.PodIP, strconv.Itoa(int(container.Ports[port].ContainerPort)))
			if app == "scheduling-api" {
				schedulers.Insert(address)
			}
			writers[p.Name] = reservationWriter{
				uid:         p.UID,
				containerID: p.Status.ContainerStatuses[status].ContainerID,
				address:     address,
			}
		}
		if _, ok := writers[p.Name]; !ok && (app == "api" || app == "scheduling-api") {
			return nil, fmt.Errorf("missing writer container in %s", p.Name)
		}
	}
	if !self || (endpoints != nil && endpoints.Len() == 0) {
		return nil, errors.New("missing API pod or scheduling service")
	}

	if !schedulers.Equal(endpoints) {
		return nil, errors.New("scheduler DNS does not match local writer pods")
	}

	return writers, nil
}

func checkReservationHealth(ctx context.Context, address string) error {
	// A load balancer could route every probe to the same upgraded replica.
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithNoProxy(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	resp, err := healthv1.NewHealthClient(conn).Check(ctx, &healthv1.HealthCheckRequest{Service: sandboxtypes.ReservationOwnershipHealthService})
	if err != nil {
		return err
	}
	if resp.GetStatus() != healthv1.HealthCheckResponse_SERVING {
		return fmt.Errorf("reservation ownership health is %s", resp.GetStatus())
	}

	return nil
}
