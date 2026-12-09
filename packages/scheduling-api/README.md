# scheduling-api

gRPC service for scheduling. It serves the start reservation service
`e2b.scheduling.reservation.v1.ReservationService` and the sandbox state service
`e2b.scheduling.state.v1.StateService` on the Redis data of the API: it connects to
the same Redis and reads and writes the same keys. It also serves the node service
`e2b.scheduling.node.v1.NodeService`. The API's sandbox store
calls it when the `sandbox-state-scheduling-api` flag is on, which it is not by
default.

The Go client is `packages/shared/pkg/sandboxstore/remote`. It implements the
sandbox store interfaces `Storage` and `ReservationStorage` over a gRPC
connection to this service, with the same results and errors as the Redis
backends.

The generated Go code of the contracts is in
`packages/shared/pkg/grpc/contracts/scheduling/reservation` and
`packages/shared/pkg/grpc/contracts/scheduling/state`.

## Transport

Set `E2B_TLS_CERT_FILE`, `E2B_TLS_KEY_FILE`, and `E2B_TLS_CA_FILE` to the
service certificate chain, private key, and trusted CA bundle. Certificates carry
a SPIFFE URI SAN and the appropriate client/server authentication usage.
Use a separate service identity, not the orchestrator identity.
Set `E2B_TLS_GRPC_ALLOW` to the comma-separated API SPIFFE identities permitted
to call the service. Wildcards are rejected.
`E2B_TLS_GRPC_MODE` defaults to `required`; only `required` and `off` are accepted.
Missing or unreadable certificate files and an empty allow-list fail startup in
required mode. The shared loader reloads certificates every minute.

For an isolated plaintext local run, explicitly set `E2B_TLS_GRPC_MODE=off`.
The shared mTLS listener permits plaintext gRPC health probes in required mode,
but rejects other plaintext calls.

## Methods

The protos describe each method, its fields and its outcomes.

### ReservationService

| Method | Outcomes |
|---|---|
| `Reserve` | `RESERVED`, `ALREADY_PENDING`, `ALREADY_EXISTS`, `LIMIT_EXCEEDED`, `KILLED` |
| `FinishStart` | none |
| `WaitForStart` | `FINISHED` (with the result), `WAITING`, `NO_RESULT` |
| `Release` | none |
| `ClaimKill` | `claimed` with `claim_id`, or not claimed |
| `ReleaseKillClaim` | none |

### StateService

The records of running sandboxes, as the JSON of the store's record.

| Group | Methods |
|---|---|
| Records | `Add`, `Get`, `Remove`, `TeamItems` (stream), `ExpiredItems` (stream), `TeamsWithSandboxCount`, `Reconcile` |
| Updates | `BeginUpdate`, `CommitUpdate`, `AbortUpdate` |
| Holds | `HoldExecution`, `MoveHeldExecution`, `ReleaseHeldExecution`, `RemoveHeldExecution` |
| Transitions | `BeginRemoving`, `FinishTransition`, `RestoreRunning`, `RestoreCheckpointed`, `WaitForTransition` |

The service validates the requests, unary and stream, with the protovalidate
rules of the protos and returns `INVALID_ARGUMENT` with
`buf.validate.Violations` details. A `WaitForStart` or `WaitForTransition`
call waits at most 5 s and then returns `WAITING`.

## Configuration

The `INFRA_REDIS_*` variables name the Redis that holds the sandbox state
today, shared with the API: a temporary dependency until the service has its
own storage.

| Variable | Required | Meaning |
|---|---|---|
| `SCHEDULING_GRPC_ADDRESS` | yes | gRPC listen address, for example `:50051`; mTLS is required by default |
| `INFRA_REDIS_URL` | one of the two | Redis URL (`redis://`, `rediss://` or `host:port`) of a standalone server |
| `INFRA_REDIS_CLUSTER_URL` | one of the two | `host:port` of a cluster; used instead of `INFRA_REDIS_URL` when both are set |
| `INFRA_REDIS_TLS_ENABLED` | no | `true` connects with TLS |
| `INFRA_REDIS_TLS_CA_BASE64` | no | Base64 PEM CA bundle for TLS; needs `INFRA_REDIS_TLS_ENABLED` |
| `INFRA_REDIS_PASSWORD` | no | Redis password; needs TLS |
| `INFRA_REDIS_POOL_SIZE` | no | Connection pool size, default `160` |
| `NODE_ID` | yes | Node ID reported in telemetry |
| `ENVIRONMENT` | no | `local` skips the shutdown drain |
| `DEPLOYMENT_ENVIRONMENT` | no | Deployment environment, for example `staging`, sent to LaunchDarkly with every flag evaluation |
| `LAUNCH_DARKLY_API_KEY` | no | LaunchDarkly SDK key; without it the feature flags use their fallback values and the service makes no LaunchDarkly connection |
| `SERVICE_DISCOVERY_PROVIDER` | no | Turns on node discovery of the local cluster: `kubernetes`, `nomad` or `nomad+kubernetes`; see [Local cluster discovery](#local-cluster-discovery) |
| `NOMAD_ADDRESS` | with `nomad` or `nomad+kubernetes` | Nomad HTTP API address |
| `NOMAD_TOKEN` | no | Nomad ACL token |
| `NOMAD_ORCHESTRATOR_SERVICE_NAMES` | no | Comma-separated Nomad service names of the orchestrators, default `orchestrator` |
| `NOMAD_ORCHESTRATOR_LEGACY_DISCOVERY_ENABLED` | no | Default `true`: also list the ready nodes of the Nomad node pool `default` as orchestrators |
| `K8S_NAMESPACE` | with `kubernetes` or `nomad+kubernetes` | Namespace of the orchestrator and template-manager pods; without `SERVICE_DISCOVERY_PROVIDER` it turns on `kubernetes` |
| `K8S_API_ENDPOINT` | no | Kubernetes API endpoint; empty uses the pod's ServiceAccount |
| `K8S_ORCHESTRATOR_POD_LABEL_SELECTOR` | no | Default `app.kubernetes.io/name=orchestrator` |
| `K8S_TEMPLATE_MANAGER_POD_LABEL_SELECTOR` | no | Default `app.kubernetes.io/name=template-manager` |
| `ORCHESTRATOR_PORT` | no | Node gRPC port, default `5008` |
| `E2B_TLS_ORCHESTRATOR_CLIENT_MODE`, `_EXPECT`, `_SERVER_NAME` | no | Hop to the local cluster's nodes; blank mode is off |
| `CLUSTER_SERVICE_GRPC_ADDRESS` | no | Turns on node discovery of the remote clusters registered in the cluster registry |
| `E2B_TLS_CLUSTER_SERVICE_CLIENT_MODE`, `_EXPECT`, `_SERVER_NAME` | no | Hop to the cluster registry; blank mode is on, off only for a loopback address or `ENVIRONMENT=local` |

Startup waits at most 5 s for LaunchDarkly. If LaunchDarkly has not answered
by then, the service starts on the flag fallback values and follows the flags
when the connection is made. A rejected SDK key stops the startup.

Set the Redis variables to the values of the API, so that both use the same
Redis data.

Telemetry uses the shared OpenTelemetry client and its standard environment.
The service does not log request or response payloads.

The shared gRPC server metrics count calls by status code.

### Local cluster discovery

The local cluster's nodes are discovered as in the API, with the same code
(`packages/shared/pkg/servicediscovery/planes`) and the same variables. Copy
the API's values. The defaults are the API's, except that `NOMAD_ADDRESS` has
none.

| Provider | Orchestrators | Template managers |
|---|---|---|
| `kubernetes` | Pods in `K8S_NAMESPACE` that match `K8S_ORCHESTRATOR_POD_LABEL_SELECTOR` | Pods that match `K8S_TEMPLATE_MANAGER_POD_LABEL_SELECTOR` |
| `nomad` | Registrations of the `NOMAD_ORCHESTRATOR_SERVICE_NAMES` services, plus the legacy node listing | Running `template-manager` allocations |
| `nomad+kubernetes` | Both; Nomad wins when both report one instance | Both; Nomad wins |

The local cluster lists both sets as one; an instance in both sets, for
example a pod that matches both selectors, is listed once. Each node reports
its roles itself. Unlike the API, an unset provider does not default to
`nomad`: discovery is off unless `K8S_NAMESPACE` is set. The `local` provider
is not supported. A missing `NOMAD_ADDRESS` or `K8S_NAMESPACE` fails startup.
The nodes are dialed with the `E2B_TLS_ORCHESTRATOR_*` hop; set its mode as
the API's orchestrator hop, blank for plaintext.

## Startup, health and shutdown

On start, the service connects to Redis and pings it. The shared Redis client
retries the first ping for up to 5 minutes. If the Redis connection, the TLS
configuration or the listener fails on start, the service closes what it
opened and exits with an error.

The standard gRPC health service then reports `SERVING` for `""`,
`e2b.scheduling.reservation.v1.ReservationService`,
`e2b.scheduling.state.v1.StateService` and
`e2b.scheduling.node.v1.NodeService`.
On `SIGTERM` or `SIGINT` all health statuses change to `NOT_SERVING` and node
discovery starts to stop. The listener keeps serving for 10 s, then stops
gracefully within 10 s. Then the service stops the sandbox store, waits for
node discovery to stop and closes the Redis client.

With node discovery off, `NodeService` calls return `UNAVAILABLE`. An invalid discovery
configuration fails startup; an unreachable cluster registry or node is only
logged. Every 15 s the service logs `Cluster nodes changed` for each cluster
whose node count, counts by status and role, or number of nodes that are not
healthy changed, and `Cluster removed` for a cluster that is gone.

As in the API, the sandbox store runs in the background: it sends and receives
the Redis notifications that wake `WaitForStart` and `WaitForTransition` calls
and the waits for a record's lock, and it repairs the
sandbox store indexes every few minutes.

Every unary request has a default 70 s server deadline and respects an
earlier caller deadline: a state call can wait up to one minute for a record's
lock. Streams have no server deadline. A message, request or response, can be
at most 32 MiB.

## Tests

The tests of `internal/reservation`, `internal/state`, `internal/server` and
`.` need a Redis server, named by `REDIS_TEST_DATABASE_URL`. Each test's
client namespaces its keys and removes them when the test ends.

```bash
docker run -d --rm --name e2b-test-redis -p 56379:6379 redis:8-alpine --save "" --appendonly no
export REDIS_TEST_DATABASE_URL="redis://localhost:56379/0"
make test
```

`go test -short` skips the Redis tests.

| Package | Covers |
|---|---|
| `internal/config` | Configuration parsing, the local cluster discovery settings and TLS settings validation |
| `internal/reservation` | Reservation gRPC handlers: outcomes, validation and errors, against Redis and a fake store |
| `internal/state` | Sandbox state gRPC handlers: record fidelity, outcomes, validation and errors, against Redis and a fake store |
| `internal/server` | The production gRPC server with fake stores: unary and stream request validation, panic recovery, the request deadline, the `WaitForStart` and `WaitForTransition` bounds, the message limit; mTLS: trusted and wrong caller identities, untrusted certificates, wrong server identity, plaintext; the client's deadlines and message limit against the server's, and a record above 4 MiB through Redis |
| `.` | Startup with Redis, health, a start, a record and a kill through the listener, shutdown, listener in use; node discovery off, its configuration errors, the local cluster's discovery for each provider and the node change log |

## Commands

```bash
make build      # bin/scheduling-api
make test       # go test -race ./...; needs REDIS_TEST_DATABASE_URL
make run-local  # build and listen on :50051; needs INFRA_REDIS_URL, and the E2B_TLS_* files or E2B_TLS_GRPC_MODE=off
make image      # local image, built from the packages directory
```
