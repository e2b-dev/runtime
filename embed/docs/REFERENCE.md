# E2B Embed reference

The [hub README](../README.md) says what E2B Embed is and how to run it.
This page holds the rest: what runs where and on which ports, logs and
telemetry, the secrets, how images and pins are released, building templates,
and the developer tooling. The 5 guides cover what differs on Compose,
Terraform and Kubernetes.

## What runs where

The 4 stores run in containers on a bridge network with their ports on
`127.0.0.1`. api, client-proxy, the dashboard and the released orchestrator
run on the machine's own network, and so does the opt-in
collector ([Observability](#observability)). The orchestrator is a host
process, launched through `nsenter` by a privileged container, the same
pattern E2B's own Kubernetes deployment uses. Its launcher ends every sandbox
when it stops.

8 one-shots run before the stack is usable, in this order:

- `preflight` fails fast with a `FIX:` line when the machine is unsuitable.
- `api-secrets` generates the api's admin token and sandbox-token hash seed.
  It needs only the volume, so it finishes first.
- `host-setup` prepares the machine on every start.
- `fetch-artifacts` downloads and verifies the 5 Firecracker binaries.
- `db-migrator` and `clickhouse-migrator` bring the 2 databases to the schema
  their pinned images expect.
- `seed` writes the default team and generates this install's API key.
- `base-template` builds the default template through the API.

Kubernetes runs 7 of them: there the api's 2 secrets come from a Secret
instead. `ready` is the marker that everything above worked. It is a
long-running container, not a one-shot, and its readiness is the whole
stack's. Its loop also runs the [usage report](#usage-report) script, which
sends a report when one is due.

The dashboard starts once api is healthy.

### Ports on the host network

12 ports listen on every interface of the machine. The SDK needs 3000 and
3002; a browser needs 3001 for the dashboard. The other 9 must not be
reachable on any address the machine holds: give it no public address of its
own, or firewall those 9 ports for that address as well, not only at the
network edge.

| Port | Service | Reachable from | Purpose |
|------|---------|----------------|---------|
| 3000 | api | trusted clients | the REST API the SDK calls |
| 3001 | dashboard | trusted clients | the web dashboard, for a browser |
| 3002 | client-proxy | trusted clients | sandbox traffic (header routing) |
| 3003 | client-proxy | the machine only | health |
| 5007 | orchestrator | the machine only | the orchestrator's proxy into sandboxes, behind 3002 |
| 5008 | orchestrator | the machine only | **unauthenticated** gRPC control API |
| 5009 | api | the machine only | internal gRPC |
| 5010 | orchestrator | the machine only | sandbox egress: hyperloop proxy |
| 5016 | orchestrator | the machine only | sandbox egress: TCP firewall proxy (HTTP) |
| 5017 | orchestrator | the machine only | sandbox egress: TCP firewall proxy (TLS) |
| 5018 | orchestrator | the machine only | sandbox egress: TCP firewall proxy (other) |
| 5109 | api | the machine only | edge gRPC |

Port 5008 is the one to guard most. It creates and kills sandboxes and starts
template builds; nothing authenticates it, the api dials it directly as
`LOCAL_ORCHESTRATOR_ADDRESS`, and anyone who reaches it has the whole
orchestrator. The 4 egress-proxy ports (5010 and 5016 to 5018) take the
sandbox traffic the orchestrator redirects inside each sandbox's network
namespace. They expect no client from outside the machine and have no
authentication of their own.

### Ports on loopback

Everything outside the table above stays on loopback. Postgres is on
5432, Redis on 6379, ClickHouse on 8123 and 9000. On Kubernetes ClickHouse
also listens on 9004, 9005 and 9009, its MySQL and PostgreSQL wire protocols
and its interserver port, since the pod shares the node's network. Vector's
log listener is on 30006 (20006 on Kubernetes, for the reason that guide
gives) and its API on 44313, on Kubernetes only. The 2 pprof endpoints are
6060 for api and 6061 for the orchestrator. The built-in collector, when it
runs, listens on 4317 and 13133 ([Observability](#observability)).
`sudo ss -ltnp` on the machine confirms the split: the 12 ports in the table
above show a `*:` address, everything here shows `127.0.0.1:`.

## Observability

What the stack keeps about itself, out of the box and with 1 setting.

### Logs

Sandbox and template-build logs live in ClickHouse. The orchestrator and the
api ship their lines to Vector: envd's output from inside the VM, the
orchestrator's per-sandbox events, the template-manager's build output and
the api's own. Vector turns each into a row of the `sandbox_logs` table. The
api reads that table for the SDK's `getLogs` and `e2b template build`, and
the dashboard shows the same logs through it. `LOGS_READ_CONFIG=true` sets
the api's `logs-read-config` flag, since there is no LaunchDarkly here to set
it. Retention is the table's 7 days. There is no Loki in this stack, and the
api needs no `LOKI_URL`.

`PAUSE_REFUSAL_RESTORE=true` sets the api's `pause-refusal-restore` flag the
same way, in an api release that reads it: a pause the node refuses — it is
still persisting the sandbox's parent — keeps the sandbox running and
answers 503 to retry, instead of killing it.

The orchestrator's node limits work the same way: `MAX_SANDBOXES_PER_NODE`
and `MAX_STARTING_INSTANCES_PER_NODE` set its `max-sandboxes-per-node` and
`max-starting-instances-per-node` flags, 200 sandboxes on the node and 3
starting at once when unset, and `NETWORK_REUSED_SLOTS_POOL_SIZE` sets how
many network slots returned by ended sandboxes its pool keeps, 100 when
unset. Compose takes the three from `.env`, where an unset pool size follows
the sandbox limit, and Kubernetes from the `e2b-settings` ConfigMap, where it
does not. The orchestrator logs the three in effect once at start, in a line
that says `node limits`. The Compose guide's
[Limits](../compose/README.md#limits) says what each bounds.

Every service also writes its own log to stdout, which is what
`docker compose logs <service>` and `kubectl -n e2b logs e2b-0 -c <container>`
print. None of this needs a collector.

### The collector setting

api, the orchestrator and client-proxy carry the platform's OpenTelemetry
instrumentation, and 1 setting points it at a collector:
`E2B_OTEL_COLLECTOR_GRPC_ENDPOINT` in [`compose/.env`](../compose/.env), a
`host:port` the 3 services reach over OTLP/gRPC without TLS. It ships
commented, and empty or absent the 3 services export nothing, which is how
the stack runs by default.
Set, each of the 3 sends its metrics every 15 seconds, its traces
and its logs there. api and the orchestrator also export the `e2b.*` product
metrics on their own: a team's running and created sandboxes, and each
sandbox's CPU, memory and disk. With no endpoint those exporters time out and
log `failed to upload metrics: exporter export timeout`; that line stops once
the endpoint names a collector that answers. The
[usage report](#usage-report) does not go through this setting.

### The built-in collector

`COMPOSE_PROFILES=otel`, the line under the endpoint in `.env` and also
shipped commented, starts `otel-collector`: the OpenTelemetry Collector contrib
image, on the machine's network, pinned inline in
[`compose/compose.yaml`](../compose/compose.yaml) like the stores. It receives
on `127.0.0.1:4317`, so the endpoint that goes with it is that address, and
uncommenting both lines is the whole switch. Its config is
[`compose/config/otel/otel-collector.yaml`](../compose/config/otel/otel-collector.yaml),
inlined into the compose file as `otel-collector-config`.

It keeps the `e2b.*` metrics and writes them into the stack's own ClickHouse,
into `metrics_gauge` and `metrics_sum`. The `clickhouse-migrator` creates
both, as routing tables that store nothing themselves: their materialized
views fill `sandbox_metrics_gauge` (kept 7 days) and `team_metrics_gauge` and
`team_metrics_sum` (kept 90), so those 3 are the ones to query. It drops
every other metric, accepts traces and logs and discards them, and its health
check answers `curl -s 127.0.0.1:13133` on the machine. The image has no
shell, so Compose runs it without a healthcheck, and no service depends on
it, `ready` included, so the rest of the stack starts whether it runs or not.

It is not an observability stack. Nothing here stores or shows traces, logs
or the services' own metrics. To keep traces and logs, forward them: the
config sends them to a `nop` exporter and carries a commented `otlp/upstream`
one. In your copy of `compose.yaml`, uncomment `otlp/upstream`, set its
endpoint, name it in place of `nop` in the traces and logs pipelines, and run
`docker compose up -d --force-recreate otel-collector`, since Compose does not
recreate a container for a changed inline config on its own. On Kubernetes,
make the same edit in `kubernetes/config/otel-collector.yaml`, or in an
overlay's copy for the URL install (the
[Kubernetes guide](../kubernetes/README.md#telemetry) has the overlay), and
run `kubectl apply -k` again. The services' own metrics stop at the filter.
To keep those too, send everything to a collector of your own instead: leave
the profile off and put that collector's address in the endpoint. It then
gets the `e2b.*` metrics as well, and this ClickHouse none.

### What reads the metrics

The api serves the 3 tables above: `GET /teams/{teamID}/metrics` and
`/teams/{teamID}/metrics/max` for a team's concurrent sandboxes and start
rate, and `GET /sandboxes/metrics` and `/sandboxes/{sandboxID}/metrics` for a
sandbox's CPU, memory and disk, which the SDK's `getMetrics` (`get_metrics` in
Python) reads. The dashboard's monitoring charts, a team's concurrent
sandboxes and start rate and a sandbox's resource usage, are drawn from the
same endpoints, so they stay empty until the built-in collector runs, or a
collector of your own writes those metrics into this ClickHouse. Sandbox and
build logs do not depend on it: they reach ClickHouse through Vector.

### Ports, Kubernetes and Terraform

4317 and 13133 bind `127.0.0.1` only, so they are not among the 12 ports in
[the host-network table](#ports-on-the-host-network), and no firewall needs
to change for them.

Kubernetes carries the same setting as the `OTEL_COLLECTOR_GRPC_ENDPOINT`
literal of the `e2b-settings` ConfigMap, and the built-in collector as one
commented patch line in the kustomization; the
[Kubernetes guide](../kubernetes/README.md#telemetry) has both, and where the
collector sits in the pod. Terraform has the `otel_collector_grpc_endpoint` and
`otel_collector` variables, which the startup script writes into the
instance's `.env`; the [GCP](../terraform/gcp/README.md#variables),
[AWS](../terraform/aws/README.md#variables) and
[Azure](../terraform/azure/README.md#variables) guides list them.

### Usage report

From the release that adds the usage report, an install sends E2B one small report a day: usage counts, the machine's size and the versions it runs. It names no person, team or sandbox, and carries none of your code, data or logs.

**Who sends.** Every install of E2B's own package whose operator has not turned the report off: a new install, and an install upgraded to the release that adds the report, from its first start with that release. An upgraded install reports no day that began before that start, so its numbers begin with the next UTC day. An install packaged under another distribution name sends nothing until it is turned on. Wiping the install's data forgets the choice, and so does replacing a Terraform instance, which starts from an empty disk.

**When.** The first report leaves no sooner than one hour after the report is turned on, then one leaves a day. Each is one `POST` to `https://telemetry.e2b.dev/v1/events`: one attempt, 10 seconds at most, never retried. A host that cannot reach it works as before. The log of the `ready` container (`docker compose logs ready`, or `kubectl -n e2b logs e2b-0 -c ready`) shows a notice at every start and each report as sent.

**What is sent.** One JSON document. Four fields say what kind of message it is: `specversion`, `type`, `source` and `id`, a random ID made for each report. The rest is under `data`, and every field of it is listed here:

| Field | Example | Meaning |
|-------|---------|---------|
| `schema` | `1` | revision of this list |
| `install_id` | `9f1c…e604` | random, made once per install, replaced by a data wipe (on Terraform it is kept in state and survives a new machine) |
| `embed.build` | `v0.30.202611111922-12a3f24bd8a` | the Embed build, from the tools image pin |
| `embed.api` | `v0.30.202611111044-03a184d424b` | the API build, from its pin |
| `embed.shape` | `compose` | `compose`, `kubernetes` or `terraform` |
| `embed.distribution` | `e2b` | who packaged the install |
| `embed.org_domain` | `example.com` | only when you set it |
| `machine.arch` | `amd64` | `amd64`, `arm64` or `other` |
| `machine.cores` | `33-64` | a size band, never the count |
| `machine.memory_gib` | `257-512` | a size band, never the amount |
| `machine.hugepages_gib` | `400` | size of the hugepage pool |
| `machine.cloud` | `aws` | `aws`, `gcp`, `azure`, `other` or `unknown` |
| `limits.max_sandboxes` | `200` | the node's sandbox limit, only when set |
| `days[].day` | `2026-12-02` | the UTC day the numbers are for |
| `days[].partial` | `false` | `true` while the day is not over |
| `days[].creates` | `412` | sandboxes created |
| `days[].resumes` | `37` | sandboxes resumed, each resume counted |
| `days[].peak_running` | `96` | most sandboxes running at once |
| `days[].teams` | `3` | teams with a sandbox running, a count |
| `days[].vcpu_hours` | `1830.5` | vCPU-hours allocated to running sandboxes, not used |
| `days[].memory_gib_hours` | `3661` | memory GiB-hours allocated, not used |

The numbers are what the machine's own ClickHouse holds for the day. A day on which ClickHouse was down or its disk full reads low or as zeros. Creates and resumes come from sandbox events, kept 7 days by default, so a day sent later than a shortened retention counts fewer.

The request also carries the script's version in its `User-Agent` header, and in its `Authorization` header a random secret that the install made together with its ID.

E2B also sees the public IP address a report comes from, as with any request. It stores that address with the install ID for 90 days, apart from the usage numbers.

#### Turning it off

One command turns it off in place, with no restart. `on` in place of `off` turns it back on. While `E2B_USAGE_REPORT=off` or `usage_report = false` is set, that lasts only until the `ready` container next starts.

- Compose: `docker compose exec ready bash /opt/e2b/scripts/usage-report.sh off`
- Kubernetes: `kubectl -n e2b exec e2b-0 -c ready -- bash /opt/e2b/scripts/usage-report.sh off`
- Terraform: the Compose command, on the instance in `/opt/e2b`. It lasts until the instance is next replaced, which the cloud also does on its own after a failed health check. For an off that lasts set `usage_report = false`. On GCP, also replace the instance as the module's guide says under Upgrading: until then, a recreate by the cloud boots the earlier settings.

An off holds for as long as the install's data. The settings below keep an install off after its data is wiped.

#### Settings

| Setting | Compose | Kubernetes | Terraform | What it does |
|---------|---------|------------|-----------|--------------|
| `E2B_USAGE_REPORT` | `.env`, shipped as the commented line `#E2B_USAGE_REPORT=off` | the literal of `e2b-settings`, shipped empty | the `usage_report` input: `true` writes `on`, `false` writes `off` | acted on each time the `ready` container starts. Empty leaves a recorded choice alone, and with none recorded an install under the distribution `e2b` reports, a new one and an upgraded one alike. `on` matters only while no choice is recorded: it then turns the report on under any distribution name. Any other value, such as `off`, records off at every start. Set to `off` before an install's first start with the report, it keeps a new install and an upgraded one off |
| `E2B_USAGE_SHAPE` | `compose`, the default in `compose.yaml` | `kubernetes`, fixed in the manifest | `terraform`, written by the module | `embed.shape` in the report. Each shape sets it for you |
| `E2B_USAGE_DISTRIBUTION` | `.env`, shipped commented; unset, it is `e2b` | the literal of `e2b-settings`, shipped as `e2b` | no input: the shipped `.env` applies, as on Compose | `embed.distribution`, who packaged the install. Under any name but `e2b` a new install starts off, unless `E2B_USAGE_REPORT=on` is set before its first start |
| `E2B_USAGE_ORG_DOMAIN` | `.env`, shipped commented | the literal of `e2b-settings`, shipped empty | the `usage_report_org_domain` input | your domain, sent as `embed.org_domain`. Empty, the report carries none |

A changed setting reaches `ready` when its container is created again: `docker compose up -d --wait` on Compose, another `kubectl apply -k` on Kubernetes, which rolls the pod and ends its sandboxes, and on Terraform the instance replacement under Upgrading in its guide.

## Secrets

The team API key is per install. The seed generates it on the first start and
keeps it beside the databases, so an install never has a key without its
database or a database without its key. Every install prints it with the SDK
URLs and the dashboard URL. Each guide's Secrets section says where its copy
lives and how to pin or rotate it. A rotation revokes the old key, which keeps
working for up to 5 minutes: the api caches team lookups in Redis for that
long.

The dashboard takes that same key in its key form and keeps it in an httpOnly
browser cookie for a year; sign-out clears it, and rotating the key signs
every browser out. Embed serves the dashboard over plain http, so the cookie
is not marked Secure (`DASHBOARD_COOKIE_SECURE=false`); a browser on a
plain-http address would otherwise drop it and the key form would loop.

`ADMIN_TOKEN` and `SANDBOX_ACCESS_TOKEN_HASH_SEED` are the api's own 2, and
every install generates them too. Compose writes them on the first
start into the volume that holds the team key (`/run/e2b/api.env` in
`seed-state`). Terraform writes generated ones into the instance's `.env` at
first boot. Kubernetes reads the Secret the install creates. On Compose,
setting either one in `.env` pins it and leaves the other generated; each
guide's Secrets section says how to rotate what it holds.

Both are worth guarding. The admin token is admin over the seeded team on
port 3000 without the team API key, including minting and revoking API keys;
the team's id is a public constant. The hash seed makes the traffic and envd
tokens of `secure` sandboxes computable from a sandbox ID by anyone who
reaches 3002.

## Images and pins

[`compose/.env`](../compose/.env) is the source of truth for every E2B
version the stack uses: the 4 released E2B service images (api, db-migrator,
client-proxy, clickhouse-migrator), the dashboard image, the 3
stack images Embed builds itself, and the 5 Firecracker binaries. The 4 store
images and the built-in collector's are pinned inline in
[`compose/compose.yaml`](../compose/compose.yaml) and repeated in the
StatefulSet and its collector patch. The stack images carry everything that
is not a released E2B service: the host scripts, the SDK scripts and the
database seeder. Terraform ships the `.env` to the instance, and Kubernetes
repeats its pins in
[`kubernetes/kustomization.yaml`](../kubernetes/kustomization.yaml).
The 3 stack images live in the `embed` repository of the `e2b-artifacts`
registry.

Embed is released at the platform version once that release is tagged.
That release moves every platform pin in both files to it: api, db-migrator,
client-proxy, clickhouse-migrator, the orchestrator and the 3 stack images,
the lines carrying a release marker. A checkout at a release therefore names one version everywhere and pulls exactly what that release
published; see [RELEASING.md](../../docs/RELEASING.md). envd has its own
release line, and the kernel, Firecracker and BusyBox are not released here,
so those 4 are pinned by hand. A bump adds the binary's checksum to
[`compose/scripts/fetch-artifacts.sh`](../compose/scripts/fetch-artifacts.sh)
first. The orchestrator needs no row: each release writes a `.sha256` beside
the binary it publishes, and `fetch-artifacts` verifies against it. The
dashboard image is released from its own repository
(github.com/e2b-dev/dashboard, tags `vX.Y.Z`) and is pinned by hand too; its
line carries no release marker. All of it is public and pulled anonymously;
the stores and the collector come from Docker Hub.

The 9 pinned images are published for both architectures; `fetch-artifacts`
verifies the arm64 orchestrator and envd against the `.sha256` their release
writes beside the object; a pin with no such
object stops with a `FIX:` line naming it.

To pin an install, pin the commit. The Compose files come from raw URLs, so
put the commit in place of `main` in their path. The Terraform `source` and
the `kubectl apply -k` URL are git URLs and take `?ref=<commit>`. The `main`
URLs the guides use give the newest.

![Layer map: source files, build definitions, images, services](layer-map.svg)

Top to bottom: the source files, the Dockerfiles that copy them, the images
(3 built here, 9 pulled ready-made) and the compose services. Arrows in the
last band are `depends_on` gates, in start order. The stripe on each service
says which image it runs. 3 things the picture leaves out: the ClickHouse,
Vector and collector configs are inlined into
[`compose/compose.yaml`](../compose/compose.yaml) rather than shipped in an
image; the 5 Firecracker artifacts never enter an image at all, since
`fetch-artifacts` writes them onto the machine and the orchestrator reads them
there; and the opt-in `otel-collector` service, a 10th image pulled
ready-made, is not drawn.

## Beyond the first sandbox

`Template.build` builds your own template through the same API, whichever way
you run the stack:

```python
from e2b import Template, Sandbox
tpl = Template().from_python_image("3.12").run_cmd("pip install requests")
Template.build(tpl, alias="py-requests", cpu_count=2, memory_mb=1024, on_build_logs=lambda e: print(str(e)))
sbx = Sandbox.create("py-requests")
print(sbx.commands.run("python3 -c 'import requests; print(requests.__version__)'").stdout)
sbx.kill()
```

The build runs in a sandbox of its own on the machine and pulls the image
from Docker Hub; no Docker daemon is involved. How long it takes depends on
how much of the base image is already cached.

### Reaching a port inside a sandbox

`sandbox.get_host(port)` returns `{port}-{id}.e2b.app`, which does not resolve
here. Reach a port inside a sandbox through client-proxy's header routing
instead:

```bash
curl -H "E2b-Sandbox-Id: $SANDBOX_ID" -H "E2b-Sandbox-Port: 8080" http://localhost:3002/
```

The dashboard at `http://localhost:3001`, the `E2B_DASHBOARD_URL` that
`ready` prints, shows the same sandboxes and templates: paste `$E2B_API_KEY`
into its key form. Its terminal and filesystem inspector reach a sandbox
through the same header routing, at the address in `E2B_DASHBOARD_HOST`
(default `localhost`). Terraform writes it into the instance's `.env`, and
the Kubernetes manifest sets the same address from the node's IP; on Compose
set it in `.env` when a browser on another machine opens the dashboard
without a tunnel.

## Developing

`make` is a developer convenience; the operator path is only `docker compose`,
`terraform` or `kubectl`.

| Target | What it does |
|--------|--------------|
| `make images` | build the 3 stack images locally under their pinned tags |
| `make lint` | render the compose file and the kustomization, validate the Vector config and the 3 Terraform modules, shellcheck the scripts and the tests |
| `make test` | run the bats suite in `tests/` |
| `make stores-check` | the store-level integration check |
| `make sync-configs` | re-inline the 3 configs into the compose file |

### What the targets need

`make lint` wants `shellcheck`, `terraform` (1.7.5 or newer) and `kubectl`,
for `kubectl kustomize`. `terraform init` downloads the google, aws, azurerm,
random and time providers, once each into a shared cache, so it needs network;
the aws provider alone is about 180 MB to download and about 800 MB unpacked
in the cache. `make test` wants `bats` plus `kubectl`, which
`tests/kubernetes.bats` renders the manifest with.
`tests/terraform.bats` reads every module's files as text and needs no
terraform.

Both also need a working Docker daemon with the compose plugin, and `jq` on
`PATH`. `make lint` renders `compose/compose.yaml`, validates the Vector
config with the Vector image (`make vector-validate`) and the collector's
with the collector image `compose.yaml` pins (`make otel-validate`).
`tests/inline-configs.bats` diffs the rendered inline configs against the
copies under `compose/config/`. `tests/vector-rows.bats` replays the fixture
log lines in `tests/fixtures/vector/` through the shipped Vector config with
that image, with `compose/scripts/dev/vector-testconfig.py` swapping only the
source for stdin and the sink for a JSON console, and asserts the
`sandbox_logs` row each becomes or that it is dropped. It needs Docker,
python3 and `jq` as well. `tests/pins.bats` keeps the 3 pins, the 2 dashboard
pins, their Kubernetes counterparts and the registry the images are built
into in step with each other.

### Inline configs

After editing `compose/config/vector/vector.toml`,
`compose/config/clickhouse/config.xml` or
`compose/config/otel/otel-collector.yaml`, run `make sync-configs` (python3).
It rewrites the inline copies in `compose/compose.yaml`, the
`VECTOR_CONFIG_SHA256`, `CLICKHOUSE_CONFIG_SHA256` and `OTEL_CONFIG_SHA256`
stamps, and the Kubernetes copies under `kubernetes/config/`. The stamps make
Compose recreate the container on a config change, which it does not do for
inline `configs:` content on its own. `tests/config-hashes.bats` fails until
the stamps match, and `tests/kubernetes.bats` until the copies do.

### The stores check

`make stores-check` runs what CI's stores job runs: both stores, their
migrators, the seed, and the assertions that the seed wrote the team API key
file, that the seeded row hashes that key, and that both migration ledgers
landed. It wants Docker, network access and the images from `make images`,
and needs no KVM. It deliberately leaves the containers up so a failure can
be inspected, so finish with
`docker compose --project-directory compose down -v`.

### Rebuilding the stack images

The scripts under `compose/scripts/` and `compose/scripts/node/` travel inside
the 2 stack images that carry them, and the compose file mounts nothing from
the repository. After editing either directory, run `make images` before the
next start, or the stack silently keeps running the old code. Without `make`,
this is the `images` target (its `$$` becomes a single `$` outside of make):

```bash
set -a; . ./compose/.env; set +a
docker buildx bake --load \
  --set "*.platform=linux/$(docker version -f '{{.Server.Arch}}')" \
  --set "seed.context=https://github.com/e2b-dev/runtime.git#${RUNTIME_COMMIT}" \
  --set seed.args.SRC=packages \
  --set "tools.tags=${E2B_TOOLS_IMAGE}" \
  --set "node-e2b.tags=${E2B_NODE_E2B_IMAGE}" \
  --set "seed.tags=${E2B_SEED_IMAGE}"
```

Binary checksums live in the tools image's `compose/scripts/fetch-artifacts.sh`,
so bumping a Firecracker artifact means new stack images, not an edit on a
machine.
