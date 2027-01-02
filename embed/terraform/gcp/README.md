# E2B Embed on one GCE instance with Terraform

Creates one Ubuntu 24.04 VM with nested virtualization, in a managed instance
group of one, which installs Docker, writes the two files Embed ships and runs
`docker compose up -d --wait`. It is a single-machine package rather
than a deployment pattern; the hub is
[`../../README.md`](../../README.md).

## Requirements

- Terraform 1.7.5 or newer.
- A GCP project with the Compute Engine and Cloud Resource Manager APIs
  enabled (the second one grants the instance's service account its logging
  role), and credentials for it (`gcloud auth application-default login`, or
  a service account).
- No machine of your own. The module creates it.
- The module source has to be the repository, not a copy of this directory:
  it reads `../../compose/compose.yaml` and `../../compose/.env` relative to
  itself, which the `github.com/...//` source form below provides by cloning.
  A copy of this directory alone fails at plan time.

## Install

```hcl
module "e2b" {
  source       = "github.com/e2b-dev/runtime//embed/terraform/gcp?ref=<commit>"
  project_id   = "my-project"
  client_cidrs = ["203.0.113.0/24"]   # where your SDK clients connect from
  usage_report = true   # or false: the daily usage report, see Usage report
}

output "api_url" { value = module.e2b.api_url }
output "sandbox_url" { value = module.e2b.sandbox_url }
output "dashboard_url" { value = module.e2b.dashboard_url }
output "ssh_command" { value = module.e2b.ssh_command }
output "e2b_api_key" {
  value     = module.e2b.e2b_api_key
  sensitive = true
}
```

```bash
terraform init && terraform apply
```

A module's outputs are not the root module's, so the five `output` blocks are
what makes `terraform output` see them; without them the Try it commands below
print nothing.

`?ref=<commit>` pins the source to a commit of the public repository's `main`
branch, so an `init` on another day fetches the same `compose.yaml` and `.env`;
upgrading is a deliberate change of that ref. Use `main` itself for the newest
code. The first instance answers `GET /health` about two
minutes after `apply` returns, the Docker install and the image pulls behind
it. The `base` template build runs on past that, so the first sandbox can be
created about four minutes after `apply` returns.

## Try it

Put this install's three SDK variables in your shell:

```bash
export E2B_API_URL="$(terraform output -raw api_url)"
export E2B_SANDBOX_URL="$(terraform output -raw sandbox_url)"
export E2B_API_KEY="$(terraform output -raw e2b_api_key)"
```

Open `terraform output -raw dashboard_url` in a browser and paste the key
(`terraform output -raw e2b_api_key`) into its key form. The instance's `.env`
carries `E2B_DASHBOARD_HOST=<its address>`, so the browser reaches sandbox
traffic at the same address, no tunnel needed.

Install the SDK in a virtual environment, which is what keeps it off the
system Python that Ubuntu's `pip` refuses to write to. This runs on your own
machine, not on the instance; on Ubuntu install `python3-venv` first with
`sudo apt-get update && sudo apt-get install -y python3-venv`, or it fails
with `ensurepip is not available`.

```bash
python3 -m venv .venv && .venv/bin/pip install e2b==2.46.0
```

Then create a sandbox. Save this and run it with `.venv/bin/python`:

```python
from e2b import Sandbox
sbx = Sandbox.create("base")
print(sbx.commands.run("echo hello from the sandbox").stdout)
sbx.kill()
```

The first attempt can fail with `404: tag 'default' does not exist for
template 'local-dev-team/base'`. That is the `base` build still finishing,
not a broken install: wait a minute and run the snippet again.

`curl -s -H "X-API-Key: $E2B_API_KEY" $E2B_API_URL/v2/templates` lists
`base` from the moment its build starts rather than when it finishes, so a
listing is not the go-ahead for the snippet above. Or run the packaged smoke
test on the instance itself: it does the same with the JavaScript SDK in a
container, then reaches a port inside the sandbox through client-proxy:

```bash
eval "$(terraform output -raw ssh_command)"
cd /opt/e2b && sudo docker compose --profile test run --rm smoke
```

## Remove

```bash
terraform destroy   # the instance and every other resource the module made
```

## Reference

### What it creates

Sixteen resources: a VPC and a subnet; a reserved external address; a
service account and its `roles/logging.logWriter` binding; an instance
template (`n4-standard-4`, a 50 GB Hyperdisk, nested virtualization on, the
two files in instance metadata); a health check and a zonal managed instance
group of one that auto-heals on `GET :3000/health`; three firewall rules; the
three secrets under Secrets below; and the [usage report](#usage-report)'s
install ID and its secret.

The group recreates the instance when it fails its health check. A recreated
instance starts from a fresh disk, so it rebuilds the `base` template and the
templates you built are gone.

### Firewall

Three rules, and nothing else reaches the instance from outside: 3000, 3001
and 3002 from `client_cidrs`, 3000 from Google's health checkers, and 22 from
IAP. The orchestrator's unauthenticated control port 5008 in particular stays
inside the VM.

### Timings

| Event | Time |
|-------|------|
| first boot, until `GET /health` answers | about 2 minutes |
| first boot, until the first `Sandbox.create` succeeds | about 4 minutes |
| an auto-healing repair, or a replacement after an out-of-band delete | about 3 minutes |
| `rolling-action replace` (see Upgrading) | 5 to 6 minutes |
| a plain reset of the VM | about 1 minute |

Measured on the default `n4-standard-4`. A replacement takes longer than it
looks: the old instance keeps answering `/health` for the first 40 seconds or
so, so wait for the group's `currentAction` to read `NONE` before timing it.
To follow a boot:

```bash
eval "$(terraform output -raw ssh_command)"
sudo journalctl -u google-startup-scripts -f
```

The `ssh_command` output is a shell snippet that looks the current instance
name up, which is why it is used through `eval`.

### Limitations on nested virtualization

This module runs Firecracker inside a GCE nested-virtualization VM, where the
host KVM is itself exposed by Google's hypervisor. **Cold-boot sandboxes
(`filesystem_boot`) work; memory-snapshot resume does not.** On this platform
Firecracker's snapshot/restore path cannot reliably restore device state:
the guest resumes with a dead `virtio-net` (its vCPU and lazily-faulted memory
are fine, but `envd` is unreachable, so the sandbox fails its health check and
is marked stopping about 15 seconds after create). This is a limitation of the
nested KVM, not of the runtime — pristine upstream Firecracker on the same
instance type fails even earlier, exiting the moment a VM is paused.

The normal `POST /sandboxes` path resumes from a memory snapshot and is
therefore affected. If you need working sandboxes on GCE nested virt, use the
cold-boot path (gRPC `SandboxService.Create` with `filesystem_boot: true`),
which does not restore device state. For the full memory-resume economics
(sub-second resume, shared guest memory), run on a bare-metal instance whose
`/dev/kvm` is real hardware rather than a nested VM — GCE's metal machine
types, for example.

### Secrets

`ADMIN_TOKEN`, `SANDBOX_ACCESS_TOKEN_HASH_SEED` and the team API key are all
generated per install, here by Terraform itself: the startup script writes
all three into the instance's `.env` before the first `up`, so the pair the
`api-secrets` one-shot generates on the instance is never read. To rotate
either api secret, replace its resource and then replace the instance as
Upgrading describes: `terraform apply -replace=module.e2b.random_bytes.admin_token`
or `-replace=module.e2b.random_bytes.sandbox_access_token_hash_seed` changes
the instance template; a new hash seed ends the tokens of running `secure`
sandboxes. They live in the Terraform state, so treat the state file and
`terraform show` as secret, and they reach the instance through its
startup-script metadata, which anyone with `compute.instances.get` on the
project can read and which any process on the instance can read from the
metadata server without authentication. The startup script does not print
them; read the key with `terraform output -raw e2b_api_key`. Set
`team_api_key` to choose the key instead; change it and recreate the instance
to rotate it. The [usage report](#usage-report)'s install ID and its secret
are generated the same way, and sit in the state and in the startup script
with them.

The dashboard keeps the key you paste in an httpOnly browser cookie for a
year, not marked Secure because the instance serves plain http; sign-out
clears it.

### Upgrading

A newer ref points at newer files, which changes the instance template.
`terraform apply` records the new template but does not replace the running
instance, because the group's update policy is opportunistic, and an
auto-healing recreate in the meantime uses the template the instance was
created from rather than the new one. Replace it deliberately:

```bash
gcloud compute instance-groups managed rolling-action replace <name> --project <project> --zone <zone> --replacement-method=recreate --max-surge=0 --max-unavailable=1
```

The three flags matter: the instance holds a reserved address, so the
replacement must be delete-before-create. That is a fresh instance, so the
`base` template is rebuilt and the templates you built are gone. The command
also sets the group's update policy type to proactive; the next
`terraform apply` sets it back, which is the only change it will show.

The instance's `.env` and `compose.yaml` are written once, on first boot, so
an install created before the dashboard existed keeps running the Compose file
it was created with, which has no dashboard, until that replace.

`compose_base_url` points the first boot at the Compose files of a specific
commit instead of the files the module ships, for example
`https://raw.githubusercontent.com/e2b-dev/runtime/<commit>/embed/compose`.

The module needs `usage_report` set: until the module block has that line,
`terraform plan` stops with `Missing required argument`. An install made with
a module that does not have that input, and that takes newer Compose files
through `compose_base_url`, sends the daily [usage report](#usage-report)
after its next replacement, as a new Docker Compose install does, because
that module writes no usage setting.

### Telemetry

`otel_collector = true` runs the built-in OpenTelemetry collector on the
instance, keeping the sandbox and team metrics behind the dashboard's
monitoring charts in its own ClickHouse, and `otel_collector_grpc_endpoint`
sends the services' metrics, traces and logs to a collector of your own. Set
one or the other: with both, the services export to your endpoint and the
built-in collector receives nothing, so the dashboard's charts stay empty.
Both reach the instance's `.env` at first boot only, so changing either later
takes the replace under Upgrading; the reference's
[Observability](../../docs/REFERENCE.md#observability) has the rest.

### Usage report

`usage_report = true` lets the install send E2B one small usage report a day:
usage counts, the machine's size and the versions it runs. It names no person,
team or sandbox, and carries none of your code, data or logs. `false` sends
nothing. The reference's [Usage report](../../docs/REFERENCE.md#usage-report)
lists every field.

The variable reaches the instance's `.env` at first boot only, so changing it
later takes the replace under Upgrading. A replaced instance keeps its install
ID, which is in the Terraform state, and its first report leaves no sooner
than one hour after it first starts. An instance that existed before the
module had this input sends nothing until that replace, and follows
`usage_report` after it.

To turn the report off in place, with no restart, run the Compose command on
the instance:

```bash
eval "$(terraform output -raw ssh_command)"
cd /opt/e2b && sudo docker compose exec ready bash /opt/e2b/scripts/usage-report.sh off
```

It prints `usage-report: off`. On Terraform the in-place off lasts until the
instance is next replaced, which the cloud also does on its own after a failed
health check. For an off that lasts set `usage_report = false`. On GCP it
holds only after the replace under Upgrading: until then, a recreate the
group makes on its own boots the earlier template, with the report on.

### Limitations

- No persistent data disk. Every recreate or replace starts from a fresh
  disk, rebuilds the `base` template and loses the templates you built.
- Template builds with `copy()` steps upload through the orchestrator's port
  5008, which the firewall keeps closed. Run them on the instance, or tunnel
  the four ports and point the SDK at `http://127.0.0.1:3000` and
  `http://127.0.0.1:3002`:

  ```bash
  eval "$(terraform output -raw ssh_command) -- -N -L 3000:127.0.0.1:3000 -L 3001:127.0.0.1:3001 -L 3002:127.0.0.1:3002 -L 5008:127.0.0.1:5008"
  ```

### Variables

| Input | Default | What it is |
|-------|---------|------------|
| `project_id` | required | the GCP project; the Compute Engine and Cloud Resource Manager APIs must be enabled |
| `client_cidrs` | required | the CIDRs allowed to reach 3000, 3001 and 3002; at least one, and a browser's has to be its public IPv4 address |
| `usage_report` | required | `true` or `false`: whether the install sends the daily [usage report](#usage-report) |
| `usage_report_org_domain` | empty | your organisation's domain, sent with the report |
| `zone` | `us-west1-b` | the zone; the subnet's and the address's region follows from it |
| `name` | `e2b-embed` | name prefix for every resource |
| `machine_type` | `n4-standard-4` | 12 GiB RAM recommended; the default has 16 |
| `boot_disk_size_gb` | `50` | 20 GiB has to stay free after the OS and Docker |
| `boot_disk_type` | `hyperdisk-balanced` | n4 machine types support only Hyperdisk |
| `image` | Ubuntu 24.04 LTS | the stack needs apt, a writable `/etc` and glibc 2.34 or newer; x86-64 only (this template is a nested-virtualization VM with Docker's amd64 repository in its startup script; GCE's arm64 machine types have no nested virtualization, metal included; the metal types run the stack on their bare `/dev/kvm`, so an arm64 install would be a metal instance, not this nested-virt VM template) |
| `hugepages` | `2048` | 2 MiB hugepages reserved for sandboxes; 2048 is 4 GiB |
| `team_api_key` | generated | `e2b_` plus an even number of lowercase hex characters, at least 32 |
| `compose_base_url` | the shipped files | a directory URL to fetch the two files from at first boot |
| `otel_collector_grpc_endpoint` | empty | host:port of an OTLP/gRPC collector the services export metrics, traces and logs to, with no scheme; empty disables export unless `otel_collector` is on |
| `otel_collector` | `false` | run the built-in collector on the instance, writing sandbox and team metrics into its own ClickHouse; implies `127.0.0.1:4317` when the endpoint is empty |
| `labels` | `{}` | labels for the instance template and the address |

| Output | What it is |
|--------|------------|
| `api_url` | `E2B_API_URL` for the SDK |
| `sandbox_url` | `E2B_SANDBOX_URL` for the SDK |
| `dashboard_url` | the dashboard, for a browser; sign in with `e2b_api_key` |
| `e2b_api_key` | `E2B_API_KEY`, the team API key the seed inserted (sensitive) |
| `instance_group` | the self link of the managed instance group |
| `ssh_command` | a shell snippet for `eval`: SSH through IAP to the current instance |

A worked call is in [`examples/basic/main.tf`](examples/basic/main.tf), which
`make lint` validates along with the module.
