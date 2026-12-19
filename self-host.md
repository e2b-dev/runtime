# Self-hosting E2B

To self-host E2B on one machine, run [E2B Embed](./embed/README.md). The Terraform setup for Nomad, Consul and Packer was retired in September 2026 and is no longer maintained. E2B Embed runs the whole E2B stack, Firecracker microVM sandboxes included, with one orchestrator node, by design. It's open source ([Apache-2.0](./LICENSE)), uses the same SDK and API as E2B Cloud, and doesn't need an E2B account or license key. [Private cloud](https://e2b.dev/enterprise) is in development, the whole platform inside your boundary, built for networks nothing may leave.

## How do I self-host E2B with Docker Compose, Terraform or Kubernetes?

| You have | E2B Embed guide |
|---|---|
| A Linux host with KVM | [Docker Compose](./embed/compose/README.md) |
| A GCP project, AWS account or Azure subscription | Terraform on [GCP](./embed/terraform/gcp/README.md), [AWS](./embed/terraform/aws/README.md) or [Azure](./embed/terraform/azure/README.md), one VM |
| A Kubernetes cluster | [Kubernetes](./embed/kubernetes/README.md), one node |

E2B Embed serves plain HTTP, so let only trusted clients reach ports 3000, 3001 and 3002, and keep the [other ports](./embed/docs/REFERENCE.md#ports-on-the-host-network) reachable only from the machine.

For Docker Compose, use a dedicated host or VM, since E2B Embed changes its kernel and network settings. Check the [requirements](./embed/compose/README.md#requirements), then run:

```bash
mkdir e2b && cd e2b &&
curl -fsSL --fail-early --remote-name-all "https://raw.githubusercontent.com/e2b-dev/runtime/main/embed/compose/{compose.yaml,.env}" &&
docker compose up -d --wait
```

## What do I need to self-host E2B with E2B Embed?

You need a Linux machine with hardware virtualization (KVM). The Terraform guides create it for you.

- **On a Mac**, use a Linux VM with [nested virtualization enabled](./embed/compose/README.md#requirements).
- **On AWS**, the Terraform module defaults to `m8i.xlarge`, which supports nested virtualization, so you don't need bare metal.

## What if one machine is not enough?

Use [BYOC (Bring Your Own Cloud)](https://docs.e2b.dev/byoc), which runs in your AWS account, GCP project or Azure subscription on Enterprise plans, or [E2B Cloud](https://e2b.dev). E2B operates both. You can also run the open-source runtime yourself across many machines, starting from [ARCHITECTURE.md](./docs/ARCHITECTURE.md#deployment-topology).

## Is BYOC self-hosting?

No. [BYOC](https://docs.e2b.dev/byoc) runs in your cloud account, but E2B provisions, operates and monitors it.
