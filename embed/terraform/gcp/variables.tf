variable "project_id" {
  description = "GCP project that hosts the stack. The Compute Engine and Cloud Resource Manager APIs must be enabled."
  type        = string
}

variable "zone" {
  description = "Zone for the instance group. The region for the subnet and the reserved address is derived from it. Must support the machine type and nested virtualization."
  type        = string
  default     = "us-west1-b"
  validation {
    condition     = can(regex("^[a-z]+-[a-z]+[0-9]+-[a-z]$", var.zone))
    error_message = "zone must look like us-west1-b."
  }
}

variable "name" {
  description = "Name prefix for every resource."
  type        = string
  default     = "e2b-embed"
  validation {
    condition     = can(regex("^[a-z][-a-z0-9]{4,28}[a-z0-9]$", var.name))
    error_message = "name must be 6-30 characters: lowercase letters, digits and hyphens, starting with a letter and not ending in a hyphen (it becomes the service account id)."
  }
}

variable "machine_type" {
  description = "Instance machine type. 12 GiB RAM recommended; the default has 16."
  type        = string
  default     = "n4-standard-4"
}

variable "boot_disk_size_gb" {
  description = "Boot disk size. The stack needs 20 GiB free after the OS and Docker."
  type        = number
  default     = 50
}

variable "boot_disk_type" {
  description = "Boot disk type. n4 machine types support only Hyperdisk."
  type        = string
  default     = "hyperdisk-balanced"
}

variable "image" {
  description = "Boot image. The stack requires Ubuntu 24.04 (apt, writable /etc, glibc >= 2.34). x86-64 only: this template is a nested-virtualization VM whose startup script installs Docker's amd64 apt repository; GCE's arm64 machine types have no nested virtualization, metal included (the kernel reports the feature unavailable, 2026-09-14); the metal types have a bare /dev/kvm and run the stack directly, so an arm64 shape would be a metal instance without this template's nested-virt VM."
  type        = string
  default     = "projects/ubuntu-os-cloud/global/images/family/ubuntu-2404-lts-amd64"
}

variable "client_cidrs" {
  description = "CIDRs allowed to reach the API (3000), the dashboard (3001) and sandbox proxy (3002). Nothing else is reachable from outside."
  type        = list(string)
  validation {
    condition     = length(var.client_cidrs) > 0
    error_message = "client_cidrs must list at least one CIDR; the stack is unusable without a client."
  }
  validation {
    condition     = alltrue([for c in var.client_cidrs : can(cidrhost(c, 0))])
    error_message = "Every client_cidrs entry must be a CIDR such as 203.0.113.0/24."
  }
}

variable "compose_base_url" {
  description = "Optional directory URL to fetch compose.yaml and .env from at first boot instead of the copies embedded from the package's compose directory."
  type        = string
  default     = ""
  validation {
    condition     = var.compose_base_url == "" || can(regex("^https?://", var.compose_base_url))
    error_message = "compose_base_url must be empty or start with http:// or https://."
  }
}

variable "team_api_key" {
  description = "Optional team API key: e2b_ followed by an even number of lowercase hex characters, at least 32 (the seed hex-decodes it and wants 16 bytes or more). Empty generates one; read it with `terraform output -raw e2b_api_key`."
  type        = string
  default     = ""
  sensitive   = true
  validation {
    condition     = var.team_api_key == "" || can(regex("^e2b_([0-9a-f]{2}){16,}$", var.team_api_key))
    error_message = "team_api_key must be empty or e2b_ followed by an even number of lowercase hex characters, at least 32."
  }
}

variable "hugepages" {
  description = "2 MiB hugepages reserved for sandboxes (HUGEPAGES in .env). 2048 is 4 GiB."
  type        = number
  default     = 2048
}

variable "otel_collector_grpc_endpoint" {
  description = "Optional host:port of an OTLP/gRPC collector the services export metrics, traces and logs to (E2B_OTEL_COLLECTOR_GRPC_ENDPOINT in .env). Empty disables export unless otel_collector is true, which implies 127.0.0.1:4317."
  type        = string
  default     = ""
  # The services take host:port and nothing else, and the value lands in the
  # instance's .env at first boot, where a typo would cost a replace to fix.
  validation {
    condition     = var.otel_collector_grpc_endpoint == "" || can(regex("^(\\[[0-9A-Fa-f:]+\\]|[A-Za-z0-9.-]+):[0-9]{1,5}$", var.otel_collector_grpc_endpoint))
    error_message = "otel_collector_grpc_endpoint must be empty or host:port, with no scheme."
  }
}

variable "otel_collector" {
  description = "Run the built-in OpenTelemetry collector on the instance, writing sandbox and team metrics into the stack's own ClickHouse. Implies the endpoint 127.0.0.1:4317 when otel_collector_grpc_endpoint is empty."
  type        = bool
  default     = false
}

variable "usage_report" {
  description = "Required: true or false. true lets the install send E2B one small usage report a day, counts and the machine's size, listed field by field in the reference guide's Usage report section. false sends nothing. Reaches the instance's .env at first boot as E2B_USAGE_REPORT."
  type        = bool
}

variable "usage_report_org_domain" {
  description = "Optional domain of your organisation, sent with the usage report when usage_report is true (E2B_USAGE_ORG_DOMAIN in .env)."
  type        = string
  default     = ""

  validation {
    condition     = var.usage_report_org_domain == "" || can(regex("^[A-Za-z0-9]([A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$", var.usage_report_org_domain))
    error_message = "usage_report_org_domain must be empty or a domain name."
  }
}

variable "labels" {
  description = "Labels applied to the instance template and address."
  type        = map(string)
  default     = {}
}
