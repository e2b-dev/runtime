# Optional Premium Azure Files (NFS 4.1) share for E2B PERSISTENT_VOLUME_MOUNTS.
# Disabled by default so existing installs incur no extra cost or resources.
#
# Access is restricted at the storage firewall to the module's dedicated subnet
# over the Microsoft.Storage service endpoint. No storage account key or SAS is
# ever placed on the instance: the host mounts the share over private-VNet
# NFS 4.1 (`sec=sys`), and E2B's orchestrator proxies per-team chrooted volume
# directories into Firecracker sandboxes via nfsproxy.
#
# Note: azurerm 4.x still uses ARM/shared-key management calls for
# azurerm_storage_share, so shared_access_key_enabled remains at its default on
# this FileStorage account (unlike storage.tf's Blob account).

resource "random_bytes" "volume_token_signing_key" {
  count  = var.enable_azure_files_volumes ? 1 : 0
  length = 32
}

locals {
  files_storage_account_name = "${substr(replace(var.name, "/[^a-z0-9]/", ""), 0, 14)}fs${random_string.storage.result}"
}

resource "azurerm_storage_account" "volumes" {
  count                           = var.enable_azure_files_volumes ? 1 : 0
  name                            = local.files_storage_account_name
  resource_group_name             = azurerm_resource_group.this.name
  location                        = azurerm_resource_group.this.location
  account_kind                    = "FileStorage"
  account_tier                    = "Premium"
  account_replication_type        = "LRS"
  min_tls_version                 = "TLS1_2"
  https_traffic_only_enabled      = false # Required for Azure Files NFS 4.1 over private VNet
  allow_nested_items_to_be_public = false
  tags                            = var.tags

  network_rules {
    default_action             = "Deny"
    virtual_network_subnet_ids = [azurerm_subnet.this.id]
  }
}

resource "azurerm_storage_share" "volumes" {
  count              = var.enable_azure_files_volumes ? 1 : 0
  name               = "e2b-volumes"
  storage_account_id = azurerm_storage_account.volumes[0].id
  enabled_protocol   = "NFS"
  quota              = var.azure_files_quota_gb
}
