variable "subscription_id" {
  description = "Azure subscription to deploy into."
  type        = string
}

variable "prefix" {
  description = "Short name used in every resource name (lowercase letters and digits)."
  type        = string
  default     = "novasupport"

  validation {
    condition     = can(regex("^[a-z0-9]{3,16}$", var.prefix))
    error_message = "prefix must be 3-16 lowercase letters or digits."
  }
}

variable "location" {
  description = "Azure region, e.g. italynorth or westeurope."
  type        = string
  default     = "westeurope"
}

variable "kubernetes_version" {
  description = "AKS Kubernetes version. null = the region's current default."
  type        = string
  default     = null
}

variable "node_vm_size" {
  description = "VM size for the AKS node pool."
  type        = string
  default     = "Standard_B2ms"
}

variable "node_min_count" {
  description = "Minimum nodes for the cluster autoscaler."
  type        = number
  default     = 1
}

variable "node_max_count" {
  description = "Maximum nodes for the cluster autoscaler."
  type        = number
  default     = 3
}

variable "github_repository" {
  description = "GitHub repository allowed to deploy via OIDC, as owner/name."
  type        = string
  default     = "amir-khosravi/NovaSupport"
}

variable "tags" {
  description = "Tags applied to every resource."
  type        = map(string)
  default = {
    project    = "novasupport"
    managed_by = "terraform"
  }
}
