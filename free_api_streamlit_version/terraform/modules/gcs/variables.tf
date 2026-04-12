variable "project_id" {
  description = "The GCP project ID"
  type        = string
}

variable "region" {
  description = "The GCP region"
  type        = string
  default     = "us-central1"
}

variable "bucket_prefix" {
  description = "Prefix for bucket names"
  type        = string
  default     = "supply-chain"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

variable "buckets" {
  description = "Map of bucket configurations"
  type = map(object({
    storage_class : string
    lifecycle_age : optional(number, 90)
    versioning : optional(bool, true)
  }))
  default = {
    raw = {
      storage_class = "STANDARD"
      lifecycle_age = 90
      versioning = true
    }
    processed = {
      storage_class = "STANDARD"
      lifecycle_age = 365
      versioning = true
    }
    staging = {
      storage_class = "STANDARD"
      lifecycle_age = 7
      versioning = false
    }
    logs = {
      storage_class = "STANDARD"
      lifecycle_age = 30
      versioning = false
    }
  }
}