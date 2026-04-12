variable "project_id" {
  description = "The GCP project ID"
  type        = string
}

variable "region" {
  description = "The GCP region"
  type        = string
  default     = "us-central1"
}

variable "network_name" {
  description = "Name of the VPC network"
  type        = string
  default     = "supply-chain-vpc"
}

variable "subnet_name" {
  description = "Name of the subnet"
  type        = string
  default     = "supply-chain-subnet"
}

variable "cidr_range" {
  description = "Primary IP CIDR range"
  type        = string
  default     = "10.0.0.0/16"
}

variable "secondary_ranges" {
  description = "Secondary IP ranges for Dataproc"
  type = list(object({
    range_name    = string
    ip_cidr_range = string
  }))
  default = [
    {
      range_name    = "dataproc-range"
      ip_cidr_range = "172.16.0.0/20"
    }
  ]
}