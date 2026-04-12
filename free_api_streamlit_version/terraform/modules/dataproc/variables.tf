variable "project_id" {
  description = "The GCP project ID"
  type        = string
}

variable "region" {
  description = "The GCP region"
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "The GCP zone"
  type        = string
  default     = "us-central1-a"
}

variable "cluster_name" {
  description = "Dataproc cluster name"
  type        = string
  default     = "supply-chain-cluster"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

variable "network_self_link" {
  description = "VPC network self link"
  type        = string
  default     = ""
}

variable "subnetwork_self_link" {
  description = "VPC subnetwork self link"
  type        = string
  default     = ""
}

variable "service_account_email" {
  description = "Service account for Dataproc"
  type        = string
  default     = ""
}

variable "master_config" {
  description = "Master node configuration"
  type = object({
    num_instances  = number
    machine_type = string
    disk_config = optional(object({
      boot_disk_type    = string
      boot_disk_size_gb = number
    }), {
      boot_disk_type    = "pd-standard"
      boot_disk_size_gb = 100
    })
  })
  default = {
    num_instances  = 1
    machine_type = "n1-standard-4"
    disk_config = {
      boot_disk_type    = "pd-standard"
      boot_disk_size_gb = 100
    }
  }
}

variable "worker_config" {
  description = "Worker node configuration"
  type = object({
    num_instances  = number
    machine_type = string
    disk_config = optional(object({
      boot_disk_type    = string
      boot_disk_size_gb = number
    }), {
      boot_disk_type    = "pd-standard"
      boot_disk_size_gb = 100
    })
  })
  default = {
    num_instances  = 2
    machine_type = "n1-standard-4"
    disk_config = {
      boot_disk_type    = "pd-standard"
      boot_disk_size_gb = 100
    }
  }
}

variable "image_version" {
  description = "Dataproc image version"
  type        = string
  default     = "2.1-debian11"
}

variable "spark_properties" {
  description = "Spark configuration properties"
  type = map(string)
  default = {
    "spark:spark.executor.memory" = "4g"
    "spark:spark.driver.memory" = "2g"
  }
}