locals {
  labels = {
    environment = var.environment
    project    = "supply-chain-pipeline"
    managed_by = "terraform"
  }
}

resource "google_dataproc_cluster" "cluster" {
  name   = var.cluster_name
  region = var.region
  
  labels = local.labels
  
  cluster_config {
    master_config {
      num_instances  = var.master_config.num_instances
      machine_type = var.master_config.machine_type
      disk_config {
        boot_disk_type    = var.master_config.disk_config.boot_disk_type
        boot_disk_size_gb = var.master_config.disk_config.boot_disk_size_gb
      }
    }
    
    worker_config {
      num_instances  = var.worker_config.num_instances
      machine_type = var.worker_config.machine_type
      disk_config {
        boot_disk_type    = var.worker_config.disk_config.boot_disk_type
        boot_disk_size_gb = var.worker_config.disk_config.boot_disk_size_gb
      }
    }
    
    software_config {
      image_version = var.image_version
      properties  = var.spark_properties
    }
    
    gce_cluster_config {
      zone            = var.zone
      network       = var.network_self_link != "" ? var.network_self_link : null
      subnetwork   = var.subnetwork_self_link != "" ? var.subnetwork_self_link : null
      service_account = var.service_account_email != "" ? var.service_account_email : null
      
      tags = ["dataproc"]
      
      metadata = {
        "enable-cloud-storage-connector" = "true"
      }
    }
  }
  
  lifecycle {
    prevent_destroy = true
  }
}