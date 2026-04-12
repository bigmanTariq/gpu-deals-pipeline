output "cluster_name" {
  description = "Dataproc cluster name"
  value      = google_dataproc_cluster.cluster.name
}

output "cluster_id" {
  description = "Dataproc cluster ID"
  value      = google_dataproc_cluster.cluster.id
}

output "cluster_uri" {
  description = "Dataproc cluster URI"
  value      = google_dataproc_cluster.cluster.cluster_uuid
}

output "config_bucket" {
  description = "Dataproc staging bucket"
  value      = google_dataproc_cluster.cluster.config.0.storage_config.0.bucket
}

output "endpoint" {
  description = "Dataproc cluster endpoint"
  value      = google_dataproc_cluster.cluster.0.master_config.0.num_instances > 0 ? google_dataproc_cluster.cluster.0.master_config.0.instance_names.0 : ""
}