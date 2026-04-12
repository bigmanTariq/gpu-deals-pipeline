output "project_id" {
  description = "GCP Project ID"
  value       = var.project_id
}

output "region" {
  description = "GCP Region"
  value       = var.region
}

output "service_account_email" {
  description = "Pipeline service account email"
  value       = module.service_accounts.pipeline_email
}

output "dataflow_service_account_email" {
  description = "Dataflow service account email"
  value       = module.service_accounts.dataflow_email
}

output "dataproc_service_account_email" {
  description = "Dataproc service account email"
  value       = module.service_accounts.dataproc_email
}

output "gcs_raw_bucket" {
  description = "GCS bucket for raw (Bronze) data"
  value       = module.gcs.raw_bucket
}

output "gcs_processed_bucket" {
  description = "GCS bucket for processed data"
  value       = module.gcs.processed_bucket
}

output "gcs_staging_bucket" {
  description = "GCS bucket for temporary staging"
  value       = module.gcs.staging_bucket
}

output "gcs_logs_bucket" {
  description = "GCS bucket for logs"
  value       = module.gcs.logs_bucket
}

output "bigquery_dataset" {
  description = "BigQuery dataset ID"
  value       = module.bigquery.dataset_id
}

output "bigquery_tables" {
  description = "List of BigQuery table IDs"
  value       = keys(module.bigquery.table_ids)
}

output "dataproc_cluster_name" {
  description = "Dataproc cluster name"
  value       = module.dataproc.cluster_name
}

output "vpc_network_name" {
  description = "VPC network name"
  value       = module.vpc.network_name
}

output "subnetwork_name" {
  description = "Subnetwork name"
  value       = module.vpc.subnet_name
}