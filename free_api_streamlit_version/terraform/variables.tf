variable "project_id" {
  description = "The GCP project ID"
  type        = string
}

variable "region" {
  description = "The GCP region for resources"
  type        = string
  default     = "us-central1"
}

variable "zone" {
  description = "The GCP zone for resources"
  type        = string
  default     = "us-central1-a"
}

variable "environment" {
  description = "Environment name (dev, staging, prod)"
  type        = string
  default     = "dev"
}

variable "organization_id" {
  description = "The GCP organization ID"
  type        = string
  default     = ""
}

variable "billing_account" {
  description = "The GCP billing account ID"
  type        = string
  default     = ""
}

variable "service_account_id" {
  description = "Service account ID for pipeline operations"
  type        = string
  default     = "supply-chain-pipeline"
}

variable "dataset_name" {
  description = "BigQuery dataset name"
  type        = string
  default     = "supply_chain"
}

variable "bucket_prefix" {
  description = "GCS bucket name prefix"
  type        = string
  default     = "supply-chain"
}

variable "flink_job_prefix" {
  description = "Dataflow job name prefix"
  type        = string
  default     = "supply-chain"
}

variable "dataproc_cluster_name" {
  description = "Dataproc cluster name"
  type        = string
  default     = "supply-chain-cluster"
}