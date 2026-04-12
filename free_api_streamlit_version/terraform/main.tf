locals {
  resource_prefix = "${var.bucket_prefix}-${var.environment}"
  labels = {
    environment = var.environment
    project    = "supply-chain-pipeline"
    managed_by = "terraform"
  }
}

module "service_accounts" {
  source = "./modules/service_accounts"
  
  project_id        = var.project_id
  service_account_id = var.service_account_id
}

module "vpc" {
  source = "./modules/vpc"
  
  project_id    = var.project_id
  region      = var.region
}

module "gcs" {
  source = "./modules/gcs"
  
  project_id    = var.project_id
  region      = var.region
  bucket_prefix = var.bucket_prefix
  environment = var.environment
}

module "bigquery" {
  source = "./modules/bigquery"
  
  project_id  = var.project_id
  region     = var.region
  dataset_name = var.dataset_name
  environment = var.environment
}

module "dataproc" {
  source = "./modules/dataproc"
  
  project_id           = var.project_id
  region             = var.region
  zone               = var.zone
  cluster_name        = var.dataproc_cluster_name
  environment       = var.environment
  network_self_link = module.vpc.self_link
  subnetwork_self_link = module.vpc.subnet_self_link
  service_account_email = module.service_accounts.dataproc_email
}

module "pubsub" {
  source = "./modules/pubsub"
  
  project_id               = var.project_id
  environment           = var.environment
  producer_service_account = module.service_accounts.pipeline_email
  consumer_service_account = module.service_accounts.dataflow_email
}

resource "google_project_iam_member" "pipeline_roles" {
  for_each = toset([
    "roles/bigquery.dataEditor",
    "roles/bigquery.jobUser",
    "roles/storage.objectAdmin",
    "roles/dataproc.worker",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${module.service_accounts.pipeline_email}"
}

resource "google_project_iam_member" "dataflow_roles" {
  for_each = toset([
    "roles/dataflow.worker",
    "roles/bigquery.dataEditor",
    "roles/storage.objectAdmin",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${module.service_accounts.dataflow_email}"
}

resource "google_project_iam_member" "dataproc_roles" {
  for_each = toset([
    "roles/dataproc.worker",
    "roles/bigquery.dataEditor",
    "roles/storage.objectViewer",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${module.service_accounts.dataproc_email}"
}

# Add Pub/Sub roles for service accounts
resource "google_project_iam_member" "pubsub_publisher" {
  for_each = toset([
    "roles/pubsub.publisher",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${module.service_accounts.pipeline_email}"
}

resource "google_project_iam_member" "pubsub_subscriber" {
  for_each = toset([
    "roles/pubsub.subscriber",
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${module.service_accounts.dataflow_email}"
}