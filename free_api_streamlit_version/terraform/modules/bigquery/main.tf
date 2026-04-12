locals {
  labels = {
    environment = var.environment
    project    = "supply-chain-pipeline"
    managed_by = "terraform"
  }
}

resource "google_bigquery_dataset" "dataset" {
  dataset_id    = var.dataset_name
  description  = "Supply Chain Analytics Dataset"
  location     = var.region
  
  default_table_expiration_ms = null
  labels                   = local.labels
}

resource "google_bigquery_table" "tables" {
  for_each = var.tables
  
  dataset_id = google_bigquery_dataset.dataset.dataset_id
  table_id  = each.key
  deletion_protection = false
  
  dynamic "time_partitioning" {
    for_each = each.value.time_partitioning != null ? [each.value.time_partitioning] : []
    content {
      type  = time_partitioning.value.type
      field = time_partitioning.value.field
    }
  }
  
  dynamic "clustering" {
    for_each = each.value.clustering != null ? each.value.clustering : []
    content {
      keys = [clustering.value]
    }
  }
  
  schema = each.value.schema != null ? jsonencode(each.value.schema) : null
}

resource "google_bigquery_dataset_iam_member" "pipeline_editor" {
  dataset_id = google_bigquery_dataset.dataset.dataset_id
  role      = "roles/bigquery.dataEditor"
  member    = "serviceAccount:pipeline@${var.project_id}.iam.gserviceaccount.com"
}

resource "google_bigquery_dataset_iam_member" "dataflow_editor" {
  dataset_id = google_bigquery_dataset.dataset.dataset_id
  role      = "roles/bigquery.dataEditor"
  member    = "serviceAccount:dataflow@${var.project_id}.iam.gserviceaccount.com"
}

resource "google_bigquery_dataset_iam_member" "dataproc_editor" {
  dataset_id = google_bigquery_dataset.dataset.dataset_id
  role      = "roles/bigquery.dataEditor"
  member    = "serviceAccount:dataproc@${var.project_id}.iam.gserviceaccount.com"
}