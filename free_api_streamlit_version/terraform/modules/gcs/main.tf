locals {
  resource_prefix = "${var.bucket_prefix}-${var.environment}"
  labels = {
    environment = var.environment
    project    = "supply-chain-pipeline"
    managed_by = "terraform"
  }
}

resource "google_storage_bucket" "buckets" {
  for_each = var.buckets
  
  name          = "${local.resource_prefix}-${each.key}"
  location     = var.region
  storage_class = each.value.storage_class
  
  labels = local.labels
  
  versioning {
    enabled = each.value.versioning
  }
  
  lifecycle_rule {
    condition {
      age = each.value.lifecycle_age
    }
    action {
      type = "Delete"
    }
  }
  
  }

resource "google_storage_bucket_iam_member" "pipeline_editor" {
  for_each = google_storage_bucket.buckets
  
  bucket = each.value.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:pipeline@${var.project_id}.iam.gserviceaccount.com"
}

resource "google_storage_bucket_iam_member" "dataflow_editor" {
  for_each = google_storage_bucket.buckets
  
  bucket = each.value.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:dataflow@${var.project_id}.iam.gserviceaccount.com"
}

resource "google_storage_bucket_iam_member" "dataproc_viewer" {
  for_each = google_storage_bucket.buckets
  
  bucket = each.value.name
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:dataproc@${var.project_id}.iam.gserviceaccount.com"
}