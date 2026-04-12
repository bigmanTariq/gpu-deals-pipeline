locals {
  labels = {
    environment = var.environment
    project    = "supply-chain-pipeline"
    managed_by = "terraform"
  }
}

resource "google_pubsub_topic" "topics" {
  for_each = var.topic_names
  
  name                      = each.key
  project                   = var.project_id
  message_retention_duration = each.value.message_retention_duration
  labels                   = local.labels
}

resource "google_pubsub_subscription" "subscriptions" {
  for_each = var.subscription_configs
  
  name                  = each.key
  project               = var.project_id
  topic                 = google_pubsub_topic.topics[each.value.topic_key].name
  ack_deadline_seconds = each.value.ack_deadline_seconds
  labels               = local.labels
  
  retry_policy {
    minimum_backoff = each.value.minimum_backoff
    maximum_backoff = each.value.maximum_backoff
  }
  
  dead_letter_policy {
    dead_letter_topic     = ""
    max_delivery_attempts = each.value.max_delivery_attempts
  }
}

resource "google_pubsub_topic_iam_member" "producer_publisher" {
  for_each = toset(["flights", "weather", "anomalies"])
  
  project = var.project_id
  topic   = each.value
  role    = "roles/pubsub.publisher"
  member  = "serviceAccount:${var.producer_service_account}"
}

resource "google_pubsub_topic_iam_member" "consumer_subscriber" {
  for_each = toset(["flights", "weather", "anomalies"])
  
  project = var.project_id
  topic   = each.value
  role    = "roles/pubsub.subscriber"
  member  = "serviceAccount:${var.consumer_service_account}"
}