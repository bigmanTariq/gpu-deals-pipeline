output "topic_ids" {
  description = "Map of topic IDs"
  value = { for name, topic in google_pubsub_topic.topics : name => topic.id }
}

output "topic_names" {
  description = "Map of topic names"
  value = { for name, topic in google_pubsub_topic.topics : name => topic.name }
}

output "subscription_ids" {
  description = "Map of subscription IDs"
  value = { for name, sub in google_pubsub_subscription.subscriptions : name => sub.id }
}

output "subscription_names" {
  description = "Map of subscription names"
  value = { for name, sub in google_pubsub_subscription.subscriptions : name => sub.name }
}