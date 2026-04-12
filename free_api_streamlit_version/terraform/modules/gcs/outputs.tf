output "bucket_names" {
  description = "Map of bucket names"
  value = { for name, bucket in google_storage_bucket.buckets : name => bucket.name }
}

output "bucket_urls" {
  description = "Map of bucket URLs"
  value = { for name, bucket in google_storage_bucket.buckets : name => bucket.url }
}

output "raw_bucket" {
  description = "Raw (Bronze) bucket name"
  value = google_storage_bucket.buckets["raw"].name
}

output "processed_bucket" {
  description = "Processed (Silver) bucket name"
  value = google_storage_bucket.buckets["processed"].name
}

output "staging_bucket" {
  description = "Staging bucket name"
  value = google_storage_bucket.buckets["staging"].name
}

output "logs_bucket" {
  description = "Logs bucket name"
  value = google_storage_bucket.buckets["logs"].name
}