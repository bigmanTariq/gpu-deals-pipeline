output "dataset_id" {
  description = "BigQuery dataset ID"
  value      = google_bigquery_dataset.dataset.dataset_id
}

output "dataset_name" {
  description = "BigQuery dataset name"
  value      = google_bigquery_dataset.dataset.name
}

output "table_ids" {
  description = "Map of table IDs"
  value = { for name, table in google_bigquery_table.tables : name => table.table_id }
}

output "table_names" {
  description = "Map of table names"
  value = { for name, table in google_bigquery_table.tables : name => table.name }
}