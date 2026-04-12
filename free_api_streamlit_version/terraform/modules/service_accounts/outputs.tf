output "service_accounts" {
  description = "Map of service account emails"
  value     = { for name, acc in google_service_account.accounts : name => acc.email }
}

output "pipeline_email" {
  description = "Pipeline service account email"
  value     = google_service_account.accounts["pipeline"].email
}

output "dataflow_email" {
  description = "Dataflow service account email"
  value     = google_service_account.accounts["dataflow"].email
}

output "dataproc_email" {
  description = "Dataproc service account email"
  value     = google_service_account.accounts["dataproc"].email
}