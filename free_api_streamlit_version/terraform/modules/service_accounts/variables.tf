variable "project_id" {
  description = "The GCP project ID"
  type        = string
}

variable "service_account_id" {
  description = "Base service account ID"
  type        = string
  default     = "supply-chain-pipeline"
}

variable "service_accounts" {
  description = "Map of service accounts to create"
  type = map(object({
    display_name : string
    description : string
  }))
  default = {
    pipeline = {
      display_name = "Supply Chain Pipeline Service Account"
      description = "Service account for supply chain data pipeline operations"
    }
    dataflow = {
      display_name = "Dataflow Service Account"
      description = "Service account for Dataflow jobs"
    }
    dataproc = {
      display_name = "Dataproc Service Account"
      description = "Service account for Dataproc cluster"
    }
  }
}