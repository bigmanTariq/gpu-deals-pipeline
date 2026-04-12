variable "project_id" {
  description = "The GCP project ID"
  type        = string
}

variable "region" {
  description = "The GCP region"
  type        = string
  default     = "us-central1"
}

variable "dataset_name" {
  description = "BigQuery dataset name"
  type        = string
  default     = "supply_chain"
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

variable "service_account_email" {
  description = "Service account email for dataset access"
  type        = string
  default     = ""
}

variable "tables" {
  description = "Map of table configurations"
  type = map(object({
    schema : optional(list(object({
      name : string
      type : string
      mode : string
      description : optional(string)
    })))
    time_partitioning : optional(object({
      type : string
      field : string
    }))
    clustering : optional(list(string))
  }))
  default = {
    flights_bronze = {
      schema = [
        { name = "icao24", type = "STRING", mode = "NULLABLE" },
        { name = "callsign", type = "STRING", mode = "NULLABLE" },
        { name = "longitude", type = "FLOAT", mode = "NULLABLE" },
        { name = "latitude", type = "FLOAT", mode = "NULLABLE" },
        { name = "departure_airport", type = "STRING", mode = "NULLABLE" },
        { name = "arrival_airport", type = "STRING", mode = "NULLABLE" },
        { name = "flight_status", type = "STRING", mode = "NULLABLE" },
        { name = "delay_minutes", type = "INTEGER", mode = "NULLABLE" },
        { name = "ingestion_timestamp", type = "TIMESTAMP", mode = "REQUIRED" }
      ]
      time_partitioning = { type = "DAY", field = "ingestion_timestamp" }
    }
    flights_silver = {
      schema = [
        { name = "flight_id", type = "STRING", mode = "REQUIRED" },
        { name = "origin_city", type = "STRING", mode = "NULLABLE" },
        { name = "destination_city", type = "STRING", mode = "NULLABLE" },
        { name = "departure_delay", type = "INTEGER", mode = "NULLABLE" },
        { name = "arrival_delay", type = "INTEGER", mode = "NULLABLE" },
        { name = "flight_status", type = "STRING", mode = "NULLABLE" },
        { name = "processing_date", type = "DATE", mode = "REQUIRED" }
      ]
      time_partitioning = { type = "DAY", field = "processing_date" }
    }
    flights_gold = {
      schema = [
        { name = "date", type = "DATE", mode = "REQUIRED" },
        { name = "origin_city", type = "STRING", mode = "REQUIRED" },
        { name = "destination_city", type = "STRING", mode = "REQUIRED" },
        { name = "total_flights", type = "INTEGER", mode = "NULLABLE" },
        { name = "on_time_rate", type = "FLOAT", mode = "NULLABLE" },
        { name = "average_delay_minutes", type = "FLOAT", mode = "NULLABLE" }
      ]
      time_partitioning = { type = "DAY", field = "date" }
      clustering = ["origin_city", "destination_city"]
    }
    weather_bronze = {
      schema = [
        { name = "city", type = "STRING", mode = "NULLABLE" },
        { name = "temperature", type = "FLOAT", mode = "NULLABLE" },
        { name = "precipitation", type = "FLOAT", mode = "NULLABLE" },
        { name = "wind_speed", type = "FLOAT", mode = "NULLABLE" },
        { name = "ingestion_timestamp", type = "TIMESTAMP", mode = "REQUIRED" }
      ]
      time_partitioning = { type = "DAY", field = "ingestion_timestamp" }
    }
    weather_silver = {
      schema = [
        { name = "weather_id", type = "STRING", mode = "REQUIRED" },
        { name = "city", type = "STRING", mode = "NULLABLE" },
        { name = "weather_date", type = "DATE", mode = "NULLABLE" },
        { name = "weather_type", type = "STRING", mode = "NULLABLE" },
        { name = "severity", type = "STRING", mode = "NULLABLE" }
      ]
      time_partitioning = { type = "DAY", field = "weather_date" }
    }
    weather_gold = {
      schema = [
        { name = "date", type = "DATE", mode = "REQUIRED" },
        { name = "city", type = "STRING", mode = "REQUIRED" },
        { name = "weather_type", type = "STRING", mode = "NULLABLE" },
        { name = "severity", type = "STRING", mode = "NULLABLE" },
        { name = "flight_operations_impact", type = "FLOAT", mode = "NULLABLE" }
      ]
      time_partitioning = { type = "DAY", field = "date" }
      clustering = ["city", "weather_type"]
    }
    deliveries_silver = {
      schema = [
        { name = "delivery_id", type = "STRING", mode = "REQUIRED" },
        { name = "origin_city", type = "STRING", mode = "NULLABLE" },
        { name = "destination_city", type = "STRING", mode = "NULLABLE" },
        { name = "transit_time_days", type = "INTEGER", mode = "NULLABLE" },
        { name = "delay_days", type = "INTEGER", mode = "NULLABLE" },
        { name = "delivery_status", type = "STRING", mode = "NULLABLE" }
      ]
      time_partitioning = { type = "DAY", field = "delivery_date" }
    }
    city_risk_scores = {
      schema = [
        { name = "risk_date", type = "DATE", mode = "REQUIRED" },
        { name = "city", type = "STRING", mode = "REQUIRED" },
        { name = "risk_level", type = "STRING", mode = "NULLABLE" },
        { name = "risk_score", type = "FLOAT", mode = "NULLABLE" },
        { name = "weather_severity", type = "STRING", mode = "NULLABLE" }
      ]
      time_partitioning = { type = "DAY", field = "risk_date" }
      clustering = ["city", "risk_level"]
    }
    supply_chain_risk = {
      schema = [
        { name = "event_id", type = "STRING", mode = "REQUIRED" },
        { name = "event_timestamp", type = "TIMESTAMP", mode = "REQUIRED" },
        { name = "city", type = "STRING", mode = "NULLABLE" },
        { name = "risk_level", type = "STRING", mode = "NULLABLE" },
        { name = "risk_score", type = "FLOAT", mode = "NULLABLE" },
        { name = "description", type = "STRING", mode = "NULLABLE" }
      ]
      time_partitioning = { type = "HOUR", field = "event_timestamp" }
      clustering = ["risk_level", "city"]
    }
    impact_predictions = {
      schema = [
        { name = "prediction_id", type = "STRING", mode = "REQUIRED" },
        { name = "prediction_date", type = "DATE", mode = "REQUIRED" },
        { name = "origin_city", type = "STRING", mode = "NULLABLE" },
        { name = "destination_city", type = "STRING", mode = "NULLABLE" },
        { name = "predicted_delay_hours", type = "FLOAT", mode = "NULLABLE" },
        { name = "confidence_score", type = "FLOAT", mode = "NULLABLE" }
      ]
      time_partitioning = { type = "DAY", field = "prediction_date" }
    }
    anomalies = {
      schema = [
        { name = "anomaly_id", type = "STRING", mode = "REQUIRED" },
        { name = "detection_timestamp", type = "TIMESTAMP", mode = "REQUIRED" },
        { name = "anomaly_type", type = "STRING", mode = "NULLABLE" },
        { name = "severity", type = "STRING", mode = "NULLABLE" },
        { name = "city", type = "STRING", mode = "NULLABLE" },
        { name = "description", type = "STRING", mode = "NULLABLE" }
      ]
      time_partitioning = { type = "HOUR", field = "detection_timestamp" }
      clustering = ["anomaly_type", "severity"]
    }
  }
}