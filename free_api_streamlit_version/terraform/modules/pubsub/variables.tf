variable "project_id" {
  description = "The GCP project ID"
  type        = string
}

variable "environment" {
  description = "Environment name"
  type        = string
  default     = "dev"
}

variable "producer_service_account" {
  description = "Service account that publishes to Pub/Sub"
  type        = string
}

variable "consumer_service_account" {
  description = "Service account that consumes from Pub/Sub"
  type        = string
}

variable "topic_names" {
  description = "Map of Pub/Sub topic configurations"
  type = map(object({
    description : string
    message_retention_duration : optional(string, "86400s")
  }))
  default = {
    flights = {
      description = "Ingested flight data from OpenSky"
      message_retention_duration = "86400s"
    }
    weather = {
      description = "Weather data from Open-Meteo"
      message_retention_duration = "604800s"
    }
    anomalies = {
      description = "Detected anomalies stream"
      message_retention_duration = "604800s"
    }
    dead_letter = {
      description = "Failed message dead letter queue"
      message_retention_duration = "432000s"
    }
  }
}

variable "subscription_configs" {
  description = "Map of subscription configurations"
  type = map(object({
    topic_key : string
    ack_deadline_seconds : optional(number, 60)
    minimum_backoff : optional(string, "10s")
    maximum_backoff : optional(string, "600s")
    max_delivery_attempts : optional(number, 5)
  }))
  default = {
    flights_consumer = {
      topic_key = "flights"
      ack_deadline_seconds = 60
      max_delivery_attempts = 5
    }
    weather_consumer = {
      topic_key = "weather"
      ack_deadline_seconds = 60
      max_delivery_attempts = 5
    }
    anomalies_consumer = {
      topic_key = "anomalies"
      ack_deadline_seconds = 30
    }
  }
}