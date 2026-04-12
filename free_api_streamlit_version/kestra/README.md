# Kestra Orchestration Flows

This directory contains Kestra workflow definitions for orchestrating the supply chain pipeline.

## Overview

Kestra is used as the orchestration layer instead of Airflow/Cloud Composer for:
- Simplified YAML-based flow definitions
- Built-in scheduling and triggers
- Integrated GCP plugins
- Real-time monitoring UI
- Lower resource footprint

## Flows

| Flow | Tier | Schedule | Description |
|------|------|----------|-------------|
| `01-ingest-flight-data.yml` | Streaming | Every 5 min | Ingest flight data from OpenSky API |
| `02-ingest-weather-data.yml` | Batch | Daily 6 AM | Fetch historical weather from Open-Meteo |
| `03-detect-anomalies.yml` | Streaming | Every 10 min | Detect flight anomalies |
| `04-transform-silver.yml` | Batch | Every 4 hours | Transform Bronze to Silver |
| `05-batch-analytics.yml` | Batch | Daily 2 AM | Run Spark analytics |

## Quick Start

### Local Development

```bash
# Start Kestra with Docker
cd kestra/docker
docker-compose up -d

# Access Kestra UI
open http://localhost:8080

# Upload flows via UI or CLI
kestra flows apply -f 01-ingest-flight-data.yml
kestra flows apply -f 02-ingest-weather-data.yml
```

### Required Secrets

Configure these in Kestra UI or via CLI:

```
gcp_project: your-gcp-project-id
gcs_bucket: your-supply-chain-bucket
bq_dataset: supply_chain
dataproc_cluster: supply-chain-cluster
slack_webhook: your-slack-webhook-url (optional)
dashboard_url: https://your-dashboard-url
```

### GCP Setup

Kestra can authenticate to GCP via:
1. Service account JSON file
2. Application Default Credentials (ADC)
3. Kestra secrets

For production, use Workload Identity.

## Flow Details

### 01-ingest-flight-data

- **Source**: OpenSky Network API (free)
- **Output**: GCS Bronze layer (Parquet)
- **Frequency**: Every 5 minutes
- **Data**: Real-time aircraft states

### 02-ingest-weather-data

- **Source**: Open-Meteo Archive API (free)
- **Output**: GCS weather data
- **Frequency**: Daily
- **Cities**: Top 10 logistics hubs

### 03-detect-anomalies

- **Input**: Flight data from GCS
- **Output**: BigQuery anomalies table
- **Logic**: Sliding window analysis
- **Thresholds**:
  - Cancellation rate > 20%
  - Average delay > 60 minutes

### 04-transform-silver

- **Input**: Bronze layer data
- **Output**: BigQuery Silver tables
- **Transformations**:
  - Airport metadata enrichment
  - City/country mapping
  - Weather categorization

### 05-batch-analytics

- **Input**: Silver layer data
- **Output**: Gold layer + risk scores
- **Jobs**: Weather analysis, delay prediction
- **Destination**: BigQuery + Streamlit

## Monitoring

Access Kestra UI at `http://localhost:8080` to:
- View flow execution history
- Monitor real-time status
- Retry failed tasks
- View logs and outputs

## Troubleshooting

### Flow fails to connect to GCP

1. Verify service account has required roles
2. Check ADC: `gcloud auth application-default login`
3. Verify bucket and dataset exist

### Spark jobs fail

1. Check Dataproc cluster is running
2. Verify JAR files uploaded to GCS
3. Check Spark config in flow

### Data not appearing in BigQuery

1. Check GCS upload succeeded
2. Verify BigQuery table schema matches data
3. Check IAM permissions

## Production Deployment

### Helm Chart (Kubernetes)

```bash
helm repo add kestra https://kestra.io/helm
helm install kestra kestra/kestra \
  --set web.host=0.0.0.0 \
  --set repository.driver=H2 \
  --namespace kestra
```

### GCP Cloud Run

```bash
gcloud run deploy kestra \
  --image kestra/kestra:latest \
  --platform managed \
  --region us-central1
```

## Extending Flows

Add custom flows in `flows/` directory:

```yaml
id: my-custom-flow
namespace: supply.chain

tasks:
  - id: my-task
    type: io.kestra.plugin.scripts.python.Script
    script: |
      print("Hello from custom flow!")
```

Apply:
```bash
kestra flows apply -f flows/my-custom-flow.yml
```