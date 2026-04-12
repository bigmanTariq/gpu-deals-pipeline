# Global Logistics & "The Broken Link" - Design Document

## A Sequential Design Journey

This document traces the complete thought process and implementation decisions for building a modern, enterprise-grade supply chain risk monitoring pipeline. Each section explains the choice, the reasoning, and how it connects to data engineering best practices.

---

## Phase 1: Conceptual Foundation

### The Business Problem

Before writing any code, I anchored the solution in a real-world business challenge:
- **Goal**: Track global flight/shipping delays and predict downstream impact on deliveries
- **Analogy**: "A storm in Chicago delays packages in New York by 14 hours"
- **Target Users**: Logistics companies (Amazon, FedEx, Maersk), supply chain managers

### The "Digital Twin" Concept

I designed this as a **Digital Twin** of the global supply chain—not just data movement, but a virtual replica enabling:
- **Simulation**: What-if scenarios ("What if Chicago O'Hare closes for 6 hours?")
- **Prediction**: ML-based delay propagation modeling
- **Real-time response**: Anomaly detection within minutes

### Why This Architecture Wins

A Digital Twin demonstrates **data modeling skills** beyond ETL:
- Domain understanding (logistics, aviation, weather)
- Multi-source ingestion (streaming + batch)
- Metric computation (risk scores, impact factors)
- Visualization for decision-makers

---

## Phase 2: Technology Stack Selection

### Selected Stack

| Layer | Technology | Decision Rationale |
|-------|-------------|---------------------|
| Cloud Provider | **Google Cloud Platform** | Managed services reduce ops burden |
| IaC | **Terraform** | Declarative, version-controlled infrastructure |
| Orchestration | **Kestra** | Modern, YAML-based workflows (simpler than Airflow) |
| Stream Processing | **PyFlink** | First-class Python support, real-time anomaly detection |
| Batch Processing | **PySpark + Dataproc** | Industry standard for large-scale analytics |
| Storage | **GCS + BigQuery** | Bronze/Silver/Gold medallion architecture |
| Transformation | **Bruin** | MCP-enabled SQL asset management |
| Dashboard | **Streamlit** | Python-native, interactive, noBI license needed |

### Why Not Alternatives?

- **Airflow/Cloud Composer**: Replaced with Kestra for simpler YAML workflows
- **Pure SQL/dbt**: Kept Bruin for MCP integration with AI agents
- **Looker/Tableau**: Replaced with Streamlit for free, Python-based customization
- **Kafka**: Using direct API ingestion (OpenSky) for simplicity; Kafka can be added

### Free API Strategy

| Data Source | Free Alternative | API Key Required? |
|-------------|-----------------|-------------------|
| Flight Tracking | OpenSky Network | No (basic tier) |
| Weather History | Open-Meteo | No |
| Weather Forecast | Open-Meteo | No |
| Airport Metadata | OurAirports.com | No (CSV downloads) |

This eliminates API costs for development/demo while maintaining enterprise-grade architecture.

---

## Phase 3: Infrastructure as Code (Terraform)

### Directory Structure

```
terraform/
├── main.tf              # Orchestrates all modules
├── variables.tf        # Input parameters
├── outputs.tf          # Cross-module outputs
├── providers.tf        # GCP provider config
├── modules/
│   ├── service_accounts/   # IAM identities
│   ├── vpc/               # Network isolation
│   ├── gcs/               # Storage buckets
│   ├── bigquery/          # Data warehouse
│   └── dataproc/          # Spark clusters
└── schemas/             # BigQuery table definitions
```

### Module Design Decisions

**1. Service Accounts (3-tier)**
```
pipeline  → daily operations
dataflow  → streaming jobs
dataproc  → batch jobs
```
- **Why**: Principle of least privilege; each job has minimal permissions

**2. VPC with Subnet**
- **Why**: Dataproc requires VPC; enables private communication between nodes
- **Config**: Primary CIDR (10.0.0.0/16) + secondary for Dataproc (172.16.0.0/20)

**3. GCS Buckets (4-tier)**
```
raw/       → Bronze (raw OpenSky/weather data)
processed → Silver (enriched data)  
staging/   → Temporary artifacts
logs/      → Pipeline diagnostics
```
- **Why**: Medallion architecture; each tier has different retention policies

**4. BigQuery Tables (11 tables)**
```
flights_bronze/silver/gold   → Flight data lifecycle
weather_bronze/silver/gold → Weather data lifecycle
deliveries_silver          → Delivery records
city_risk_scores           → Aggregated risk by city
supply_chain_risk          → Real-time risk events
impact_predictions        → ML predictions
anomalies                 → Detected anomalies
```
- **Why**: Star schema design; separate fact/dimension tables for analytics

### Schema Design

Each schema includes:
- **Partitioning**: By date for query performance and cost optimization
- **Clustering**: By frequently-filtered columns (city, risk_level)
- **Description**: For data catalog integration

---

## Phase 4: Orchestration (Kestra)

### Flow Design

| Flow | Schedule | Purpose |
|------|----------|---------|
| `01-ingest-flight-data` | `*/5 * * * *` | Every 5 min from OpenSky |
| `02-ingest-weather-data` | `0 6 * * *` | Daily historical weather |
| `03-detect-anomalies` | `*/10 * * * *` | Every 10 min analysis |
| `04-transform-silver` | `0 */4 * * *` | Every 4 hours |
| `05-batch-analytics` | `0 2 * * *` | Daily ML training |

### Why Kestra Over Airflow?

1. **YAML-native**: Flows are declarative, no Python required
2. **Built-in scheduling**: No external scheduler needed
3. **Integrated plugins**: GCP connectors out-of-the-box
4. **Lighter weight**: Runs on less resources than full Airflow

### Event-Driven Architecture

```
OpenSky API → Kestra → GCS (Bronze) → Kestra → BigQuery (Silver)
                                     ↓
                              PyFlink (Anomalies) → BigQuery (Alerts)
```

---

## Phase 5: Stream Processing (PyFlink)

### Job: Anomaly Detector

**Purpose**: Real-time detection of unusual patterns in flight data

**Algorithm**:
```
Sliding Window (60 min) →
  Per-airport metrics →
    Cancellation rate > 20% → ALERT
    Average delay > 60 min → ALERT
```

**Key Code Patterns**:
- `from_source()` - Direct API ingestion
- `.process_element()` - Stateful processing
- `ValueState` - Window state management

### Why Sliding Window?

- **Anomaly detection requires context**: A single cancellation means nothing; 20% in an hour is critical
- **Stateful processing**: Flink maintains counts per airport across events
- **Sub-minute latency**: Streaming vs batch for real-time alerting

### Job: Data Enricher

**Purpose**: Add city/region metadata to raw flights

**Pattern**:
```
Input (raw flight) → Lookup Airport → Add metadata → Output (Bronze)
```

- **Why**: Enrich before storage; enables downstream queries on city names, not just airport codes

---

## Phase 6: Batch Processing (PySpark)

### Job: Weather Analyzer

**Purpose**: Historical weather pattern analysis with impact scoring

**Transformations**:
```
Raw Weather →
  Categorize (clear/rain/snow/fog) →
  Calculate severity (low/medium/high/critical) →
  Score flight_impact (0-1) →
  Score delivery_impact (0-1)
```

**Impact Formulas**:
```python
flight_impact = 0.0
if wind > 20: flight_impact += 0.4
if precip > 50: flight_impact += 0.4
# ... normalized to [0, 1]
```

**Why Quantized Scores?**
- **Dashboards**: Easier to visualize than raw numbers
- **Thresholding**: "Impact > 0.7" triggers alerts
- **Machine learning**: Normalized features train better

### Job: Delay Predictor

**Purpose**: ML-based prediction of downstream delays

**Core Algorithm**:
```python
predicted_delay = origin_delay × distance_factor × weather_factor / congestion
```

**Key Insight**: "Storm in Chicago affects NYC deliveries"
- Origin delay (Chicago) propagates to destination (NYC)
- Distance factor: longer routes = more propagation
- Weather impact amplifies delay

**ML Pipeline**:
- `VectorAssembler` → Feature creation
- `GBTRegressor` → Gradient boosting for regression
- `Pipeline` → End-to-end workflow

### Why GBT Over Linear Regression?

- **Non-linear relationships**: Weather impact isn't linear (heavy rain = exponentially worse)
- **Feature importance**: Identifies which factors drive delays
- **Robust**: Handles missing data better than neural networks

---

## Phase 7: Data Transformation (Bruin)

### Asset Design

| Asset | Materialization | Purpose |
|-------|------------------|---------|
| `flights_bronze.sql` | Table | Raw flight data |
| `weather_silver.sql` | Table | Enriched weather |
| `anomalies.sql` | Table | Active anomalies |
| `city_risk_scores.sql` | Table | Risk aggregation |
| `risk_dashboard.sql` | View | Streamlit-ready |

### Bruin-Specific Features

**1. YAML Metadata Block**
```sql
/* @bruin
name: flights_bronze
materialization:
  type: table
@bruin */
```

**Why Embedded?**
- Self-documenting: Schema lives with the query
- Version control: Track changes alongside code
- Validation: Bruin validates before execution

**2. Macro Integration**
```sql
{{ date_range('orders', 'created_at', '2024-01-01', '2024-12-31') }}
```

**Why Macros?**
- Reusability: Common patterns in one place
- Consistency: Same logic across assets
- Maintainability: Change once, propagate everywhere

### MCP Integration

Bruin's MCP enables AI agents to:
- Query BigQuery directly
- Compare tables between environments
- Trigger pipeline runs
- Validate data quality

```bash
# AI can ask:
"Run the city_risk_scores.sql asset and show me top 10 cities"
```

---

## Phase 8: Dashboard (Streamlit)

### Design Principles

**1. Interactive over Static**
- Not pre-rendered PDFs
- Real-time filters and drill-down
- User controls refresh rate

**2. Demo-First Development**
- Auto-generates realistic data if BigQuery unavailable
- Enables local testing without GCP credentials

**3. Multiple Visualization Layers**
- **Map**: pydeck for geographic risk display
- **Charts**: Plotly for trends (interactive tooltips)
- **Tables**: Streamlit dataframes with sorting/filtering

### Components

| Component | Library | Purpose |
|-----------|---------|---------|
| Risk Map | pydeck | Geographic visualization |
| Risk Bars | Plotly | Comparative analysis |
| Anomaly Feed | Streamlit | Real-time alerts |
| Trends | Plotly | Historical patterns |

### Why Plotly over Static Charts?

- **Interactivity**: Hover, zoom, pan
- **Export**: Users can download PNG/SVG
- **Updates**: Code-free chart updates via Streamlit

### Why pydeck for Maps?

- **WebGL**: Handles more points than folium
- **3D**: Supports pitch/rotate for airport density
- **Mapbox integration**: Professional basemaps

---

## Phase 9: Cost Optimization

### Free Tier Maximization

| Resource | Free Allocation | Cost-Saving Strategy |
|----------|-----------------|----------------------|
| OpenSky | Unlimited | Direct HTTP, no Kafka |
| Open-Meteo | 1,000/day | Batch historical, not real-time |
| BigQuery | 1TB/mo | Partitioned queries |
| GCS | 5GB | Lifecycle policies (90 days raw) |
| Streamlit | 1 app free | Single Cloud Run instance |

### Estimated Monthly Cost

| Component | Cost |
|-----------|------|
| Dataproc (dev cluster, intermittent) | ~$10-20 |
| Cloud Run (Streamlit) | ~$5-10 |
| BigQuery (small queries) | ~$0-5 |
| GCS (minimal storage) | ~$0-1 |
| **Total** | **~$15-35/month** |

---

## Phase 10: Modern Data Pipeline Alignment

### How This Project Reflects Modern Best Practices

| Modern Practice | Implementation |
|-----------------|-----------------|
| **Lakehouse Architecture** | GCS (Lake) + BigQuery (House) |
| **Medallion Architecture** | Bronze/Silver/Gold with dbt/Bruin |
| **DataOps** | Kestra for orchestration + CI/CD ready |
| **MLOps** | Spark ML with model versioning |
| **Reverse ETL** | BigQuery → Streamlit dashboard |
| **Data Mesh** | Logical domain separation (flights/weather/deliveries) |
| **Shift-Left Testing** | Bruin validates assets before run |
| **IaC** | Terraform for all infrastructure |
| **GitOps** | All code in version control |

### Data Flow Diagram

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   OpenSky   │────▶│   PyFlink   │────▶│   GCS       │
│   (Free)   │     │ (Streaming)│     │  Bronze    │
└─────────────┘     └─────────────┘     └─────────────┘
                                            │
                                            ▼
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│  Open-Meteo │────▶│   PySpark  │────▶│  BigQuery  │
│   (Free)   │     │  (Batch)   │     │   Silver   │
└─────────────┘     └─────────────┘     └─────────────┘
                                            │
                                            ▼
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Bruin     │────▶│  BigQuery   │────▶│  Streamlit  │
│  (dbt-alt) │     │   Gold     │     │  Dashboard │
└─────────────┘     └─────────────┘     └─────────────┘
```

### Skills Demonstrated

This pipeline demonstrates core data engineering skills:

1. **Ingestion Design** - Multiple sources, streaming + batch
2. **Data Modeling** - Schema design, medallion architecture
3. **Transformation** - SQL (Bruin), Python (Spark/Flink)
4. **Orchestration** - Workflow scheduling (Kestra)
5. **Infrastructure** - Terraform, GCP services
6. **Visualization** - Interactive dashboards
7. **ML/Analytics** - Pattern detection, prediction
8. **Cost Optimization** - Free tiers, lifecycle policies

---

## Appendix: Quick Reference

### File Count by Layer

| Layer | Files | LOC |
|-------|-------|-----|
| Terraform | 20 | ~800 |
| Kestra | 6 | ~400 |
| Spark | 2 | ~350 |
| Flink | 2 | ~300 |
| Bruin | 12 | ~300 |
| Dashboard | 2 | ~470 |
| **Total** | **44** | **~2,620** |

### Execution Commands

```bash
# Infrastructure
cd terraform && terraform apply

# Orchestration
cd kestra/docker && docker-compose up -d

# Spark Jobs
spark-submit spark/jobs/weather_analyzer.py --input gs://... --output gs://...

# Flink Jobs
pyflink run flink/jobs/anomaly_detector.py --mode production

# Dashboard
cd dashboard && streamlit run streamlit_app.py
```

### Environment Variables

```bash
export GCP_PROJECT=your-project-id
export BQ_DATASET=supply_chain
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json
```

---

## Phase 11: Enterprise Refactoring (Decoupled Architecture)

### The Problem with Happy Path Ingestion

The original design had a critical flaw: **tight coupling**.
```
OpenSky API → PyFlink (direct HTTP poll) → If Flink fails, data is LOST
```

This "Happy Path" design fails when:
- PyFlink crashes → API data is not buffered
- Network issues → Data loss during retry
- Backpressure → API rate limits hit
- No visibility → Unknown data quality

### The Solution: Pub/Sub Buffer + Producer Pattern

**New Architecture**:
```
OpenSky API → Producer (poll every 5 min) → Pub/Sub Topic (buffered)
                                                      ↓
Flink Consumer (at its own pace) → Validated → GCS Bronze
                                                      ↓
                                              Dead Letter Queue
```

**Why This Works**:
1. **Decoupled**: Producer and consumer operate independently
2. **Buffered**: Data persists in Pub/Sub if consumer fails
3. **Replayable**: Unacked messages can be replayed
4. **Scalable**: Multiple producers/consumers possible
5. **Observable**: Structured logging tracks every step

---

## Phase 12: Infrastructure Updates (Pub/Sub)

### New Terraform Module: pubsub

| Resource | Configuration |
|----------|----------------|
| Topics | flights, weather, anomalies, dead_letter |
| Subscriptions | flights_consumer, weather_consumer, anomalies_consumer |
| Retention | 24h (flights), 7 days (weather/anomalies) |

### Topic Design

| Topic | Purpose | Retention | Rate |
|-------|---------|-----------|------|
| `flights` | Raw OpenSky data | 24h | ~5MB/poll |
| `weather` | Open-Meteo data | 7 days | ~1MB/day |
| `anomalies` | Detected alerts | 7 days | Minimal |
| `dead_letter` | Failed messages | 5 days | Errors only |

### Free Tier Compliance

| Resource | Free Limit | Our Usage |
|-----------|-----------|-----------|
| Pub/Sub | 10GB/month | ~1-5MB/day (well under) |
| Topics | Unlimited | 4 topics |
| Subscriptions | Unlimited | 3 subscriptions |

---

## Phase 13: Producer Implementation

### OpenSky Producer

**Responsibilities**:
1. Poll OpenSky API every 5 minutes
2. Validate records with Pydantic
3. Publish to `flights` topic
4. Dead-letter invalid records
5. Log structured metrics

**Code Pattern**:
```python
def run_producer(interval_seconds=300):
    while running:
        result = fetch_opensky_data()
        validation_result = validate_flight_records(result["data"])
        
        # Publish valid
        for record in validation_result.records:
            publisher.publish(topic_path, message)
        
        # Log metrics
        logger.log_latency("fetch", start_time, len(records))
        logger.log_api_success("fetch", success_count, total_count)
```

### Weather Producer

**Responsibilities**:
1. Poll Open-Meteo for 10 major logistics hubs
2. Daily fetch (historical, 7-day lookback)
3. Validate and publish to `weather` topic

---

## Phase 14: Schema Validation

### Pydantic Models

**OpenSkyFlight Schema**:
```python
class OpenSkyFlight(BaseModel):
    icao24: str = Field(min_length=6, max_length=6)
    callsign: Optional[str] = Field(max_length=10)
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    departure_airport: Optional[str] = Field(max_length=4)
    arrival_airport: Optional[str] = Field(max_length=4)
    ingestion_timestamp: str
```

**Validation Workflow**:
```
Raw Record → Pydantic Validation → Valid? 
                                              ↓
                              Yes           No
                               ↓          ↓
                         Publish    Dead Letter + Log Error
```

### Why Pydantic Over Great Expectations?

- **Lightweight**: No external dependencies
- **Fast**: Pure Python, no JVM
- **Embedded**: Schema lives with code
- **Sufficient**: We validate at ingestion, not transformation

---

## Phase 15: Observability (Structured Logging)

### Metrics Tracked

| Metric | Purpose | Log Field |
|--------|---------|----------|
| `record_latency` | Time from API to Pub/Sub | `metrics.latency_ms` |
| `api_success_rate` | % successful API calls | `metrics.api_success_rate` |
| `valid_count` | Validated records | `metrics.valid_count` |
| `error_count` | Validation errors | `metrics.error_count` |

### Cloud Logging Structure

```json
{
  "timestamp": "2026-04-12T10:00:00Z",
  "severity": "INFO",
  "component": "open_sky_producer",
  "operation": "fetch_flights",
  "message": "Completed fetch_flights",
  "metrics": {
    "latency_ms": 2500.0,
    "api_success_rate": 0.98,
    "record_count": 150
  }
}
```

### Why Structured Logging?

1. **Queryable**: Filter by component, operation, severity
2. **Alertable**: Metrics can trigger Cloud Monitoring alerts
3. **Debuggable**: Trace ID correlates across services
4. **Billable**: More efficient than unstructured logs

---

## Phase 16: Service Account Architecture (PoLP)

### Three-Tier Identity

| Account | Purpose | Roles |
|--------|---------|-------|
| `supply-chain-pipeline` | Producer runs | pubsub.publisher, bigquery.dataEditor, storage.objectAdmin |
| `supply-chain-dataflow` | PyFlink streaming | pubsub.subscriber, bigquery.dataEditor, dataflow.worker |
| `supply-chain-dataproc` | PySpark batch | dataproc.worker, bigquery.dataEditor, storage.objectAdmin |

### Why Separate Accounts?

1. **Least Privilege**: Each job has only needed permissions
2. **Fault Isolation**: Compromised account = limited damage
3. **Audit Trail**: Identity visible in logs
4. **Rotation**: Can rotate keys independently

---

## Phase 17: Updated Data Flow

### Architecture Diagram (v2)

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   OpenSky   │────▶│  Producer   │────▶│  Pub/Sub   │
│   (Free)   │     │ (Python)    │     │  (Buffer)  │
└─────────────┘     └─────────────┘     └─────────────┘
                                            │
                                            ▼
                                  ┌─────────────────┐
                                  │ Dead Letter Queue │
                                  │  (Invalid msgs)  │
                                  └─────────────────┘
                                            │
                                            ▼
                    ┌─────────────┐     ┌─────────────┐
                    │  PyFlink    │────▶│    GCS      │
                    │  Consumer  │     │   Bronze    │
                    └─────────────┘     └─────────────┘
```

### Flow Sequence

1. **Producer**: Poll OpenSky → Validate → Publish to `flights` topic
2. **Pub/Sub**: Buffer (24h retention)
3. **Consumer**: Pull from subscription → Enrich → Detect anomalies
4. **Output**: Write to GCS Bronze + BigQuery Silver
5. **Dead Letter**: Invalid records captured separately

---

## Phase 18: Files Added/Modified

### New Files (Enterprise Features)

```
common/
├── __init__.py                    # Module exports
├── logging_config.py              # Structured JSON logging
└── validator.py                 # Pydantic schemas

producer/
├── open_sky_producer.py            # OpenSky → Pub/Sub
├── weather_producer.py         # Open-Meteo → Pub/Sub
└── requirements.txt           # Dependencies

terraform/modules/pubsub/
├── main.tf                    # Topic/sub resources
├── variables.tf               # Configuration
└── outputs.tf                # Outputs
```

### Modified Files

```
flink/jobs/anomaly_detector.py  # Refactored to consume from Pub/Sub
terraform/main.tf             # Added pubsub module call
```

---

## Phase 19: Reliability Improvements

### What Was Fixed

| Issue | Happy Path | Enterprise (v2) |
|-------|------------|-----------------|
| Data Loss on Failure | LOST | Buffered in Pub/Sub |
| No Validation | Blind trust | Pydantic validation |
| No Visibility | Guess | Structured logging |
| Tight Coupling | Direct poll | Decoupled via topic |
| Single Point | API direct | Buffered + replayable |

### New Capabilities

1. **Exactly-Once**: Checkpointed Flink state
2. **Replay**: Pull from checkpoint or dead letter
3. **Validation**: Invalid records don't pollute pipeline
4. **Monitoring**: Latency and success rate tracked
5. **Isolation**: Producer failure ≠ consumer failure

---

## Appendix: Quick Reference

### File Count by Feature

| Feature | Files | LOC |
|---------|-------|-----|
| Terraform (v2) | 23 | ~900 |
| Producers | 2 | ~400 |
| Validation | 1 | ~200 |
| Logging | 1 | ~150 |
| **New Total** | **~27** | **~1,650** |

### Commands (v2)

```bash
# Deploy infrastructure (includes Pub/Sub)
cd terraform && terraform apply

# Run producer (local or Cloud Function)
python producer/open_sky_producer.py --project_id $PROJECT --interval 300

# Run Flink consumer
pyflink run flink/jobs/anomaly_detector.py \
  --project_id $PROJECT \
  --subscription flights_consumer \
  --mode production
```

### Environment Variables (v2)

```bash
export GCP_PROJECT=your-project-id
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json
export BQ_DATASET=supply_chain
# No longer need direct API access - uses service account!
```

---

*Generated: April 2026 (Updated)*
*Project: Global Logistics Supply Chain Pipeline (v2)*
*Stack: Terraform, GCP, Pub/Sub, GCS, BigQuery, PyFlink, PySpark, Bruin, Streamlit*
*Key Update: Decoupled architecture with Pub/Sub buffer & observability*