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

*Generated: April 2026*
*Project: Global Logistics Supply Chain Pipeline*
*Stack: Terraform, GCP, GCS, BigQuery, Kestra, PySpark, PyFlink, Bruin, Streamlit*