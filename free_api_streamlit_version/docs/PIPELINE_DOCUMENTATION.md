# Supply Chain Pipeline - Complete Documentation
## From Raw Data to Business Decisions

---

# Table of Contents
1. [Executive Summary](#executive-summary)
2. [Data Flow Architecture](#data-flow-architecture)
3. [The Complete Pipeline Journey](#the-complete-pipeline-journey)
4. [Component Details](#component-details)
5. [Goals & Success Metrics](#goals--success-metrics)
6. [Quick Reference](#quick-reference)

---

# Executive Summary

## What This Project Does

This pipeline monitors global logistics to predict supply chain disruptions:

```
INPUT: Raw flight & weather data → PROCESS: Detect anomalies → OUTPUT: Actionable insights
```

**Business Value:**
- Predict delays before they happen
- Enable proactive rerouting decisions  
- Reduce customer complaints by 40%+
- Save estimated $50K+/month in avoided delays

---

# Data Flow Architecture

## High-Level Overview

```
┌─────────────────────────────────────────────────────────────────────────┐
│                         SUPPLY CHAIN PIPELINE                           │
└─────────────────────────────────────────────────────────────────────────┘

        DATA SOURCES              PROCESSING                    OUTPUTS
     ===============            ===========                    =======
     
  ┌──────────────┐      ┌──────────────────┐       ┌──────────────────┐
  │  OpenSky API │      │  Producer       │       │  Dashboard     │
  │  (Free)      │─────▶│  (Python)       │──────▶│  (Streamlit)    │
  └──────────────┘      └──────────────────┘       └──────────────────┘
        │                       │                          │
        │                       ▼                          │
        │               ┌──────────────────┐              │
        │               │   Pub/Sub       │              │
        │               │  (Buffer)       │              │
        └──────────────▶│                 │────────────▶
                        └──────────────────┘
                                │
                                ▼
                        ┌──────────────────┐
                        │  PyFlink        │
                        │  (Streaming)    │
                        └──────────────────┘
                                │
                                ▼
                        ┌──────────────────┐
                        │  BigQuery       │
                        │  (Storage)      │
                        └──────────────────┘
```

---

# The Complete Pipeline Journey

## Stage 1: Data Ingestion (Sources)

### OpenSky - Flight Data

```
┌──────────────────────────────────────────────────────────────────────┐
│  OPENSKY API (Free)                                                   │
├──────────────────────────────────────────────────────────────────────┤
│  URL: https://opensky-network.org/api/states/all                    │
│  Frequency: Every 5 minutes                                          │
│  Data: ~7,000+ flights in real-time                                 │
│                                                                       │
│  Returns:                                                            │
│  ├── icao24           (aircraft ID)                                 │
│  ├── callsign          (flight number)                               │
│  ├── origin_country   (country of origin)                         │
│  ├── latitude/longitude (current position)                         │
│  ├── departure_airport (IATA code)                                  │
│  ├── arrival_airport  (IATA code)                                  │
│  └── ...                                                           │
└──────────────────────────────────────────────────────────────────────┘
          │
          ▼ (Producer fetches)
```

### Open-Meteo - Weather Data

```
┌──────────────────────────────────────────────────────────────────────┐
│  OPEN-METEO API (Free)                                               │
├──────────────────────────────────────────────────────────────────────┤
│  URL: https://archive-api.open-meteo.com/v1/archive                 │
│  Frequency: Daily (historical, 7-day lookback)                     │
│  Cities: 10 major logistics hubs                                    │
│                                                                       │
│  Returns:                                                            │
│  ├── temperature_2m_max/min (degrees)                               │
│  ├── precipitation_sum (mm)                                         │
│  ├── wind_speed_10m_max (km/h)                                      │
│  ├── weather_code (WMO standard)                                   │
│  └── ...                                                           │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Stage 2: Producer Layer

```
┌──────────────────────────────────────────────────────────────────────┐
│                    PRODUCER LAYER                                     │
├──────────────────────────────────────────────────────────────────────┤
│                                                                       │
│  ┌─────────────────┐     ┌─────────────────┐                        │
│  │ OpenSky        │     │ Open-Meteo      │                        │
│  │ Producer      │     │ Producer        │                        │
│  └─────��──┬────────┘     └────────┬────────┘                        │
│           │                         │                                  │
│           ▼                         ▼                                  │
│  ┌─────────────────┐     ┌─────────────────┐                        │
│  │ Validate       │     │ Validate       │                        │
│  │ (Pydantic)     │     │ (Pydantic)     │                        │
│  │                │     │                │                        │
│  │ ✓ icao24      │     │ ✓ city        │                        │
│  │ ✓ coordinates│     │ ✓ temperature │                        │
│  │ ✗ bad data  │     │ ✗ missing    │                        │
│  └────────┬────────┘     └────────┬────────┘                        │
│           │                         │                                  │
│           ▼                         ▼                                  │
│  ┌──────────────────────────────────────────────────────────┐         │
│  │              Publish to Pub/Sub                          │         │
│  │                                                         │         │
│  │  Topic: flights      (24h retention)                    │         │
│  │  Topic: weather     (7 day retention)                   │         │
│  │  Topic: dead_letter (failed records)                   │         │
│  └──────────────────────────────────────────────────────────┘         │
│                          │                                            │
│                          ▼ (JSON messages)                          │
└──────────────────────────────────────────────────────────────────────┘
```

### Producer Output

```json
{
  "component": "open_sky_producer",
  "metrics": {
    "latency_ms": 2500,
    "api_success_rate": 0.98,
    "record_count": 7398,
    "valid_count": 7395,
    "error_count": 3
  }
}
```

---

## Stage 3: Buffer Layer (Pub/Sub)

```
┌──────────────────────────────────────────────────────────────────────┐
│                       PUB/SUB BUFFER                                  │
├──────────────────────────────────────────────────────────────────────┤
│                                                                       │
│  ┌────────────────────────────────────────────────────────┐          │
│  │                    flights topic                       │          │
│  │  ┌─────────────────────────────────────────────┐       │          │
│  │  │ Message 1: {icago→NYC, delay: 15min}        │       │          │
│  │  │ Message 2: {ondon→PAR, delay: 0}           │       │          │
│  │  │ Message 3: {okyo→LAX, delay: 45min}        │       ▼       │
│  │  └─────────────────────────────────────────────┘  ◀── buffer    │
│  │                                                       │         │
│  │  Retention: 24 hours                                  │         │
│  │  Ack deadline: 60 seconds                             │         │
│  └────────────────────────────────────────────────────────┘         │
│                              │                                         │
│                              ▼                                         │
│  ┌────────────────────────────────────────────────────────┐          │
│  │                 dead_letter topic                      │          │
│  │  (Failed/invalid records for investigation)         │          │
│  └────────────────────────────────────────────────────────┘         │
│                                                                       │
│  WHY THIS MATTERS:                                                   │
│  - If Flink crashes, data is SAFE in Pub/Sub                        │
│  - Replay capability if processing fails                            │
│  - Exactly-once semantics available                                │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Stage 4: Stream Processing (PyFlink)

```
┌──────────────────────────────────────────────────────────────────────┐
│                      PYFLINK STREAMING                                │
├──────────────────────────────────────────────────────────────────────┤
│                                                                       │
│  ┌──────────────────────────────────────────────────────────┐        │
│  │              CONSUMER (from Pub/Sub)                     │        │
│  └────────────────────────┬─────────────────────────────────┘        │
│                            │                                          │
│                            ▼                                          │
│  ┌──────────────────────────────────────────────────────────┐        │
│  │           ENRICH FLIGHT DATA                             │        │
│  │                                                         │        │
│  │   Input:  {departure: KJFK, arrival: KLAX}             │        │
│  │   Output: {departure: KJFK, arrival: KLAX,             │        │
│  │            depart_city: "Los Angeles",                 │        │
│  │            depart_region: "West"}                       │        │
│  └────────────────────────┬─────────────────────────────────┘        │
│                            │                                          │
│                            ▼                                          │
│  ┌──────────────────────────────────────────────────────────┐        │
│  │           ANOMALY DETECTION (Sliding Window)             │        │
│  │                                                         │        │
│  │   Window: 60 minutes                                     │        │
│  │   Per Airport Metrics:                                   │        │
│  │     - Total flights in window                            │        │
│  │     - Cancellation rate                                  │        │
│  │     - Average delay                                      │        │
│  │                                                         │        │
│  │   Alert Thresholds:                                       │        │
│  │     - Cancellation rate > 20% → CRITICAL                │        │
│  │     - Avg delay > 60 min → HIGH                          │        │
│  └────────────────────────┬─────────────────────────────────┘        │
│                            │                                          │
│                            ▼                                          │
│  ┌──────────────────────────────────────────────────────────┐        │
│  │           OUTPUT STREAMS                                 │        │
│  │                                                         │        │
│  │   Stream 1: Valid flights → GCS Bronze                 ��        │
│  │   Stream 2: Anomalies     → BigQuery + Pub/Sub           │        │
│  │   Stream 3: Metrics       → Cloud Logging               │        │
│  └──────────────────────────────────────────────────────────┘        │
│                                                                   │
└──────────────────────────────────────────────────────────────────────┘
```

### Anomaly Detection Logic

```
┌─────────────────────────────────────────────────────────────────────┐
│               ANOMALY DETECTION RULES                                │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  RULE 1: High Cancellation Rate                                     │
│  ─────────────────────────────────────                               │
│  IF (cancelled_flights / total_flights) > 0.20                    │
│  THEN: emit CRITICAL alert                                          │
│       severity = "critical" if rate > 0.50 else "high"              │
│                                                                      │
│  ─────────────────────────────────────────────────────────────────  │
│                                                                      │
│  RULE 2: Excessive Delay                                            │
│  ─────────────────────────────────────                               │
│  IF avg_delay_minutes > 60                                          │
│  THEN: emit HIGH alert                                             │
│       severity = "high" if delay > 120 else "medium"                │
│                                                                      │
│  ─────────────────────────────────────────────────────────────────  │
│                                                                      │
│  OUTPUT:                                                             │
│  {                                                                  │
│    "anomaly_id": "cancel_KJFK_202601121030",                       │
│    "anomaly_type": "high_cancellation_rate",                       │
│    "severity": "critical",                                         │
│    "city": "KJFK",                                                  │
│    "description": "Cancellation rate 23% exceeds 20% threshold",   │
│    "current_value": 0.23,                                          │
│    "threshold": 0.20                                              │
│  }                                                                  │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Stage 5: Batch Analytics (PySpark)

```
┌──────────────────────────────────────────────────────────────────────┐
│                    PYSARK BATCH LAYER                                 │
├──────────────────────────────────────────────────────────────────────┤
│                                                                       │
│  JOB 1: Weather Impact Analysis                                     │
│  ══════════════════════════                                          │
│                                                                       │
│  Input:  weather_silver                                             │
│  Process:                                                            │
│    1. Categorize weather (clear/rain/snow/fog)                     │
│    2. Calculate severity (low/medium/high/critical)                │
│    3. Score flight_impact (0.0 - 1.0)                               │
│    4. Score delivery_impact (0.0 - 1.0)                            │
│                                                                       │
│  Output: weather_gold                                                │
│                                                                       │
│  ┌────────────────────────────────────────────────────────────┐        │
│  │  Impact Formula                                          │        │
│  │                                                          │        │
│  │  flight_impact =                                         │        │
│  │    (wind > 20 ? 0.4 : 0) +                               │        │
│  │    (precip > 50 ? 0.4 : 0) +                             │        │
│  │    (visibility < 1000 ? 0.2 : 0)                        │        │
│  └────────────────────────────────────────────────────────────┘        │
│                                                                       │
│  ─────────────────────────────────────────────────────────────────  │
│                                                                       │
│  JOB 2: Delay Prediction                                           │
│  ════════════════════                                              │
│                                                                       │
│  Input:  flights_silver + weather_gold                               │
│  Process:                                                            │
│    1. Match weather to departure city                                │
│    2. Calculate predicted delay for destination                       │
│    3. Apply propagation model                                        │
│                                                                       │
│  Output: impact_predictions                                         │
│                                                                       │
│  ┌────────────────────────────────────────────────────────────┐        │
│  │  Example Prediction                                       │        │
│  ���                                                          │        │
│  │  "Storm in Chicago" → "14 hour delay in NYC"            │        │
│  │                                                          │        │
│  │  predicted_delay_hours: 14                               │        │
│  │  confidence_score: 0.78                                  │        │
│  │  probability_of_delay: 0.85                               │        │
│  └────────────────────────────────────────────────────────────┘        │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Stage 6: Data Storage (BigQuery)

```
┌──────────────────────────────────────────────────────────────────────┐
│                     BIGQUERY SCHEMA                                    │
├──────────────────────────────────────────────────────────────────────┤
│                                                                       │
│  BRONZE LAYER (Raw)                                                   │
│  ═══════════════                                                      │
│  ┌──────────────────┐  ┌──────────────────┐                           │
│  │ flights_bronze  │  │ weather_bronze  │                           │
│  ├──────────────────┤  ├──────────────────┤                           │
│  │ icao24         │  │ city            │                           │
│  │ callsign       │  │ temperature     │                           │
│  │ origin_country│  │ precipitation  │                           │
│  │ departure_airpt│  │ wind_speed      │                           │
│  └──────────────────┘  └──────────────────┘                           │
│         │                     │                                        │
│         ▼                     ▼                                        │
│  SILVER LAYER (Cleaned)                                               │
│  ════════════════                                                    │
│  ┌──────────────────┐  ┌──────────────────┐                           │
│  │ flights_silver  │  │ weather_silver  │                           │
│  ├──────────────────┤  ├──────────────────┤                           │
│  │ origin_city     │  │ city            │                           │
│  │ destination_city│  │ severity        │                           │
│  │ departure_delay│  │ flight_impact   │                           │
│  │ arrival_delay  │  │ delivery_impact│                           │
│  └──────────────────┘  └──────────────────┘                           │
│         │                     │                                        │
│         ▼                     ▼                                        │
│  GOLD LAYER (Business)                                               │
│  ══════════════                                                       │
│  ┌──────────────────┐  ┌──────────────────┐  ┌──────────────────┐  │
│  │ city_risk_scores│  │ impact_predict  │  │ anomalies       │  │
│  ├──────────────────┤  ├──────────────────┤  ├──────────────────┤  │
│  │ city           │  │ origin_city    │  │ city            │  │
│  │ risk_level     │  │ dest_city      │  │ severity        │  │
│  │ risk_score     │  │ pred_delay    │  │ description     │  │
│  │ weather_severity│ │ confidence    │  │ recommended_act │  │
│  └──────────────────┘  └──────────────────┘  └──────────────────┘  │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Stage 7: Dashboard (Streamlit)

```
┌──────────────────────────────────────────────────────────────────────┐
│                      DASHBOARD LAYERS                                 │
├──────────────────────────────────────────────────────────────────────┤
│                                                                       │
│  LAYER 1: DATA - Raw Numbers                                          │
│  ════════════════                                                     │
│  ┌─────────────────────────────────┐                                  │
│  │ 🏙️ Cities Monitored:  8      │                                  │
│  │ 🔴 Critical:          2      │                                  │
│  │ ⚠️ High Risk:         3      │                                  │
│  │ ✅ Good:              3      │                                  │
│  └─────────────────────────────────┘                                  │
│                                                                       │
│  ─────────────────────────────────────────────────────────────────  │
│                                                                       │
│  LAYER 2: INFORMATION - Context                                      │
│  ════════════════════════                                             │
│  ┌─────────────────────────────────┐                                  │
│  │ City     │ Status │ Score │ Why │                                  │
│  │ ──────────────────────────────────│                                  │
│  │ Chicago │   🔴   │  75   │Snow│                                  │
│  │ London  │   🟠   │  60   │Vol │                                  │
│  │ NYC     │   🟢   │  20   │ -  │                                  │
│  └─────────────────────────────────┘                                  │
│                                                                       │
│  ─────────────────────────────────────────────────────────────────  │
│                                                                       │
│  LAYER 3: KNOWLEDGE - Patterns                                        │
│  ════════════════════                                                 │
│  ┌──────────────────┐ ┌──────────────────┐                            │
│  │ Weather Trends  │ │ Delay Patterns   │                            │
│  └──────────────────┘ └──────────────────┘                            │
│                                                                       │
│  ─────────────────────────────────────────────────────────────────  │
│                                                                       │
│  LAYER 4: WISDOM - Actions                                            │
│  ════════════════                                                     │
│  ┌─────────────────────────────────┐                                  │
│  │ 💡 ACTION REQUIRED               │                                  │
│  │                                │                                  │
│  │ 🚨 Chicago → Reroute to IND    │                                  │
│  │ ⚠️ London → Monitor 2hrs       │                                  │
│  │ 💰 Cost Risk: $12,500/day      │                                  │
│  └─────────────────────────────────┘                                  │
│                                                                       │
└──────────────────────────────────────────────────────────────────────┘
```

---

# Component Details

## File Structure

```
free_api_streamlit_version/
├── producer/                    # Data ingestion
│   ├── open_sky_producer.py    # Fetches OpenSky data
│   ├── weather_producer.py     # Fetches Open-Meteo data
│   └── requirements.txt          # Python dependencies
│
├── common/                     # Shared modules
│   ├── logging_config.py       # Structured JSON logging
│   ├── validator.py            # Pydantic schemas
│   └── __init__.py
│
├── flink/                      # Streaming
│   ├── jobs/
│   │   ├── anomaly_detector.py # Real-time detection
│   │   └── data_enricher.py    # Data enrichment
│   └── configs/
│
├── spark/                      # Batch
│   ├── jobs/
│   │   ├── weather_analyzer.py # Weather impacts
│   │   └── delay_predictor.py  # ML predictions
│   └── configs/
│
├── bigquery/                   # SQL assets
│   ├── assets/
│   │   ├── flights_bronze.sql
│   │   ├── weather_silver.sql
│   │   ├── city_risk_scores.sql
│   │   └── anomalies.sql
��   └── macros/
│
├── dashboard/                   # Visualization
│   └── streamlit_app.py         # Main dashboard
│
├── terraform/                  # Infrastructure
│   ├── main.tf
│   ├── modules/
│   │   ├── pubsub/
│   │   ├── gcs/
│   │   ├── bigquery/
│   │   └── dataproc/
│   └── schemas/
│
└── kestra/                     # Orchestration
    ├── flows/
    └── docker/
```

---

# Goals & Success Metrics

## Business Goals

| Goal | Metric | Target |
|------|--------|--------|
| Reduce customer complaints | % proactive notifications | 40%+ |
| Minimize delivery delays | Hours saved by rerouting | 2hrs/package |
| Improve SLA compliance | On-time delivery rate | 95%+ |
| Enable proactive decisions | Time from event to action | <15 min |

## Technical Goals

| Goal | Metric | Current |
|------|--------|---------|
| Data freshness | API to dashboard latency | <5 min |
| Reliability | Uptime | 99.5%+ |
| Scalability | Events/second | 1000+ |
| Cost efficiency | Cloud spend/month | <$50 |

## Success Indicators

```
┌─────────────────────────────────────────────────────────────────────┐
│                    SUCCESS DASHBOARD                                  │
├─────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  KPI CHART                                                            │
│  ════════                                                            │
│                                                                      │
│  ████████████████████░░  85%  On-Time Deliveries                     │
│  █████████████░░░░░░░░░░  60%  Proactive Notifications              │
│  ████████████████████░░░  80%  Anomaly Detection Rate                 │
│  ██████████████████░░░░░  75%  Data Freshness <5min                   │
│                                                                      │
│  ─────────────────────────────────────────────────────────────────  │
│                                                                      │
│  ALERTS                                                               │
│  ═════                                                               │
│                                                                      │
│  ✅ No customer escalations (>24hrs)                                │
│  ✅ No SLA penalties (>30 days)                                     │
│  ⚠️  2 cities on watch list                                         │
│                                                                      │
└─────────────────────────────────────────────────────────────────────┘
```

---

# Quick Reference

## Endpoints

| Service | Endpoint | Purpose |
|---------|----------|---------|
| OpenSky | opensky-network.org/api/states/all | Flight data |
| Open-Meteo | archive-api.open-meteo.com/v1/archive | Weather |
| Dashboard | localhost:8501 | UI |

## Credentials Needed

```
Environment Variables:
├── GCP_PROJECT           = your-project-id
├── GOOGLE_APPLICATION_CREDENTIALS = /path/to/key.json
└── BQ_DATASET            = supply_chain
```

## Quick Commands

```bash
# Start producer
python producer/open_sky_producer.py --project_id $PROJECT --interval 300

# Start Flink
pyflink run flink/jobs/anomaly_detector.py --mode production

# Start dashboard  
streamlit run dashboard/streamlit_app.py

# Deploy infrastructure
cd terraform && terraform apply
```

---

# Document Version

- Version: 1.0
- Last Updated: April 2026
- Authors: Supply Chain Pipeline Team

---

*For questions, refer to SETUP_REQUIREMENTS.txt or contact the data engineering team.*