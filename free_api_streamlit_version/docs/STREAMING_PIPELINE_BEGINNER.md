# Learning Data Engineering: From Zero to Pipeline

## A Beginner's Guide Following the Fundamentals of Data Engineering

---

## How to Use This Guide

This guide teaches data engineering using the same framework as the book **"Fundamentals of Data Engineering"** by Joe Reis & Matt Housley.

**By the end, you'll:**
- Draw the complete pipeline from memory
- Explain each stage in the data lifecycle
- Choose between ETL and ELT patterns
- Debug common pipeline issues

---

# Chapter 1: The Business Problem

## Why Does This Pipeline Exist?

### The $50,000 Problem

Every day, global shipping companies move millions of dollars of goods via flights and ships.

**Something goes wrong:**
- Flight cancelled due to weather
- Ship stuck at port
- Delivery delayed

**Result:**
```
Customer: "Where's my package?"
Company: "We didn't know there was a problem..."
Customer: Angry → Leaves → Revenue lost
```

### What We Need

A system that watches the supply chain 24/7 and alerts us BEFORE customers ask.

> **Goal:** Detect problems early, Act proactively, Keep customers happy

---

# Chapter 2: The Data Engineering Lifecycle

> Following the framework from "Fundamentals of Data Engineering"

```
+============================================================+
|          THE DATA ENGINEERING LIFECYCLE                   |
|             (From the book)                               |
+============================================================+

     +-------------+
     |  GENERATE  |  Where does data come from?
     | (Sources)  |
     +-----+------+
           |
           v
     +-------------+
     |  INGEST    |  How do we get data in?
     |            |
     +-----+------+
           |
           v
     +-------------+
     |  STORAGE   |  Where does data live?
     |            |
     +-----+------+
           |
           v
     +-------------+
     | TRANSFORM  |  How do we change data?
     |            |
     +-----+------+
           |
           v
     +-------------+
     |  SERVE     |  How do users use it?
     | (Output)   |
     +-----+------+
           |
           v
     +-------------+
     | ORCHESTRATE|  How do we coordinate?
     |            |
     +-------------+
```

**Each chapter below covers one stage.**

---

# Chapter 3: GENERATE - Data Sources

## Where Does Our Data Come From?

### Our Three Data Sources

```
+============================================================+
|                    DATA SOURCES                          |
+============================================================+

  1. OPENSKY (flights)
     - Free API: opensky-network.org
     - Data: ~7,000 flights every 5 minutes
     - Fields: callsign, origin, destination, delay

  2. OPEN-METEO (weather)
     - Free API: open-meteo.com
     - Data: Weather for 10 major ports
     - Fields: temperature, wind, precipitation

  3. MARINESIA (vessels)
     - Free tier API: marinesia.com
     - Data: Ship positions by MMSI
     - Fields: position, speed, destination, ETA
```

### Quiz 3.1: Data Sources

```
Q: Why use multiple APIs instead of one?

A: Each API provides different data we need:
   - Flights: What's in the air
   - Weather: What might delay flights
   - Vessels: What's on the water
   
   Combined = complete supply chain picture
```

---

# Chapter 4: INGEST - Getting Data In

## Two Patterns: ETL vs ELT

> This is a KEY concept from the book

### ETL: Extract-Transform-Load

```
Traditional Pattern:
+---------------+               +-------------+
|    SOURCE     |-->TRANSFORM-->| DESTINATION |
|     API       |   (your code) |  Database  |
+---------------+               +-------------+
1. Extract: Get data from API
2. Transform: Change/clean data (your server)
3. Load: Put in database

Pros: Data arrives ready to use
Cons: Slow for large data, limited by server power
```

### ELT: Extract-Load-Transform

```
Modern Pattern:
+---------------+   +-------------+   +-------------+
|    SOURCE     |-->| DESTINATION |-->| TRANSFORM   |
|     API      |   |  Database   |   | (database) |
+---------------+   +-------------+   +-------------+
1. Extract: Get data from API
2. Load: Put raw data in database
3. Transform: Clean using database power

Pros: Fast, uses database power, can re-transform
Cons: Raw data sits until processed
```

### Our Pipeline Uses ELT

```
Why ELT?
================
We load to GCS (raw) -> Transform with BigQuery (powerful)

Can re-transform anytime!
```

### The Ingestion Flow

```
+============================================================+
|                    INGESTION LAYER                         |
+============================================================+

  API --> PRODUCER --> PUBSUB --> FLINK --> GCS
              |                                 |
              |  (Python script)              |  (Bronze)
              |                                |
              |  Every 5 min                  |  Raw parquet
              |                                |
              +--------------------------------+

  PUB/SUB = Buffer (like voicemail)
  Why? If Flink fails, data waits safely
```

### Pub/Sub Explained

> **Feynman Technique:** Pub/Sub is like a voicemail box. Caller leaves message, You check when ready. Never lose a call.

```
Without Pub/Sub:
=================
API: "Here's data!"
Flink: "Busy, come back later..."
API: "Gone!"                                DATA LOST

With Pub/Sub:
============
API: "Here's data!" ------------> POSTBOX (saves)
Flink: "I'll take it now..." <--------- "Your data ishere"
```

---

# Chapter 5: STORAGE - Where Data Lives

## The Bronze/Silver/Gold Pattern

> From the book: "Different stages for different use cases"

```
+============================================================+
|                 STORAGE LAYERS                          |
+============================================================+

  BRONZE (Raw)
  +-------------------------------+
  | Exact copy from API           |
  | {"flight":"AA123","delay":30}|  7 years retention
  | Raw, unfiltered               |
  +-------------------------------+

  SILVER (Cleaned)
  +-------------------------------+
  | Validated, typed, deduplicated|  1 year retention
  | delay_minutes: INT = 30      |
  | No nulls, fixed schemas      |
  +-------------------------------+

  GOLD (Business-Ready)
  +-------------------------------+
  | Daily aggregation by route    | 90 days retention
  | route: NYC->LAX, avg_delay:45 |
  | Ready for dashboard!         |
  +-------------------------------+
```

## Where We Store

| Layer | Technology | Format | Cost |
|-------|------------|--------|------|
| Bronze | GCS | Parquet | ~$0.01/GB |
| Silver | BigQuery | Table | 1TB/month free |
| Gold | BigQuery | Table | 1TB/month free |

---

# Chapter 6: TRANSFORM - Changing Data

## Our Transformations

### 1. Producer Validation (Pydantic)

```python
# Before publishing to Pub/Sub
from pydantic import BaseModel, Field

class OpenSkyFlight(BaseModel):
    icao24: str = Field(min_length=6, max_length=6)
    latitude: float = Field(ge=-90, le=90)
    delay_minutes: int = Field(ge=0, le=1440)
    # Validates: correct types, ranges, required fields
```

### 2. Flink Anomaly Detection

```
For each flight:
================
if delay_minutes > 60:
    anomaly = "HIGH_DELAY"
if cancellation_rate > 0.2:
    anomaly = "HIGH_CANCELLATION"
    
-> Publish to anomalies topic
```

### 3. BigQuery Transformation (SQL)

```sql
-- Silver: Clean and type
SELECT 
    SAFE_CAST(delay AS INT64) as delay_minutes,
    DATE(ingestion_timestamp) as _partition_date
FROM `project.bronze.flights`

-- Gold: Aggregate by route
SELECT 
    route,
    AVG(delay_minutes) as avg_delay,
    COUNT(*) as flight_count
FROM `project.silver.flights`
GROUP BY route
```

### Quiz 6.1: Transformation

```
Q: Why transform in multiple places?

A: 
- Producer: Reject bad data early (Pydantic)
- Flink: Real-time detection (anomalies)
- BigQuery: Batch aggregations (SQL)

Each has different purpose and scale!
```

---

# Chapter 7: SERVE - Output

## The Dashboard

```
+============================================================+
|                    DASHBOARD OUTPUT                      |
+============================================================+

  Three Questions the Dashboard Answers:

  1. WHY does it matter?
     "Flight delays at NYC airport affect 50 packages"

  2. WHAT should we do?
     "Reroute via Chicago, expected delay: 2 hours"

  3. BUSINESS impact?
     "$25K saved by proactive rerouting"
```

---

# Chapter 8: ORCHESTRATION - Coordinating

## The Missing Piece

> "The glue that holds the pipeline together"

```
+============================================================+
|                    ORCHESTRATION                          |
+============================================================+

  KESTRA: Workflow orchestrator
  - Schedules: Every 5 min, daily, hourly
  - Coordinates: Which job runs when
  - Monitors: Success/failure tracking

  Our Flows:
  +-----------------------------------------+
  | 01-ingest-flight-data.yml (every 5 min) |
  | 02-ingest-weather-data.yml (daily)       |
  | 03-detect-anomalies.yml (every 10 min)  |
  | 04-transform-silver.yml (every 4 hours) |
  | 05-batch-analytics.yml (daily)           |
  +-----------------------------------------+
```

---

# Chapter 9: The Complete Pipeline

## Putting It All Together

```
+============================================================+
|        COMPLETE PIPELINE ARCHITECTURE                     |
|       (Draw this from memory!)                        |
+============================================================+

   +-----------------------------------------------------------+
   |                         GENERATE                             |
   |   OpenSky API        Open-Meteo API        Marinesia API   |
   |   (flights)         (weather)            (vessels)        |
   +-----------------------+-------------------+-------------------+
                           |                   |
                           v                   v
   +-----------------------------------------------------------+
   |                         INGEST                             |
   |   Python Producers --> Google Pub/Sub (buffer)             |
   |   - open_sky_producer.py                                |
   |   - weather_producer.py                               |
   |   - marinesia_producer.py                              |
   |                                                       |
   |   Topics: flights, weather, vessels, anomalies            |
   +-----------------------+-------------------------------+
                           |
                           v
   +-----------------------------------------------------------+
   |                    PROCESS (PyFlink)                      |
   |   anomaly_detector.py --> data_enricher.py              |
   |   Real-time: Detects delays, cancellations, anomalies     |
   +-----------------------+-------------------------------+
                           |
                           v
   +-----------------------------------------------------------+
   |                         STORAGE                          |
   |   gs://bucket/flights/bronze/ --> BigQuery silver --> gold |
   |   gs://bucket/weather/bronze/  --> BigQuery silver --> gold|
   |   gs://bucket/vessels/bronze/  --> BigQuery silver --> gold |
   |                                                       |
   |   Bronze (GCS - raw parquet)                          |
   |   Silver (BigQuery - cleaned)                        |
   |   Gold (BigQuery - business-ready)                   |
   +-----------------------+-------------------------------+
                           |
                           v
   +-----------------------------------------------------------+
   |                    SERVE (Output)                       |
   |   Streamlit Dashboard                                  |
   |   - WHY it matters -> WHAT to do -> BUSINESS impact    |
   +-----------------------+-------------------------------+
                           |
                           v
   +-----------------------------------------------------------+
   |                 ORCHESTRATE (Kestra)                   |
   |    Schedules and coordinates all the above              |
   +-----------------------------------------------------------+
```

### Data Flow Summary

```
Step 1: GENERATE   -> APIs send data (OpenSky, Open-Meteo, Marinesia)
Step 2: INGEST    -> Producers fetch + publish to Pub/Sub
Step 3: PROCESS   -> Flink detects anomalies in real-time
Step 4: STORE    -> GCS (Bronze) -> BigQuery (Silver -> Gold)
Step 5: SERVE     -> Dashboard shows actionable insights
Step 6: ORCHESTRATE-> Kestra coordinates everything
```

---

# Chapter 10: Hands-On Exercises

## Exercise 1: Label Each Stage

```
For each component below, write which lifecycle stage it belongs to:
=================================================================
Component                             Stage
=================================================================
OpenSky API                            GENERATE
Python producer                       INGEST
Pub/Sub                               INGEST (buffer)
Flink job                             TRANSFORM
GCS (Bronze)                          STORAGE
BigQuery (Silver)                    TRANSFORM + STORAGE
Dashboard                            SERVE
Kestra flow                          ORCHESTRATE
```

---

## Exercise 2: ETL vs ELT

```
Q: Which pattern does our pipeline use?

Our flow:
1. Producer gets data from API
2. Data goes to Pub/Sub (wait, no transform!)
3. Flink processes
4. Data goes to GCS (raw!)
5. BigQuery transforms (inside database!)

Answer: ELT

Why not ETL?
- Transform happens AFTER load
- BigQuery has more power than our server
- Can re-transform raw data anytime
```

---

## Exercise 3: Debug This Scenario

```
SCENARIO: Dashboard shows no data, but API is working.

Debug checklist:
=================================================================
[ ] Is the producer running?
    Check: ps aux | grep producer

[ ] Are messages in Pub/Sub?
    Check: gcloud pubsub topics list

[ ] Is Flink subscribed?
    Check: Subscription name matches topic?

[ ] Is Flink writing to correct path?
    Check: GCS bucket structure

[ ] BigQuery table exists?
    Check: bq ls project.dataset

What was the fix?
Subscribe to correct subscription name!
```

---

## Exercise 4: Add New API

```
Q: How would you add FlightAware API?

Step-by-step:
=================================================================
1. GENERATE: Get API key from FlightAware
2. INGEST: Create producer/flight_aware_producer.py
         - Fetch data
         - Publish to NEW topic: "flight_aware"
3. STORAGE: Add topic in Terraform
4. PROCESS: Add to existing Flink or create new job
5. SERVE: Add fields to BigQuery queries
6. ORCHESTRATE: Add new Kestra flow

Answer: ALL stages!
```

---

# Chapter 11: Key Takeaways

## One Sentence Per Stage

```
GENERATE:    "Where data comes from"
INGEST:      "How data gets in (with buffer for safety)"
STORAGE:    "Raw -> Cleaned -> Business-ready"
TRANSFORM:  "Changing data for use"
SERVE:      "Making data useful to people"
ORCHESTRATE: "Coordinating everything"
```

## ETL vs ELT

```
ETL: Transform on YOUR server -> Then load (traditional)
ELT: Load raw -> Transform in DATABASE (modern)

Our choice: ELT because BigQuery is powerful + we can re-transform
```

## The Pipeline in One Image

```
API --> Pub/Sub --> Flink --> GCS --> BigQuery --> Dashboard
 |       (buffer)  (detect)  (store)   (analyze)   (learn)
 |
 +-- Every 5 min ---+-- Real-time --+-- On demand ---+
```

---

# What's Next?

1. **Run locally:** `python producer/open_sky_producer.py --dry_run`
2. **Deploy:** See SETUP_REQUIREMENTS.txt
3. **Learn more:** Read "Fundamentals of Data Engineering" by Joe Reis & Matt Housley

---

*Created following the Fundamentals of Data Engineering framework.*