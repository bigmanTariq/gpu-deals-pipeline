# Learning Data Engineering: Real-World Pipeline

## A Beginner's Guide to Building Production Data Systems

---

## How to Use This Guide

This is NOT a typical technical documentation. This is a **learning book**.

**Our promise:** By the end, you'll explain this pipeline to your grandmother.

**Your job:** 
- Read sequentially (don't skip)
- Do every quiz
- Draw the diagrams yourself
- If stuck, re-read

---

# Chapter 1: The Business Problem

## Section 1.1: The $50,000 Question

**Before we write code, we answer: Why does this exist?**

---

### The Scenario

You work at a global shipping company. Customers order products from Asia → Europe → USA.

Your job: Make sure deliveries arrive on time.

**But sometimes things go wrong:**

```
January 15, 2024
────────────────────────────────
Customer: "Where's my package?"
    │
    ▼
You check: "Hmm, says 'in transit' for 3 weeks..."
    │
    ▼
Investigation: "Oh, flight was cancelled due to weather"
    │
    ▼
Customer: "Why didn't anyone tell me?!"
    │
    ▼
Customer leaves angry review → Team misses sales target 💸
```

### The Cost

```
┌─────────────────────────────────────────────────────┐
│          DATA PROBLEM = BUSINESS LOSS                 │
├─────────────────────────────────────────────────────┤
│                                                     │
│  ❌ Late detection → Delayed response               │
│  ❌ No warnings → Angry customers                 │
│  ❌ Manual monitoring → Expensive team             │
│  ❌ Lost trust → Lost revenue                     │
│                                                     │
│  Estimated: $50K-$500K/month for mid-size company │
└─────────────────────────────────────────────────────┘
```

---

### Quiz 1.1: What's the Problem?

```
Before you read further, write in your own words:

"Why do we need to detect supply chain problems early?"

Your answer: _____________________________________________
                                        _____________
```

---

## Section 1.2: The Solution We Need

### What would solve this?

We need a system that:

1. **Monitors continuously** - Not once a day, but real-time
2. **Detects patterns** - Flight delayed? Ship stuck? Weather bad?
3. **Alerts the right people** - Before customers ask
4. **Shows impact** - Which shipments affected?

**In one sentence:**

> We need a system that watches our supply chain 24/7 and alerts us the moment something goes wrong.

---

### The Pipeline Goal

```
┌─────────────────────────────────────────────────────────────────────┐
│                    OUR GOAL                                        │
├─────────────────────────────────────────────────────────────────────┤
│                                                              │
│  INPUT                    OUTPUT                                │
│  ──────▶   PROCESS   ─────────▶                               │
│  Flight data ──────▶ Detect ──────▶ "Alert: NYC route delayed  │
│  Weather data        anomalies       by 2 hours - 50 packages  │
│  Ship data                                affected"             │
│                                                              │
│  WHERE: Real-time         WHAT: Actionable alert              │
│  WHEN: Continuous        WHY: Proactive response              │
│                                                              │
└─────────────────────────────────────────────────────────────────────┘
```

---

# Chapter 2: Data Engineering Fundamentals

## Section 2.1: What's a Data Pipeline?

### Plain English Definition

> A data pipeline is like a factory assembly line. 
> Raw materials (data) come in one end → processing → finished product (insights) out the other.

**Three types you must know:**

| Type | When to use | Our case |
|------|-------------|----------|
| **Batch** | Once/day, weekly | Historical analytics |
| **Streaming** | Real-time | Flight monitoring |
| **Lambda** | Both combined | Our pipeline |

---

### Quiz 2.1: Batch vs Streaming

```
Circle the right answer:

1. "Check every transaction at midnight for fraud":
   [Batch]  [Streaming]

2. "Detect信用卡欺诈 during purchase":
   [Batch]  [Streaming]

3. "Our pipeline monitors flights in real-time":
   [Batch]  [Streaming]

ANSWERS: 1-Batch, 2-Streaming, 3-Streaming
```

---

## Section 2.2: Why Pub/Sub?

### The Problem Without It

**Story time:**

```
THE "HAPPY PATH" (what beginners build)
─────────────────────────────────────
You: "I'll fetch data every 5 minutes"
    │
    ▼
API: "Here's flight data!"    ◀──── OpenSky says
    │
    ▼
You: "Cool, let's process..."

[THREE DAYS LATER]
    │
    ▼
You: "Why is data missing?!"
    │
    ▼
Answer: Your processing was slow one day.
        API sent data → You were busy → Data lost 💀
```

### The Solution: Buffer

```
PUBSUB (what professionals use)
─────────────────────────────────────
API: "Here's data!"    ──▶  POSTBOX (Pub/Sub)
                                    │
                                    ▼ "I'll hold it safely"
                           ┌──────────────────┐
                           │  DATA WAITS HERE │  (up to 24 hours)
                           └──────────────────┘
                                    │
                           When you're ready:
                                    ▼
                          "Here's your data"
                                    │
                                    ▼
                          You process ✅
```

### Feynman Definition

> Pub/Sub is like a voicemail box. Caller (API) leaves message → You (processor) check when ready. Never lose a call.

---

### Quiz 2.2: Why Buffer?

```
Write one sentence:

"Why do we need Pub/Sub instead of calling API directly?"

Answer: Pub/Sub decouples data producers from consumers.
        Producer can fail, consumer can be slow - data stays safe.
        
Your turn: _____________________________________________
```

---

## Section 2.3: The Storage Layers

### Why Multiple Layers?

Think of a kitchen:

```
RAW INGREDIENTS ──▶ WASH/CUT ──▶ COOK ──▶ SERVE
     │              │          │        │
     ▼              ▼          ▼        ▼
   BRONZE          SILVER     GOLD    PLATE
  (原始)          (准备)     (完成)  (上桌)
```

**Same for data:**

| Layer | What | Example | Retention |
|-------|------|---------|-----------|
| **Bronze** | Raw, exactly from API | `{"flight": "AA123", "delay": 30}` | 7 years |
| **Silver** | Cleaned, validated | Fixed types, no nulls | 1 year |
| **Gold** | Business-ready | Daily delay rate by route | 90 days |

---

# Chapter 3: Our Pipeline Architecture

## Section 3.1: The Complete Picture

### Draw This Diagram

```
┌─────────────────────────────────────────────────────────────────────────────┐
│              SUPPLY CHAIN REAL-TIME PIPELINE                                 │
└─────────────────────────────────────────────────────────────────────────────┘

   ┌─────────────┐      ┌─────────────┐      ┌─────────────┐
   │  OPENSKY    │      │  OPEN-METEO │      │ MARINESIA  │
   │  (flights) │      │ (weather)  │      │ (vessels)  │
   └──────┬──────┘      └──────┬──────┘      └──────┬──────┘
         │                     │                     │
         ▼                     ▼                     ▼
   ┌─────────────┐      ┌─────────────┐      ┌─────────────┐
   │   Python   │      │   Python   │      │   Python   │
   │ Producer  │      │ Producer  │      │ Producer  │
   └──────┬──────┘      └──────┬──────┘      └──────┬──────┘
          │                    │                    │
          ▼                    ▼                    ▼
   ┌─────────────────────────────────────────────────────────┐
   │                      PUBSUB                              │
   │              (Google Cloud Pub/Sub)                     │
   │                                                        │
   │   Topic: flights ──▶ Subscription: flights_consumer   │
   │   Topic: weather  ──▶ Subscription: weather_consumer │
   │   Topic: vessels  ──▶ Subscription: vessels_consumer│
   └──────────────────────────┬────────────────────────────┘
                               │
                               ▼
   ┌─────────────────────────────────────────────────────────┐
   │                    PYFLINK                              │
   │              (Stream Processing)                        │
   │                                                        │
   │  - anomaly_detector.py                                 │
   │  - data_enricher.py                                   │
   └──────────────────────────┬────────────────────────────┘
                               │
                               ▼
   ┌──────────────────────────────────────��─��────────────────┐
   │                      GCS                                 │
   │              (Google Cloud Storage)                    │
   │                                                        │
   │   gs://bucket/flights/bronze/2024-01-15/flights.parquet │
   │   gs://bucket/weather/bronze/...                       │
   │   gs://bucket/vessels/bronze/...                       │
   └──────────────────────────┬────────────────────────────┘
                               │
                               ▼
   ┌─────────────────────────────────────────────────────────┐
   │                    BIGQUERY                             │
   │              (Analytics Database)                       │
   │                                                        │
   │   flights_silver ──▶ flights_gold ──▶ Dashboard     │
   │   anomalies    ──▶                                  │
   └─────────────────────────────────────────────────────────┘
                               │
                               ▼
   ┌─────────────────────────────────────────────────────────┐
   │                   DASHBOARD                           │
   │              (Streamlit UI)                           │
   │                                                        │
   │   "WHY it matters" → "WHAT to do" → "BUSINESS impact"│
   └─────────────────────────────────────────────────────────┘
```

---

## Section 3:2: Data Flow Walkthrough

### Step 1: Data Enters (Producers)

**File: `producer/open_sky_producer.py`**

```
Pseudo-code:
─────────────────────────────────────
while True:
    # 1. Fetch from API
    response = requests.get("https://opensky-network.org/api/states/all")
    
    # 2. Validate (Pydantic)
    validated_data = validate_flight(response)
    
    # 3. Publish to Pub/Sub
    pubsub.publish(topic="flights", data=validated_data)
    
    # 4. Wait 5 minutes
    sleep(300)
```

**What happens:** Every 5 minutes, we fetch latest flight positions and "mail" them to Pub/Sub.

---

### Step 2: Data Waits (Pub/Sub Buffer)

**What Pub/Sub does:**

```
Topic: flights
├── Retention: 24 hours (configurable)
├── Message format: JSON
└── If subscriber fails: retries automatically

Messages waiting:
{
  "flight": "AA123",
  "origin": "KJFK", 
  "destination": "KLAX",
  "delay_minutes": 45,
  "timestamp": "2024-01-15T10:30:00Z"
}
```

---

### Step 3: Data Processes (PyFlink)

**File: `flink/jobs/anomaly_detector.py`**

```
Pseudo-code:
─────────────────────────────────────
# Subscribe to flights topic
stream = pubsub.subscribe("flights_consumer")

# For each flight, check rules:
for flight in stream:
    if flight.delay_minutes > 60:
        # Found anomaly!
        anomaly = {
            "type": "DELAY",
            "severity": "HIGH",
            "flight": flight.callsign,
            "route": f"{flight.origin}→{flight.destination}"
        }
        # Publish to anomalies topic
        pubsub.publish(topic="anomalies", data=anomaly)
```

**What happens:** Real-time scanning for problems.

---

### Step 4: Data Stores (GCS → BigQuery)

```
GCS (Bronze - Raw):
gs://bucket/flights/bronze/2024-01-15/10:30:00.parquet
    │
    ▼ PySpark/Spark job transforms
BigQuery (Silver - Cleaned):
SELECT * FROM flights_silver WHERE delay_minutes > 0
    │
    ▼ Business aggregation  
BigQuery (Gold - Ready):
SELECT route, avg_delay, affected_packages
FROM flights_gold
    │
    ▼
Dashboard shows: "NYC→LAX route delayed 2h, 50 packages affected"
```

---

# Chapter 4: Component Deep Dive

## Section 4.1: Each Component Explained

### Producer (Python)

| | |
|---|---|
| **What** | Script that fetches from API |
| **Analogy** | Mail carrier picking up letters |
| **Our code** | `producer/open_sky_producer.py` |
| **Runs** | Every 5 minutes (Cron or loop) |

---

### Pub/Sub (Google Cloud)

| | |
|---|---|
| **What** | Message queue service |
| **Analogy** | Post office / Voicemail box |
| **Topic** | Named stream (e.g., "flights") |
| **Retention** | Up to 24 hours (free tier: 7 days) |

---

### PyFlink (Processing)

| | |
|---|---|
| **What** | Stream processing framework |
| **Analogy** | Security guard scanning each person |
| **Our code** | `flink/jobs/anomaly_detector.py` |
| **Runs** | Continuous (streaming job) |

---

### GCS (Storage)

| | |
|---|---|
| **What** | Object storage (like S3) |
| **Analogy** | Filing cabinet |
| **Format** | Parquet (columnar, compressed) |
| **Cost** | ~$0.01/GB/month |

---

### BigQuery (Analytics)

| | |
|---|---|
| **What** | SQL database for analytics |
| **Analogy** | Report generator |
| **Cost** | First 1TB/month free |
| **Query** | Standard SQL |

---

# Chapter 5: Hands-On Exercises

## Exercise 1: Draw From Memory

**Instructions:** Draw the complete pipeline without looking. Use boxes and arrows.

```
Checklist - Your drawing must have:
─���────────────────────────────────────
[] 3 APIs (OpenSky, Open-Meteo, Marinesia)
[] 3 Producers (one for each API)
[] Pub/Sub with 3 topics
[] Flink processing
[] GCS layer
[] BigQuery layer
[] Dashboard output

Time: 5 minutes
Hints: None (challenge yourself!)
```

---

## Exercise 2: Explain Like I'm 5

**Task:** Explain Pub/Sub to a 5-year-old.

```
Your explanation: _____________________________________________
                 _____________________________________________

The test: Can a 5-year-old understand it?

Reference answer:
"When you call mommy but she's busy, what happens?"
"The phone rings and saves your message!"
"That's Pub/Sub!"
```

---

## Exercise 3: Debug This

```
SCENARIO: No data reaches BigQuery, but Pub/Sub has messages.

Debugging checklist:
───────────────────────────────────────
□ 1. Is Flink subscribed to the RIGHT subscription?
       (topic: flights  →  subscription: flights_consumer)

□ 2. Is Flink job actually RUNNING?
       Check Dataproc console

□ 3. Is Flink writing to correct GCS path?
       Check bucket structure

□ 4. Checkpoint enabled?
       Without checkpoint = data may be lost on restart

□ 5. Serialization error?
       Check Flink logs for stack traces
```

---

## Exercise 4: Add a New Data Source

```
QUESTION: How would you add MarineTraffic API for more vessels?

Step-by-step:
───────────────────────────────────────
1. Create new producer
   - fetch from MarineTraffic API
   - validate with Pydantic
   - publish to NEW topic: "vessels"

2. Add Pub/Sub topic
   - Topic: "vessels"
   - Retention: 24h

3. Add subscription  
   - Subscription: "vessels_consumer"
   
4. Create new Flink job (or extend existing)
   - Process vessel data
   - Detect: stationary, speed change
   
5. Add BigQuery table
   - vessels_bronze
   - vessels_silver

Everything? Or just parts?
Answer: ALL OF THE ABOVE
```

---

# Chapter 6: Key Takeaways

## One Sentence Each

```
PRODUCER:      "Mail carrier - fetches and delivers data"
PUBSUB:        "Voicemail box - stores until ready"  
FLINK:         "Security guard - checks for problems"
GCS:           "Filing cabinet - stores everything"
BIGQUERY:      "Report builder - creates insights"
DASHBOARD:     "Dashboard - shows actionable info"
```

---

## The Pipeline in One Image

```
API ──▶ Pub/Sub ──▶ Flink ──▶ GCS ──▶ BigQuery ──▶ You
  │       (wait)    (check)   (store)   (analyze)  (learn)
  │
  └─ Every 5 min ──┬─ Real-time ──┴─ Historical ──┘
                  │
                  └─ Never lose data
```

---

# What's Next?

Now that you understand the pipeline:

1. **Run locally:** `python producer/open_sky_producer.py --dry_run`
2. **Deploy to cloud:** Use Terraform (see SETUP_REQUIREMENTS.txt)
3. **Modify:** Add your own anomaly detection rule

---

*This guide was created to help aspiring data engineers understand, not just deploy.*