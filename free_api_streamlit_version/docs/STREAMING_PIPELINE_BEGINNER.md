# Streaming Data Pipeline - A Beginner's Guide

## Using the Feynman Technique: Simple Words, Big Ideas

---

## Why This Guide Exists

You just heard words like **Pub/Sub**, **Flink**, **streaming**, and your brain went "huh?"

Let's fix that.

By the end of this guide, you'll:
- Draw the entire pipeline from memory
- Explain why Pub/Sub exists (in one sentence)
- Pass the quiz at the end

**This is active learning. Get a pen. We'll wait.**

---

## Part 1: The Problem (5 minutes)

### What's the "Happy Path"?

Imagine you're building a weather app. Every 5 minutes, you fetch weather data.

```
YOUR APP  ──────▶  WEBSITE API  ◀──────  You
                (gets data)          
```

**Question:** What happens if your app crashes while getting data?

**Answer:** The data is lost. Poof. Gone.

### The Business Impact

```
❌ Data lost = No anomaly detection = Shipments delayed = Customer angry = Money lost
```

In supply chain logistics, losing flight data means:
- Can't detect delays
- Can't warn customers
- Can't reroute shipments

**That's a $50K+ problem.**

---

## Part 2: The Solution - Pub/Sub (10 minutes)

### What's Pub/Sub?

Think of a **mailbox** with a **buffer**.

```
           ┌─────────────┐
           │  POSTBOX   │  (Pub/Sub - holds messages)
           └─────┬─────┘
                │
    ┌───────────┼───────────┐
    │           │           │
    ▼           ▼           ▼
 MAILBOX1   MAILBOX2   MAILBOX3
(Subscriber)(Subscriber)(Subscriber)
```

- **Producer** = The mail carrier dropping off letters
- **Topic** = The post office box
- **Subscriber** = Anyone with a key to check mail

### Why缓冲区 (Buffer)?

The API (OpenSky) sends data every 5 minutes.
Your processing (Flink) might be busy with other things.

Without buffer:
```
API: "Here's data!"          Flink: "I'm busy, come back later..."
                         API: "Gone!"
                         DATA: 💀
```

With buffer:
```
API: "Here's data!"  ──▶   POSTBOX (saves it)
                         Flink: "I can handle now"
                                  ◀──  POSTBOX: "Your data is here"
                                  DATA: ✅
```

**Feynman Definition:**
> Pub/Sub is like a voicemail box. Caller leaves message → You check when ready. Never lose a call.

---

## Part 3: The Full Pipeline (15 minutes)

### Draw This From Memory

```
┌─────────────────────────────────────────────────────────────────────────────┐
│           SUPPLY CHAIN STREAMING PIPELINE                       │
└─────────────────────────────────────────────────────────────────────────────┘

   DATA SOURCES              BUFFER LAYER             PROCESSING
  ────────────           ────────────            ────────────
                                                         
  OpenSky API  ─────▶  ┌─────────────┐              ┌─────────────┐
  (flights)           │  Pub/Sub   │──────▶    │   PyFlink  │
                     │  (buffer)  │  (topic)  │  (analyze) │
                     └─────┬─────┘              └─────┬─────┘
                           │                         │
                           ▼                         ▼
                     ┌─────────────┐              ┌─────────────┐
                     │    GCS     │              │  BigQuery   │
                     │  (Bronze)  │              │   (Silver)  │
                     └─────────────┘              └─────────────┘
```

### Step-by-Step Flow

```
STEP 1: PRODUCER (open_sky_producer.py)
────────────────────────────────────────
   while True:
      fetch data from OpenSky API
      validate with Pydantic (check data is correct)
      publish to "flights" topic in Pub/Sub
      sleep 5 minutes
```

**What's happening?** Producer acts like a mail carrier, systematically fetching and "mailing" data.

---

```
STEP 2: PUBSUB (the Buffer)
────────────────────────────────────────
   Topic: "flights"
   Retention: 24 hours (1 day)
   
   Messages stored until subscriber grabs them
   If subscriber fails → message stays → retry later
```

**What's happening?** Post office holds mail until someone picks it up.

---

```
STEP 3: FLINK (anomaly_detector.py)
────────────────────────────────────────
   Subscribe to "flights" topic
   
   For each flight:
      Check: Is it delayed? (>60 min)
      Check: Is route cancelled? (>20% rate)
      Check: Weather bad at destination?
      
   If anomaly found → write to "anomalies" topic
```

**What's happening?** Security guard checking each person for problems.

---

```
STEP 4: BIGQUERY (Storage)
────────────────────────────────────────
   Flink output → GCS (Bronze/parquet)
                           ↓
              BigQuery → Silver tables
                           ↓
              Analytics → Gold tables → Dashboard
```

**What's happening?** Organized filing system: raw → processed → insights.

---

## Part 4: Why Two Buffers? (5 minutes)

### Buffer Strategy

```
┌──────────────────────────────────────────────────────────┐
│                 WHY TWO BUFFERS?                           │
├──────────────────────────────────────────────────────────┤
│                                                          │
│  BUFFER 1: Pub/Sub         BUFFER 2: GCS                │
│  ─────────────────        ─────────────────              │
│  Time: Real-time          Time: Historical                 │
│  Purpose: Streaming      Purpose: Batch analytics         │
│  Data: Last 5 min       Data: All of history              │
│                                                          │
│  If Flink crashes:       If BigQuery breaks:               │
│  Data in Pub/Sub        Data in GCS                      │
│  waits for retry       waits for reprocess              │
│                                                          │
└──────────────────────────────────────────────────────────┘
```

**Feynman Definition:**
> Two buffers = Insurance. Like having both a voicemail AND email.

---

## Part 5: Active Learning Quiz

### Quiz 1: The Pipeline

**Draw the pipeline from memory.** (5 minutes, no peeking)

```
HINT:
───▶ API ──▶ Pub/Sub ──▶ Flink ──▶ GCS ──▶ BigQuery ──▶ Dashboard
```

Check your drawing has:
- [ ] Producer (API source)
- [ ] Pub/Sub buffer
- [ ] Flink processing
- [ ] GCS storage
- [ ] BigQuery analytics

---

### Quiz 2: Explain It

**In one sentence, explain why Pub/Sub exists.**

```
YOUR ANSWER: _________________________________________________
```

**Reference:**
> Pub/Sub is like a voicemail box - caller leaves message, you check when ready. Never lose data.

---

### Quiz 3: Debug This

A new engineer deployed the Flink job but no data appears in BigQuery.

```
┌────────────────────────────────────────────────────────────┐
│                    DEBUGGING EXERCISE                      │
├────────────────────────────────────────────────────────────┤
│                                                             │
│  Symptoms:                                                 │
│  - Producer running (checked logs)                         │
│  - Pub/Sub has messages (checked topic)                    │
│  - Flink job running (no errors in logs)                 │
│  - BigQuery empty                                         │
│                                                             │
│  Questions:                                               │
│  1. Is Flink subscribed to the right topic?               │
│  2. Is Flink writing to correct GCS bucket?              │
│  3. Is Flink checkpoint enabled?                        │
│  4. Is there a serialization error silently failing?   │
│                                                             │
│  FIX: Check subscription name matches:                  │
│        pubsub topic: "flights"  ──▶ subscription: "flights_consumer"  │
│                                                             │
└────────────────────────────────────────────────────────────┘
```

---

### Quiz 4: Architecture Question

**If you add a new data source (vessels from Marinesia API), what do you need?**

```
Circle all that apply:

[A] New producer script
[B] New Pub/Sub topic  
[C] New Flink job
[D] New BigQuery table
[E] All of the above

ANSWER: E ✓

EXPLANATION:
- Producer: Fetch new data
- Pub/Sub: Buffer new data type
- Flink: Process new data
- BigQuery: Store new data
```

---

## Part 6: Key Definitions (Quick Reference)

| Term | Plain English | In Our Pipeline |
|------|---------------|----------------|
| **Producer** | Mail carrier | Fetches from API |
| **Pub/Sub** | Voicemail box | Buffers messages |
| **Flink** | Security guard | Checks for anomalies |
| **GCS** | Filing cabinet | Stores raw data |
| **BigQuery** | Report builder | Creates insights |

---

## Part 7: What's Next?

Now that you understand the streaming architecture:

1. **Modify the code:** Try adding a new field to the producer
2. **Deploy locally:** Run `python open_sky_producer.py --dry_run`
3. **Deploy to GCP:** Use Terraform + Cloud Run

### Ready for Production?

```
┌─────────────────────────────────────────────────────────────┐
│              DEPLOYMENT CHECKLIST                          │
├─────────────────────────────────────────────────────────────┤
│  ☐ Terraform applies (creates infra)                      │
│  ☐ Producer service account has Pub/Sub publisher role    │
│  ☐ Flink service account has Pub/Sub subscriber role     │
│  ☐ GCS bucket exists                                    │
│  ☐ BigQuery tables created                              │
│  ☐ Test with dry_run first                             │
└─────────────────────────────────────────────────────────────┘
```

---

## Summary

**One sentence to remember:**

> Pub/Sub buffers data between API fetching and stream processing, so neither has to wait for the other.

**The pipeline in one image:**

```
API ──▶ Pub/Sub ──▶ Flink ──▶ GCS ──▶ BigQuery ──▶ You
           (wait)    (check)    (store)    (analyze)  (insight)
```

---

*Created for aspiring data engineers who want to understand, not just deploy.*