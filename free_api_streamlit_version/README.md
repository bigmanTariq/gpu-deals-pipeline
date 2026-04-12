# Global Logistics & "The Broken Link" (Supply Chain)

A data engineering pipeline that tracks global flight and shipping delays to predict their downstream impact on local delivery estimates, creating a "Digital Twin" of the global supply chain.

## Overview

This project demonstrates enterprise-scale data engineering by building a real-time supply chain risk monitoring system. Using Apache Flink for stream processing and PySpark for batch analytics, the pipeline ingests live flight/shipping data, detects anomalies, correlates with historical patterns, and predicts downstream delivery impacts.

The solution creates actionable insights through a multi-layered data architecture (Bronze/Silver/Gold) that powers dashboards showing "Supply Chain Risk Levels" by city—valuable for logistics companies like Amazon, FedEx, and Maersk optimizing their operations.

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│   OpenSky API    │───▶│   Apache Flink   │───▶│   GCS (Bronze)   │
│  Open-Meteo     │    │ (Stream Processing)│    │   Raw Data       │
│  (Free APIs)    │    └──────────────────┘    └──────────────────┘
└─────────────────┘               │
                                 ▼
                        ┌──────────────────┐
                        │   dbt Models     │
                        │ (Silver Layer)   │
                        │ Cleaned &        │
                        │ Enriched Data    │
                        └──────────────────┘
                                 │
                                 ▼
                        ┌──────────────────┐
                        │   PySpark Jobs   │
                        │ (Batch Analytics)│
                        │ Historical       │
                        │ Pattern Analysis │
                        └──────────────────┘
                                 │
                                 ▼
                        ┌──────────────────┐
                        │   BigQuery       │
                        │   (Gold Layer)   │
                        │ Supply Chain     │
                        │ Risk Data       │
                        └──────────────────┘
                                 │
                                 ▼
                        ┌──────────────────┐
                        │   Streamlit      │
                        │   Dashboard     │
                        │   Interactive   │
                        │   Risk Maps     │
                        └──────────────────┘
```

## Technology Stack

- **Orchestration & Infrastructure**: Terraform, Google Cloud Platform
- **Stream Processing**: Apache Flink (PyFlink) for real-time anomaly detection
- **Batch Processing**: PySpark for historical pattern analysis
- **Data Storage**: Google Cloud Storage (GCS), BigQuery
- **Data Transformation**: dbt (data build tool)
- **Orchestration**: Apache Airflow (managed via Cloud Composer)
- **Infrastructure as Code**: Terraform
- **Monitoring**: Cloud Monitoring, Cloud Logging
- **Visualization**: Streamlit (interactive dashboard)

## Data Flow

### Streaming Pipeline (Flink)
1. **Ingestion**: PyFlink consumers connect to OpenSky Network API (free) for live flight data
2. **Anomaly Detection**: Real-time processing identifies unusual patterns (e.g., 20+ cancellations at major airports)
3. **Storage**: Raw events landed in GCS Bronze layer as Avro/Parquet files
4. **Processing**: Flink jobs enrich data with airport metadata and calculate delay metrics

### Batch Pipeline (Spark)
1. **Historical Analysis**: PySpark processes historical weather data (from Open-Meteo), flight delays, and delivery performance
2. **Pattern Recognition**: Machine learning models identify correlations between weather events in one region and delivery delays in another
3. **Feature Engineering**: Creates features like "weather delay propagation factor" for different city pairs
4. **Storage**: Processed analytics stored in BigQuery for dashboard consumption

### Gold Layer (BigQuery)
- **Supply Chain Risk Scores**: Composite metrics combining real-time anomalies and predicted impacts
- **City-Level Visualization**: Risk levels displayed in Streamlit dashboard
- **What-If Scenarios**: Ability to simulate impact of specific events

### Dashboard (Streamlit)
- Real-time map showing flight anomalies and supply chain disruptions
- City-level risk score visualizations
- Historical trend analysis
- Interactive scenario simulator
- Data freshness indicators

## Key Features

### Real-Time Anomaly Detection
- Processes live flight data streams with sub-minute latency
- Detects statistical anomalies using sliding window approaches
- Flags events exceeding thresholds (e.g., >20 cancellations/hour at major hubs)

### Predictive Impact Modeling
- Uses historical weather and operational data to train prediction models
- Estimates delay propagation through logistics networks
- Provides confidence intervals for impact predictions

### Supply Chain Digital Twin
- Creates a virtual representation of global logistics networks
- Simulates disruption impacts before they materialize
- Enables proactive rerouting and resource allocation

### Interactive Streamlit Dashboard
- Web-based interface accessible without specialized tools
- Real-time risk maps using pydeck/folium
- Drill-down capabilities by city and region
- Scenario planning sandbox

## Free API Integration

This project uses free-tier APIs to minimize costs:

| Data Type | Primary Source | Free Tier Limits |
|----------|---------------|------------------|
| Flight Data | OpenSky Network | Unlimited for basic access |
| Weather Data | Open-Meteo | 1,000 requests/day |
| Airport Data | OurAirports.com | Unlimited (CSV downloads) |
| Historical Weather | NOAA CDO | 1,000 requests/day |

### API Details

**OpenSky Network** (Flight Tracking)
- No API key required for basic state data
- Endpoint: `https://opensky-network.org/api/states/all`
- Returns: Aircraft positions, callsign, origin, destination

**Open-Meteo** (Weather)
- No API key required
- Historical and forecast weather data
- Variables: temperature, precipitation, wind, visibility

**OurAirports.com** (Airport Metadata)
- Free CSV downloads
- IATA/ICAO codes, coordinates, runway info

## Project Structure

```
.
├── terraform/                  # Infrastructure as Code
│   ├── main.tf                 # Main Terraform configuration
│   ├── variables.tf            # Input variables
│   ├── outputs.tf              # Output values
│   └── modules/                # Reusable Terraform modules
│       ├── gcs/                # Google Cloud Storage setup
│       ├── bigquery/           # BigQuery datasets and tables
│       ├── flink/              # Flink cluster configuration
│       └── spark/              # Dataproc cluster for Spark
│
├── flink/                      # PyFlink streaming jobs
│   ├── jobs/                   # Flink job definitions
│   │   ├── anomaly_detector.py # Real-time anomaly detection
│   │   └── enricher.py         # Data enrichment job
│   ├── dependencies/           # Python dependencies for Flink
│   └── configs/                # Flink configuration files
│
├── spark/                      # PySpark batch jobs
│   ├── jobs/                   # Spark job definitions
│   │   ├── weather_analyzer.py # Historical weather pattern analysis
│   │   ├── delay_predictor.py  # Delivery impact prediction model
│   │   └── feature_engineer.py # Feature creation for ML models
│   ├── dependencies/           # Python dependencies for Spark
│   └── configs/                # Spark configuration files
│
├── dbt/                        # Data transformation models
│   ├── models/                 # dbt SQL models
│   │   ├── staging/            # Staging layer (Bronze to Silver)
│   │   │   ├── flights_stg.sql
│   │   │   ├── weather_stg.sql
│   │   │   └── deliveries_stg.sql
│   │   ├── marts/              # Mart layer (Silver to Gold)
│   │   │   ├── supply_chain_risk.sql
│   │   │   ├── city_risk_scores.sql
│   │   │   └── impact_predictions.sql
│   │   └── schemas/            # Schema definitions
│   ├── macros/                 # Reusable dbt macros
│   └── tests/                  # Data tests
│
├── dashboard/                  # Streamlit dashboard
│   ├── streamlit_app.py        # Main dashboard application
│   ├── pages/                  # Additional dashboard pages
│   │   ├── risk_map.py         # Geographic risk visualization
│   │   ├── trends.py          # Historical trend analysis
│   │   └── simulator.py      # What-if scenario simulator
│   ├── components/             # Reusable dashboard components
│   │   ├── metrics.py          # Metric display components
│   │   └── maps.py           # Map visualization components
│   ├── requirements.txt       # Dashboard dependencies
│   └── Dockerfile             # Docker configuration for deployment
│
├── scripts/                    # Utility scripts
│   ├── setup.sh                # Environment setup script
│   ├── deploy.sh                # Deployment script
│   └── generate_test_data.py   # Test data generation
│
└── tests/                      # Test suites
    ├── unit/                   # Unit tests
    ├── integration/            # Integration tests
    └── load/                   # Load testing scripts
```

## Setup Instructions

### Prerequisites
- Google Cloud SDK installed and authenticated
- Terraform v1.0+
- Python 3.9+
- Docker (for local Flink/Spark testing)
- dbt-core installed
- Streamlit installed

### Deployment Steps

1. **Clone Repository**
   ```bash
   git clone <repository-url>
   cd free_api_streamlit_version
   ```

2. **Initialize Terraform**
   ```bash
   cd terraform
   terraform init
   ```

3. **Configure Variables**
   Create `terraform.tfvars` with your GCP project details:
   ```hcl
   project_id       = "your-gcp-project-id"
   region           = "us-central1"
   environment      = "dev"
   ```

4. **Deploy Infrastructure**
   ```bash
   terraform apply
   ```

5. **Deploy dbt Models**
   ```bash
   cd ../dbt
   dbt deps
   dbt run
   ```

6. **Start Streaming Jobs**
   ```bash
   cd ../flink
   ./submit_job.sh anomaly_detector
   ./submit_job.sh enricher
   ```

7. **Schedule Batch Jobs**
   ```bash
   cd ../spark
   ./submit_spark_job.sh weather_analyzer
   ./submit_spark_job.sh delay_predictor
   ```

8. **Deploy Streamlit Dashboard**
   ```bash
   cd ../dashboard
   docker build -t streamlit-dashboard .
   docker run -p 8501:8501 \
     -e GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json \
     streamlit-dashboard
   ```

   Or run locally:
   ```bash
   pip install -r requirements.txt
   streamlit run streamlit_app.py
   ```

## Service Account Setup

1. **Create Service Account in GCP Console**
   - Navigate to IAM & Admin > Service Accounts
   - Click "Create Service Account"
   - Name: `supply-chain-pipeline`
   - Role: BigQuery Data Editor, Storage Object Admin, Dataproc Worker

2. **Download Key**
   - Click on the created service account
   - Keys > Add Key > Create New Key > JSON
   - Save the JSON file securely

3. **Set Environment Variable**
   ```bash
   export GOOGLE_APPLICATION_CREDENTIALS="/path/to/your-service-account-key.json"
   ```

4. **Authenticate in Terraform**
   The Terraform provider will use Application Default Credentials or the environment variable.

## Data Sources

### Flight Data
- **OpenSky Network API**: Real-time aircraft positions and states (FREE)
- **Airport Metadata**: OurAirports.com CSV downloads (FREE)

### Weather Data
- **Open-Meteo API**: Historical and forecast weather data (FREE)
- **NOAA Climate Data Online**: Historical records (FREE tier)

### Delivery Data
- **Historical Shipping Records**: Generated from historical patterns
- **Carrier Performance Metrics**: Derived from analysis
- **Customs Clearance Times**: Estimated from patterns

## Monitoring and Alerting

### Key Metrics
- **Data Freshness**: Latency between event occurrence and processing
- **Anomaly Detection Rate**: Number of anomalies detected per hour
- **Prediction Accuracy**: Comparison of predicted vs actual delays
- **System Throughput**: Events processed per second in Flink jobs
- **Dashboard Usage**: Active users, refresh rates

### Alerting Rules
- **High-Risk Detection**: Trigger when supply chain risk score > threshold
- **Processing Lag Alert**: Notify when Flink job processing lag exceeds 5 minutes
- **Data Quality Alert**: Flag when expected data volumes drop
- **Dashboard Health**: Track if dashboard is accessible

## Configuration

### Environment Variables
- `GCP_PROJECT_ID`: Google Cloud project identifier
- `FLINK_CHECKPOINT_STORAGE`: GCS path for Flink checkpoints
- `BIGQUERY_DATASET`: Target dataset for processed data
- `GOOGLE_APPLICATION_CREDENTIALS`: Path to service account JSON
- (No API keys needed for free APIs)

### Tuning Parameters
- Flink checkpoint interval (default: 30 seconds)
- Spark executor memory and cores
- dbt model materialization strategies
- Batch job scheduling frequency
- Dashboard refresh intervals

## Dashboard Features

### Main Dashboard (streamlit_app.py)
- Overview metrics: Total flights, active anomalies, risk scores
- Recent alerts list
- System health indicators

### Risk Map (pages/risk_map.py)
- Interactive map showing flight routes
- Color-coded risk levels by city
- Click for detailed metrics

### Trends (pages/trends.py)
- Historical delay trends
- Weather correlation charts
- Seasonal patterns

### Simulator (pages/simulator.py)
- What-if scenario builder
- Impact prediction visualization
- Route comparison tools

### Components
- Metric cards with sparklines
- Geospatial visualizations
- Data refresh controls

## Testing

### Unit Tests
```bash
# Run Flink job unit tests
cd flink
python -m pytest tests/unit/

# Run Spark job unit tests
cd ../spark
python -m pytest tests/unit/

# Run dbt tests
cd ../dbt
dbt test

# Run dashboard tests
cd ../dashboard
python -m pytest tests/
```

### Integration Tests
```bash
# Test end-to-end data flow
cd ../scripts
python generate_test_data.py --volume small
./run_integration_test.sh
```

### Load Testing
```bash
# Simulate high-volume flight data
./load_test.sh --rate 1000 --duration 1h

# Dashboard load testing
locust -f dashboard_locustfile.py
```

## Deployment Options

### Local Development
```bash
# Run all components locally
./scripts/setup.sh
docker-compose up -d
streamlit run dashboard/streamlit_app.py
```

### Cloud Run (Streamlit)
```bash
# Build and deploy to Cloud Run
gcloud run deploy supply-chain-dashboard \
  --image dashboard:latest \
  --platform managed \
  --region us-central1
```

### Cloud Run (Flink Jobs)
```bash
# Submit Flink jobs to Dataflow or Dataproc
./flink/submit_job.sh anomaly_detector
```

## Future Enhancements

### Machine Learning Improvements
- Implement LSTM networks for temporal delay prediction
- Add reinforcement learning for dynamic routing optimization
- Incorporate NLP for news/social media disruption detection

### Expanded Data Sources
- AIS ship tracking data for maritime logistics
- Railroad traffic data for intermodal transport
- Port congestion metrics

### Advanced Dashboard Features
- Real-time global disruption map with drill-down
- Mobile-responsive design
- Push notifications for high-risk alerts
- Export capabilities (PDF/CSV reports)

### Performance Optimizations
- Implement Flink CEP for pattern detection
- Data compaction for long-term storage
- Incremental dbt processing

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -am 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

Please ensure your code follows the project's coding standards and includes appropriate tests.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Cost Estimation

With free APIs and Streamlit, estimated monthly costs:

| Component | Free Tier | Estimated Cost |
|-----------|----------|----------------|
| OpenSky Network | Unlimited | $0 |
| Open-Meteo | 1,000/day | $0 |
| OurAirports.com | Unlimited | $0 |
| BigQuery | 1TB/month | $0 |
| GCS | 5GB | $0 |
| Cloud Run | 180K vCPU-seconds | ~$0 |
| Streamlit Dashboard | Basic | ~$5-10/month |
| **Total** | | **~$5-10/month** |

## Acknowledgments

- Inspired by real-world supply chain challenges faced by global logistics providers
- Built using open-source technologies: Apache Flink, Apache Spark, dbt, Streamlit
- Leveraging free data sources: OpenSky Network, Open-Meteo, OurAirports
- Google Cloud Platform for scalable, managed infrastructure