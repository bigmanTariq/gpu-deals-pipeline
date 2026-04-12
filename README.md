# Global Logistics & "The Broken Link" (Supply Chain)

A data engineering pipeline that tracks global flight and shipping delays to predict their downstream impact on local delivery estimates, creating a "Digital Twin" of the global supply chain.

## Overview

This project demonstrates enterprise-scale data engineering by building a real-time supply chain risk monitoring system. Using Apache Flink for stream processing and PySpark for batch analytics, the pipeline ingests live flight/shipping data, detects anomalies, correlates with historical patterns, and predicts downstream delivery impacts.

The solution creates actionable insights through a multi-layered data architecture (Bronze/Silver/Gold) that powers dashboards showing "Supply Chain Risk Levels" by city—valuable for logistics companies like Amazon, FedEx, and Maersk optimizing their operations.

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│  FlightRadar24  │───▶│   Apache Flink   │───▶│   GCS (Bronze)   │
│   OpenSky API   │    │ (Stream Processing)│    │   Raw Data       │
└─────────────────┘    └──────────────────┘    └──────────────────┘
                                   │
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
                        │ Risk Dashboard   │
                        └──────────────────┘
                                   │
                                   ▼
                        ┌──────────────────┐
                        │   Looker/Tableau │
                        │   Dashboard      │
                        │   Risk Levels    │
                        │   by City        │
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

## Data Flow

### Streaming Pipeline (Flink)
1. **Ingestion**: PyFlink consumers connect to FlightRadar24/OpenSky APIs for live flight data
2. **Anomaly Detection**: Real-time processing identifies unusual patterns (e.g., 20+ cancellations at major airports)
3. **Storage**: Raw events landed in GCS Bronze layer as Avro/Parquet files
4. **Processing**: Flink jobs enrich data with airport metadata and calculate delay metrics

### Batch Pipeline (Spark)
1. **Historical Analysis**: PySpark processes historical weather data, flight delays, and delivery performance
2. **Pattern Recognition**: Machine learning models identify correlations between weather events in one region and delivery delays in another
3. **Feature Engineering**: Creates features like "weather delay propagation factor" for different city pairs
4. **Storage**: Processed analytics stored in BigQuery for dashboard consumption

### Gold Layer (BigQuery)
- **Supply Chain Risk Scores**: Composite metrics combining real-time anomalies and predicted impacts
- **City-Level Visualization**: Risk levels displayed geographically
- **What-If Scenarios**: Ability to simulate impact of specific events (e.g., "What if Chicago O'Hare closes for 6 hours?")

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
├── dashboard/                  # Visualization components
│   ├── looker/                 # Looker models and dashboards
│   └── tableau/                # Tableau workbooks (optional)
│
├── scripts/                    # Utility scripts
│   ├── setup.sh                # Environment setup script
│   ├── deploy.sh               # Deployment script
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

### Deployment Steps

1. **Clone Repository**
   ```bash
   git clone <repository-url>
   cd gpu-deals-pipeline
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

## Data Sources

### Flight Data
- **FlightRadar24 API**: Real-time flight positions, statuses, and delays
- **OpenSky Network**: Alternative open-source flight tracking data
- **Airport Metadata**: IATA/ICAO codes, coordinates, capacity metrics

### Weather Data
- **NOAA Historical Weather**: Historical precipitation, temperature, wind data
- **Weather Forecast APIs**: Predictive weather data for impact modeling
- **Climate Normals**: Baseline weather patterns for anomaly detection

### Delivery Data
- **Historical Shipping Records**: Package transit times between cities
- **Carrier Performance Metrics**: On-time delivery rates by route
- **Customs Clearance Times**: International shipment processing delays

## Monitoring and Alerting

### Key Metrics
- **Data Freshness**: Latency between event occurrence and processing
- **Anomaly Detection Rate**: Number of anomalies detected per hour
- **Prediction Accuracy**: Comparison of predicted vs actual delays
- **System Throughput**: Events processed per second in Flink jobs

### Alerting Rules
- **High-Risk Detection**: Trigger when supply chain risk score > threshold for major cities
- **Processing Lag Alert**: Notify when Flink job processing lag exceeds 5 minutes
- **Data Quality Alert**: Flag when expected data volumes drop significantly
- **Model Drift Detection**: Alert when prediction accuracy degrades over time

## Configuration

### Environment Variables
- `GCP_PROJECT_ID`: Google Cloud project identifier
- `FLINK_CHECKPOINT_STORAGE`: GCS path for Flink checkpoints
- `BIGQUERY_DATASET`: Target dataset for processed data
- `WEATHER_API_KEY`: API key for weather data services
- `FLIGHT_RADAR24_KEY`: API key for FlightRadar24 (if applicable)

### Tuning Parameters
- Flink checkpoint interval (default: 30 seconds)
- Spark executor memory and cores
- dbt model materialization strategies (view vs table)
- Batch job scheduling frequency (hourly/daily)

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
```

## Future Enhancements

### Machine Learning Improvements
- Implement LSTM networks for temporal delay prediction
- Add reinforcement learning for dynamic routing optimization
- Incorporate NLP for news/social media disruption detection

### Expanded Data Sources
- AIS ship tracking data for maritime logistics
- Railroad traffic data for intermodal transport
- Port congestion metrics from maritime exchanges

### Advanced Visualization
- Real-time global disruption map with drill-down capabilities
- Scenario planning sandbox for "what-if" analysis
- Mobile alerting application for logistics operators

### Performance Optimizations
- Implement Flink CEP (Complex Event Processing) for sophisticated pattern detection
- Add data compaction strategies for long-term storage optimization
- Implement incremental processing in dbt models

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -am 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

Please ensure your code follows the project's coding standards and includes appropriate tests.

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

## Acknowledgments

- Inspired by real-world supply chain challenges faced by global logistics providers
- Built using open-source technologies: Apache Flink, Apache Spark, dbt
- Leveraging Google Cloud Platform for scalable, managed infrastructure