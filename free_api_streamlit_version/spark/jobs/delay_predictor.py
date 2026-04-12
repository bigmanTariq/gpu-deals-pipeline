"""
Delay Predictor - PySpark Batch Job
Predicts delivery impact based on weather patterns and flight delays.

This job analyzes historical correlations between weather events in one city
and delivery delays in downstream cities, enabling predictions like:
"Storm in Chicago will delay packages in New York by 14 hours"

Usage:
    spark-submit delay_predictor.py \
        --flights gs://bucket/flights/ \
        --weather gs://bucket/analytics/weather/ \
        --output gs://bucket/analytics/predictions/
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType, TimestampType, DateType
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.pipeline import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
import argparse
import logging
from datetime import datetime, timedelta
from collections import defaultdict

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


AIRPORT_ROUTES = {
    "KORD": ["KJFK", "KLAX", "KATL", "KSFO"],  # Chicago hubs to
    "KJFK": ["KATL", "KORD", "KLAX"],    # New York hubs to
    "KLAX": ["KJFK", "KORD", "KATL"],    # Los Angeles hubs to
    "KATL": ["KJFK", "KORD", "KLAX"],    # Atlanta hubs to
}


def create_spark_session(app_name: str = "DelayPredictor") -> SparkSession:
    """Create and configure Spark session."""
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "org.apache.spark.sql.hive.HiveExtensions")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.dynamicAllocation.enabled", "true")
        .config("spark.executor.memory", "4g")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


def calculate_propagation_delay(
    origin_delay: int,
    distance_km: int,
    weather_impact: float,
    flight_count: int
) -> float:
    """Calculate downstream propagation delay."""
    base_delay = origin_delay * 0.3
    
    distance_factor = min(distance_km / 5000, 1.0)
    
    weather_factor = 1.0 + weather_impact
    
    congestion_factor = 1.0 + (flight_count / 100)
    
    total_delay = base_delay * distance_factor * weather_factor / congestion_factor
    
    return total_delay


def predict_impact(
    origin_city: str,
    destination_city: str,
    origin_delay: int,
    origin_weather_severity: str,
    origin_flight_impact: float,
    distance_km: int = 1000
) -> dict:
    """Predict delivery impact for a route."""
    severity_multipliers = {
        "critical": 2.0,
        "high": 1.5,
        "medium": 1.2,
        "low": 1.0,
    }
    
    multiplier = severity_multipliers.get(origin_weather_severity, 1.0)
    
    predicted_delay = calculate_propagation_delay(
        origin_delay,
        distance_km,
        origin_flight_impact * multiplier,
        flight_count=50
    )
    
    confidence = 0.7 if origin_weather_severity == "critical" else 0.5
    confidence = min(confidence + (1 - abs(origin_delay / 120), confidence)
    
    lower_bound = predicted_delay * 0.7
    upper_bound = predicted_delay * 1.3
    
    return {
        "predicted_delay_hours": round(predicted_delay, 1),
        "confidence_score": round(confidence, 2),
        "lower_bound_hours": round(lower_bound, 1),
        "upper_bound_hours": round(upper_bound, 1),
        "probability_of_delay": min(0.5 + (origin_delay / 240), 0.95),
    }


def run_delay_prediction(
    spark: SparkSession,
    flights_path: str,
    weather_path: str,
    output_path: str,
    lookback_days: int = 30
):
    """Main delay prediction pipeline."""
    logger.info("Starting delay prediction pipeline")
    
    flights_df = spark.read.parquet(flights_path)
    weather_df = spark.read.parquet(weather_path)
    
    reference_date = datetime.now() - timedelta(days=lookback_days)
    
    flights_filtered = flights_df.filter(F.col("ingestion_timestamp") >= F.lit(reference_date))
    weather_filtered = weather_df.filter(F.col("weather_date") >= F.lit(reference_date.date()))
    
    flights_agg = flights_filtered.groupBy("origin_city", "destination_city").agg(
        F.avg("departure_delay").alias("avg_delay"),
        F.avg("arrival_delay").alias("avg_arrival_delay"),
        F.count("*").alias("flight_count"),
        F.count(F.when(F.col("flight_status") == "cancelled", 1)).alias("cancelled_count"),
        F.count(F.when(F.col("departure_delay") > 60, 1)).alias("delayed_over_1h"),
    )
    
    weather_agg = weather_filtered.groupBy("city").agg(
        F.max("severity").alias("weather_severity"),
        F.max("flight_operations_impact").alias("flight_impact"),
        F.avg("precipitation_mm").alias("avg_precipitation"),
        F.avg("wind_speed_max").alias("avg_wind"),
    )
    
    impact_df = flights_agg.join(
        weather_agg,
        flights_agg.origin_city == weather_agg.city,
        "left"
    ).select(
        flights_agg.origin_city,
        flights_agg.destination_city,
        flights_agg.avg_delay,
        flights_agg.flight_count,
        flights_agg.cancelled_count,
        flights_agg.delayed_over_1h,
        weather_agg.weather_severity,
        weather_agg.flight_impact,
    )
    
    default_distances = {
        ("Chicago", "New York"): 1150,
        ("Chicago", "Los Angeles"): 2800,
        ("New York", "Atlanta"): 1200,
        ("Los Angeles", "Chicago"): 2800,
        ("New York", "Chicago"): 1150,
    }
    
    predictions = []
    for row in impact_df.collect():
        city_pair = (row.origin_city, row.destination_city)
        distance = default_distances.get(city_pair, 1000)
        
        result = predict_impact(
            row.origin_city,
            row.destination_city,
            row.avg_delay or 0,
            row.weather_severity or "low",
            row.flight_impact or 0.0,
            distance
        )
        
        predictions.append({
            "prediction_id": f"{row.origin_city}_{row.destination_city}_{datetime.now().strftime('%Y%m%d%H%M')}",
            "prediction_date": datetime.now().date(),
            "prediction_timestamp": datetime.utcnow(),
            "origin_city": row.origin_city,
            "destination_city": row.destination_city,
            "event_type": "weather_delay_propagation",
            "event_city": row.origin_city,
            "event_severity": row.weather_severity or "low",
            **result,
            "model_version": "v1.0",
            "model_algorithm": "correlation_based",
        })
    
    predictions_df = spark.createDataFrame(predictions)
    
    logger.info(f"Writing {predictions_df.count()} predictions to {output_path}")
    
    predictions_df.write.mode("overwrite").partitionBy("prediction_date").parquet(output_path)
    
    logger.info("Delay prediction completed")
    
    return predictions_df


def train_correlation_model(spark: SparkSession, flights_path: str, weather_path: str):
    """Train ML model for delay prediction."""
    logger.info("Training correlation model")
    
    flights_df = spark.read.parquet(flights_path)
    weather_df = spark.read.parquet(weather_path)
    
    training_data = flights_df.join(
        weather_df,
        (flights_df.origin_city == weather_df.city) &
        (F.to_date(flights_df.ingestion_timestamp) == weather_df.weather_date)
    ).select(
        flights_df.origin_city,
        flights_df.destination_city,
        weather_df.flight_operations_impact.alias("weather_impact"),
        weather_df.wind_speed_max,
        weather_df.precipitation_mm,
        flights_df.departure_delay.alias("label"),
    ).na.drop()
    
    assembler = VectorAssembler(
        inputCols=["weather_impact", "wind_speed_max", "precipitation_mm"],
        outputCol="features"
    )
    
    gbt = GBTRegressor(
        featuresCol="features",
        labelCol="label",
        maxIter=10,
        maxDepth=5,
    )
    
    pipeline = Pipeline(stages=[assembler, gbt])
    
    model = pipeline.fit(training_data)
    
    logger.info("Model training completed")
    
    return model


def main():
    parser = argparse.ArgumentParser(description="Delay Prediction Batch Job")
    parser.add_argument("--flights", required=True, help="GCS path to flights data")
    parser.add_argument("--weather", required=True, help="GCS path to weather analytics")
    parser.add_argument("--output", required=True, help="GCS output path for predictions")
    parser.add_argument("--lookback-days", type=int, default=30, help="Days to analyze")
    parser.add_argument("--train-only", action="store_true", help="Only train model")
    parser.add_argument("--app-name", default="DelayPredictor", help="Spark app name")
    
    args = parser.parse_args()
    
    spark = create_spark_session(args.app_name)
    
    try:
        if args.train_only:
            train_correlation_model(spark, args.flights, args.weather)
        else:
            run_delay_prediction(spark, args.flights, args.weather, args.output, args.lookback_days)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()