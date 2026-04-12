"""
Weather Analyzer - PySpark Batch Job
Analyzes historical weather patterns and correlates with delivery times.

This job reads from GCS Bronze layer, performs weather pattern analysis,
and outputs to GCS Silver layer for dashboard consumption.

Usage:
    spark-submit weather_analyzer.py --input gs://bucket/weather/ --output gs://bucket/analytics/weather/
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    FloatType,
    IntegerType,
    TimestampType,
    DateType,
)
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.ml import Pipeline
import argparse
import logging
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def create_spark_session(app_name: str = "WeatherAnalyzer") -> SparkSession:
    """Create and configure Spark session."""
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "org.apache.spark.sql.hive.HiveExtensions")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.dynamicAllocation.enabled", "true")
        .config("spark.dynamicAllocation.minExecutors", "1")
        .config("spark.dynamicAllocation.maxExecutors", "10")
        .getOrCreate()
    )


def define_weather_schema():
    """Define schema for incoming weather data from Open-Meteo."""
    return StructType(
        [
            StructField("city", StringType(), False),
            StructField("country", StringType(), True),
            StructField("latitude", FloatType(), True),
            StructField("longitude", FloatType(), True),
            StructField("temperature_2m_max", FloatType(), True),
            StructField("temperature_2m_min", FloatType(), True),
            StructField("temperature_2m_mean", FloatType(), True),
            StructField("precipitation_sum", FloatType(), True),
            StructField("rain_sum", FloatType(), True),
            StructField("snowfall_sum", FloatType(), True),
            StructField("wind_speed_10m_max", FloatType(), True),
            StructField("wind_direction_10m_dominant", FloatType(), True),
            StructField("weather_code", IntegerType(), True),
            StructField("time", TimestampType(), True),
            StructField("ingestion_timestamp", TimestampType(), False),
        ]
    )


def categorize_weather(precip_mm: float, snow_cm: float, code: int) -> str:
    """Categorize weather type based on conditions."""
    if snow_cm is not None and snow_cm > 0:
        return "snow"
    elif precip_mm is not None and precip_mm > 0:
        return "rain"
    elif code is not None and code > 50:
        return "fog"
    else:
        return "clear"


def calculate_severity(wind_max: float, precip_mm: float) -> str:
    """Calculate weather severity level."""
    if wind_max > 20 or precip_mm > 50:
        return "critical"
    elif wind_max > 15 or precip_mm > 25:
        return "high"
    elif wind_max > 10 or precip_mm > 10:
        return "medium"
    else:
        return "low"


def calculate_flight_impact(
    wind_max: float, precip_mm: float, visibility: float
) -> float:
    """Calculate impact score on flight operations (0-1)."""
    impact = 0.0
    if wind_max > 20:
        impact += 0.4
    elif wind_max > 10:
        impact += 0.2

    if precip_mm > 50:
        impact += 0.4
    elif precip_mm > 25:
        impact += 0.2
    elif precip_mm > 10:
        impact += 0.1

    if visibility is not None and visibility < 1000:
        impact += 0.2

    return min(impact, 1.0)


def calculate_delivery_impact(precip_mm: float, temp: float, wind_max: float) -> float:
    """Calculate impact score on delivery operations (0-1)."""
    impact = 0.0

    if precip_mm > 50:
        impact += 0.5
    elif precip_mm > 25:
        impact += 0.3
    elif precip_mm > 10:
        impact += 0.1

    if abs(temp) < 0 or abs(temp) > 35:
        impact += 0.3

    if wind_max > 15:
        impact += 0.2

    return min(impact, 1.0)


def run_weather_analysis(
    spark: SparkSession, input_path: str, output_path: str, lookback_days: int = 30
):
    """Main weather analysis pipeline."""
    logger.info(
        f"Starting weather analysis - input: {input_path}, output: {output_path}"
    )

    schema = define_weather_schema()

    df = spark.read.schema(schema).option("mode", "PERMISSIVE").parquet(input_path)

    logger.info(f"Loaded {df.count()} weather records")

    reference_date = datetime.now() - timedelta(days=lookback_days)
    df_filtered = df.filter(F.col("time") >= F.lit(reference_date))

    df_enriched = (
        df_filtered.withColumn("weather_date", F.col("time").cast(DateType()))
        .withColumn(
            "weather_type",
            F.udf(categorize_weather)(
                F.col("precipitation_sum"), F.col("snowfall_sum"), F.col("weather_code")
            ),
        )
        .withColumn(
            "severity",
            F.udf(calculate_severity)(
                F.col("wind_speed_10m_max"), F.col("precipitation_sum")
            ),
        )
        .withColumn(
            "flight_operations_impact",
            F.udf(calculate_flight_impact)(
                F.col("wind_speed_10m_max"), F.col("precipitation_sum"), F.lit(10000)
            ),
        )
        .withColumn(
            "delivery_operations_impact",
            F.udf(calculate_delivery_impact)(
                F.col("precipitation_sum"),
                F.col("temperature_2m_mean"),
                F.col("wind_speed_10m_max"),
            ),
        )
        .withColumn("processing_timestamp", F.lit(datetime.utcnow()))
    )

    weather_daily = df_enriched.groupBy("city", "weather_date").agg(
        F.first("country").alias("country"),
        F.first("latitude").alias("latitude"),
        F.first("longitude").alias("longitude"),
        F.max("temperature_2m_max").alias("temperature_max"),
        F.min("temperature_2m_min").alias("temperature_min"),
        F.avg("temperature_2m_mean").alias("temperature_mean"),
        F.sum("precipitation_sum").alias("precipitation_mm"),
        F.max("wind_speed_10m_max").alias("wind_speed_max"),
        F.max("wind_direction_10m_dominant").alias("wind_direction"),
        F.first("weather_type").alias("weather_type"),
        F.max("severity").alias("severity"),
        F.max("flight_operations_impact").alias("flight_operations_impact"),
        F.max("delivery_operations_impact").alias("delivery_operations_impact"),
        F.count("*").alias("record_count"),
    )

    output_df = weather_daily.withColumn(
        "weather_id", F.concat_ws("_", F.col("city"), F.col("weather_date"))
    ).withColumn("processing_timestamp", F.lit(datetime.utcnow()))

    logger.info(f"Writing {output_df.count()} weather records to {output_path}")

    output_df.write.mode("overwrite").partitionBy("weather_date").parquet(output_path)

    logger.info("Weather analysis completed successfully")

    return output_df


def main():
    parser = argparse.ArgumentParser(description="Weather Analytics Batch Job")
    parser.add_argument(
        "--input", required=True, help="GCS input path for weather data"
    )
    parser.add_argument("--output", required=True, help="GCS output path for analytics")
    parser.add_argument(
        "--lookback-days", type=int, default=30, help="Number of days to analyze"
    )
    parser.add_argument("--app-name", default="WeatherAnalyzer", help="Spark app name")

    args = parser.parse_args()

    spark = create_spark_session(args.app_name)

    try:
        run_weather_analysis(spark, args.input, args.output, args.lookback_days)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
