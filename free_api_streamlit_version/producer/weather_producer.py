"""
Weather Producer - Polls Open-Meteo API and publishes to Pub/Sub.

This producer fetches historical weather data for major logistics hubs
and publishes to Pub/Sub. Uses free Open-Meteo API (no key required).

Usage:
    python weather_producer.py --project_id $GCP_PROJECT --interval 3600
"""

import argparse
import json
import signal
import time
from datetime import datetime, timezone, timedelta
from typing import List, Dict, Any, Optional

from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.types import PubsubMessage
import requests

from common.logging_config import StructuredLogger, get_logger
from common.validator import validate_weather_records, SchemaValidationResult


# Major logistics hubs
MAJOR_HUBS = [
    {"city": "Chicago", "lat": 41.8781, "lon": -87.6298},
    {"city": "New York", "lat": 40.7128, "lon": -74.0060},
    {"city": "Los Angeles", "lat": 34.0522, "lon": -118.2437},
    {"city": "Atlanta", "lat": 33.7490, "lon": -84.3880},
    {"city": "London", "lat": 51.5074, "lon": -0.1278},
    {"city": "Paris", "lat": 48.8566, "lon": 2.3522},
    {"city": "Tokyo", "lat": 35.6762, "lon": 139.6503},
    {"city": "Frankfurt", "lat": 50.1109, "lon": 8.6821},
    {"city": "Shanghai", "lat": 31.2304, "lon": 121.4737},
    {"city": "Hong Kong", "lat": 22.3193, "lon": 114.1694},
]

logger: Optional[StructuredLogger] = None
publisher: Optional[pubsub_v1.PublisherClient] = None
topic_path: str = ""


def fetch_weather_for_hub(hub: Dict) -> List[Dict]:
    """Fetch weather for a single hub.

    Args:
        hub: Dictionary with city, lat, lon

    Returns:
        List of weather records
    """
    # Get last 7 days
    end_date = datetime.now().date()
    start_date = end_date - timedelta(days=7)

    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude": hub["lat"],
        "longitude": hub["lon"],
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "daily": ",".join(
            [
                "temperature_2m_max",
                "temperature_2m_min",
                "temperature_2m_mean",
                "precipitation_sum",
                "rain_sum",
                "snowfall_sum",
                "wind_speed_10m_max",
                "wind_direction_10m_dominant",
                "weather_code",
            ]
        ),
        "timezone": "auto",
    }

    try:
        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()
        data = response.json()

        records = []
        if "daily" in data:
            daily = data["daily"]
            for i, date in enumerate(daily.get("time", [])):
                records.append(
                    {
                        "city": hub["city"],
                        "country": "USA"
                        if hub["city"]
                        in ["Chicago", "New York", "Los Angeles", "Atlanta"]
                        else "Other",
                        "latitude": hub["lat"],
                        "longitude": hub["lon"],
                        "time": daily["time"][i]
                        if i < len(daily.get("time", []))
                        else date,
                        "temperature_2m_max": daily["temperature_2m_max"][i]
                        if i < len(daily.get("temperature_2m_max", [0]))
                        else None,
                        "temperature_2m_min": daily["temperature_2m_min"][i]
                        if i < len(daily.get("temperature_2m_min", [0]))
                        else None,
                        "precipitation_sum": daily["precipitation_sum"][i]
                        if i < len(daily.get("precipitation_sum", [0]))
                        else 0,
                        "rain_sum": daily["rain_sum"][i]
                        if i < len(daily.get("rain_sum", [0]))
                        else 0,
                        "snowfall_sum": daily["snowfall_sum"][i]
                        if i < len(daily.get("snowfall_sum", [0]))
                        else 0,
                        "wind_speed_10m_max": daily["wind_speed_10m_max"][i]
                        if i < len(daily.get("wind_speed_10m_max", [0]))
                        else 0,
                        "wind_direction_10m_dominant": daily[
                            "wind_direction_10m_dominant"
                        ][i]
                        if i < len(daily.get("wind_direction_10m_dominant", [0]))
                        else None,
                        "weather_code": daily["weather_code"][i]
                        if i < len(daily.get("weather_code", [0]))
                        else 0,
                        "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                    }
                )

        return records

    except requests.exceptions.RequestException as e:
        logger.error("fetch_weather", f"Failed to fetch for {hub['city']}: {str(e)}")
        return []


def fetch_all_weather() -> Dict[str, Any]:
    """Fetch weather for all hubs."""
    start_time = datetime.now(timezone.utc)
    all_records = []
    failed_hubs = []

    for hub in MAJOR_HUBS:
        records = fetch_weather_for_hub(hub)
        all_records.extend(records)

    latency_ms = (datetime.now(timezone.utc) - start_time).total_seconds() * 1000

    logger.log_api_success(
        operation="fetch_weather",
        success_count=len(MAJOR_HUBS) - len(failed_hubs),
        total_count=len(MAJOR_HUBS),
    )

    return {
        "success": True,
        "data": all_records,
        "latency_ms": latency_ms,
        "record_count": len(all_records),
    }


def validate_and_publish(records: List[Dict]) -> SchemaValidationResult:
    """Validate records and publish to Pub/Sub."""
    result = validate_weather_records(records)

    if result.records:
        for record in result.records:
            message = PubsubMessage(
                data=json.dumps(record).encode("utf-8"),
                attributes={
                    "component": "weather_producer",
                    "city": record.get("city", ""),
                    "ingestion_timestamp": record.get("ingestion_timestamp", ""),
                },
            )
            publisher.publish(topic_path, message).result()

        logger.info(
            "publish",
            f"Published {len(result.records)} weather records",
            metrics={"published_count": len(result.records)},
        )

    return result


def run_producer(interval_seconds: int = 3600):
    """Main producer loop."""
    logger.info(
        "producer_start",
        f"Starting weather producer (interval: {interval_seconds}s)",
        metrics={"interval_seconds": interval_seconds, "hub_count": len(MAJOR_HUBS)},
    )

    running = True

    def signal_handler(signum, frame):
        nonlocal running
        logger.info("producer_stop", "Stopping producer...")
        running = False

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    while running:
        result = fetch_all_weather()

        if result["success"] and result["data"]:
            validation_result = validate_and_publish(result["data"])

            logger.info(
                "producer_cycle",
                "Weather cycle completed",
                metrics={
                    "fetched_count": result["record_count"],
                    "valid_count": validation_result.valid_count,
                    "latency_ms": result["latency_ms"],
                },
            )

        elapsed = (datetime.now(timezone.utc) - start_time).total_seconds()
        sleep_time = max(0, interval_seconds - elapsed)

        if running and sleep_time > 0:
            time.sleep(sleep_time)

    logger.info("producer_stop", "Producer stopped")


def main():
    global logger, publisher, topic_path, start_time

    parser = argparse.ArgumentParser(description="Weather Producer")
    parser.add_argument("--project_id", required=True)
    parser.add_argument("--interval", type=int, default=3600)
    parser.add_argument("--topic", default="weather")
    parser.add_argument("--dry_run", action="store_true")

    args = parser.parse_args()

    logger = get_logger("weather_producer")
    start_time = datetime.now(timezone.utc)

    if args.dry_run:
        run_producer(interval_seconds=args.interval)
        return

    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project_id, args.topic)

    try:
        run_producer(interval_seconds=args.interval)
    except Exception as e:
        logger.critical("producer_crash", f"Crashed: {str(e)}")
        raise


if __name__ == "__main__":
    main()
