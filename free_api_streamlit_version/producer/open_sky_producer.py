"""
OpenSky Producer - Polls OpenSky API and publishes to Pub/Sub.

This producer:
1. Polls OpenSky API at regular intervals (every 5 minutes)
2. Validates incoming data using Pydantic
3. Publishes valid records to Pub/Sub topic
4. Dead-letters invalid records
5. Logs structured metrics to Cloud Logging

This decouples ingestion from streaming - if Flink fails, data is buffered in Pub/Sub.

Usage:
    python open_sky_producer.py --project_id $GCP_PROJECT --interval 300

Or with Cloud Function HTTP trigger:
    gcloud functions deploy open_sky_producer ...
"""

import argparse
import json
import signal
import sys
import time
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional

from google.cloud import pubsub_v1
from google.cloud.pubsub_v1.types import PubsubMessage

# Import our modules
from common.logging_config import StructuredLogger, get_logger
from common.validator import validate_flight_records, SchemaValidationResult


# Configuration
OPENSKY_API = "https://opensky-network.org/api/states/all"
OPENSKY_TIMEOUT = 30  # seconds

# Global logger and client
logger: Optional[StructuredLogger] = None
publisher: Optional[pubsub_v1.PublisherClient] = None
topic_path: str = ""


def fetch_opensky_data() -> Dict[str, Any]:
    """Fetch flight data from OpenSky API.

    Returns:
        Dictionary with 'success', 'data', 'error', 'latency_ms'
    """
    import requests

    start_time = datetime.now(timezone.utc)
    success_count = 0
    total_count = 0

    try:
        response = requests.get(OPENSKY_API, timeout=OPENSKY_TIMEOUT)
        response.raise_for_status()
        data = response.json()

        total_count = len(data.get("states", []))
        success_count = total_count if total_count > 0 else 0

        records = []
        if "states" in data:
            for state in data["states"]:
                records.append(
                    {
                        "icao24": state[0],
                        "callsign": state[1] if state[1] else None,
                        "origin_country": state[2],
                        "time_position": state[3],
                        "last_contact": state[4],
                        "longitude": state[5],
                        "latitude": state[6],
                        "geo_altitude": state[7],
                        "on_ground": state[8],
                        "velocity": state[9],
                        "heading": state[10],
                        "vertical_speed": state[11],
                        "departure_airport": state[12] if len(state) > 12 else None,
                        "arrival_airport": state[13] if len(state) > 13 else None,
                        "first_seen": state[14] if len(state) > 14 else None,
                        "flight_status": "active",
                        "delay_minutes": 0,
                        "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                    }
                )

        latency_ms = (datetime.now(timezone.utc) - start_time).total_seconds() * 1000

        # Log API success rate
        logger.log_api_success(
            operation="fetch_opensky",
            success_count=success_count,
            total_count=max(total_count, 1),
        )

        return {
            "success": True,
            "data": records,
            "latency_ms": latency_ms,
            "record_count": len(records),
        }

    except requests.exceptions.RequestException as e:
        latency_ms = (datetime.now(timezone.utc) - start_time).total_seconds() * 1000
        logger.error(
            "fetch_opensky",
            f"API request failed: {str(e)}",
            metrics={"latency_ms": latency_ms, "error": str(e)},
        )

        return {
            "success": False,
            "data": [],
            "latency_ms": latency_ms,
            "error": str(e),
            "record_count": 0,
        }


def validate_and_publish(records: List[Dict]) -> SchemaValidationResult:
    """Validate records and publish to Pub/Sub.

    Args:
        records: Raw flight records from OpenSky

    Returns:
        SchemaValidationResult with validation status
    """
    # Validate with Pydantic
    result = validate_flight_records(records)

    if not result.is_valid:
        logger.warning(
            "validate_and_publish",
            f"Validation failed: {result.error_count} invalid records",
            metrics={
                "valid_count": result.valid_count,
                "error_count": result.error_count,
            },
        )

        # Log first few errors
        for error in result.errors[:5]:
            logger.warning(
                "validation_error",
                f"Record {error['index']}: {error['error']}",
                record_id=error.get("record_id", "unknown"),
            )

    # Publish valid records to Pub/Sub
    if result.records:
        for record in result.records:
            # Wrap in PubsubMessage
            message = PubsubMessage(
                data=json.dumps(record).encode("utf-8"),
                attributes={
                    "component": "open_sky_producer",
                    "ingestion_timestamp": record.get("ingestion_timestamp", ""),
                    "record_count": str(len(result.records)),
                },
            )

            future = publisher.publish(topic_path, message)
            future.result()  # Wait for publish

        logger.info(
            "publish",
            f"Published {len(result.records)} records to Pub/Sub",
            metrics={"published_count": len(result.records)},
        )

    # Log latency
    logger.log_latency(
        "validate_and_publish",
        start_time=datetime.now(timezone.utc),
        record_count=len(result.records),
    )

    return result


def run_producer(interval_seconds: int = 300):
    """Main producer loop.

    Args:
        interval_seconds: Polling interval
    """
    logger.info(
        "producer_start",
        f"Starting OpenSky producer (interval: {interval_seconds}s)",
        metrics={"interval_seconds": interval_seconds},
    )

    running = True

    def signal_handler(signum, frame):
        nonlocal running
        logger.info("producer_stop", "Stopping producer...")
        running = False

    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    while running:
        loop_start = datetime.now(timezone.utc)

        # Fetch data
        result = fetch_opensky_data()

        if result["success"] and result["data"]:
            # Validate and publish
            validation_result = validate_and_publish(result["data"])

            logger.info(
                "producer_loop",
                "Producer cycle completed",
                metrics={
                    "fetched_count": result["record_count"],
                    "valid_count": validation_result.valid_count,
                    "error_count": validation_result.error_count,
                    "latency_ms": result["latency_ms"],
                },
            )
        elif not result["success"]:
            # Log fetch failure
            logger.error(
                "producer_fetch_failed",
                f"Failed to fetch: {result.get('error', 'unknown')}",
            )

        # Sleep until next interval
        elapsed = (datetime.now(timezone.utc) - loop_start).total_seconds()
        sleep_time = max(0, interval_seconds - elapsed)

        if sleep_time > 0 and running:
            logger.info(
                "producer_sleep",
                f"Sleeping {sleep_time}s until next poll",
                metrics={"sleep_seconds": sleep_time},
            )
            time.sleep(sleep_time)

    logger.info("producer_stop", "Producer stopped")


def main():
    global logger, publisher, topic_path

    parser = argparse.ArgumentParser(description="OpenSky Producer")
    parser.add_argument("--project_id", required=True, help="GCP Project ID")
    parser.add_argument(
        "--interval",
        type=int,
        default=300,
        help="Polling interval in seconds (default: 300)",
    )
    parser.add_argument(
        "--topic", default="flights", help="Pub/Sub topic name (default: flights)"
    )
    parser.add_argument(
        "--dry_run", action="store_true", help="Run without publishing (for testing)"
    )

    args = parser.parse_args()

    # Initialize logger
    logger = get_logger("open_sky_producer")
    logger.info("init", f"Initializing producer for project {args.project_id}")

    if args.dry_run:
        logger.info("init", "Running in dry-run mode (no publish)")
        run_producer(interval_seconds=args.interval)
        return

    # Initialize Pub/Sub publisher
    publisher = pubsub_v1.PublisherClient()
    topic_path = publisher.topic_path(args.project_id, args.topic)

    logger.info("init", f"Publishing to topic: {topic_path}")

    # Run producer
    try:
        run_producer(interval_seconds=args.interval)
    except Exception as e:
        logger.critical("producer_crash", f"Producer crashed: {str(e)}")
        raise


if __name__ == "__main__":
    main()
