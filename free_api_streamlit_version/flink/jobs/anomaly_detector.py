"""
Anomaly Detector - PyFlink Streaming Job (Pub/Sub Consumer)

This job consumes from Pub/Sub instead of polling directly.
This provides:
1. Decoupled ingestion - producer can fail without losing data
2. Buffered data - Flink can consume at its own pace
3. Exactly-once processing - checkpointed state

Usage:
    pyflink run anomaly_detector.py \
        --project_id $GCP_PROJECT \
        --subscription flights_consumer \
        --mode production
"""

from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.connectors.pubsub import (
    PubSubSource,
    PubSubDeserializationSchema,
)
from pyflink.datastream.functions import MapFunction, ProcessFunction, RuntimeContext
from pyflink.common import Types, Row, Configuration
import json
import logging
from datetime import datetime
from typing import Any, Dict, Optional

from common.logging_config import StructuredLogger, get_logger
from common.validator import OpenSkyFlight, ValidationError


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
CANCELLATION_THRESHOLD = 0.2
DELAY_THRESHOLD_MINUTES = 60

MAJOR_AIRPORTS = {
    "KJFK": {"city": "New York", "region": "Northeast"},
    "KORD": {"city": "Chicago", "region": "Midwest"},
    "KLAX": {"city": "Los Angeles", "region": "West"},
    "KATL": {"city": "Atlanta", "region": "Southeast"},
    "KSFO": {"city": "San Francisco", "region": "West"},
    "EGLL": {"city": "London", "region": "Europe"},
    "LFPG": {"city": "Paris", "region": "Europe"},
    "EHAM": {"city": "Amsterdam", "region": "Europe"},
    "ZBAA": {"city": "Beijing", "region": "Asia"},
    "RJTT": {"city": "Tokyo", "region": "Asia"},
}


class PubSubToFlightMapper(MapFunction):
    """Convert Pub/Sub message to flight dictionary."""

    def __init__(self, structured_logger: StructuredLogger):
        self.structured_logger = structured_logger
        self.valid_count = 0
        self.error_count = 0

    def map(self, value: tuple) -> Optional[Dict]:
        """Convert (data, attributes) tuple to flight dict."""
        data_bytes, attributes = value
        data_str = data_bytes.decode("utf-8")

        try:
            flight = json.loads(data_str)
            self._validate_flight(flight)
            self.valid_count += 1
            return flight
        except json.JSONDecodeError as e:
            self.error_count += 1
            logger.warning(f"JSON decode error: {e}")
            return None

    def _validate_flight(self, flight: Dict) -> None:
        """Validate flight with Pydantic."""
        try:
            OpenSkyFlight(**flight)
        except ValidationError as e:
            self.structured_logger.warning(
                "pubsub_message",
                f"Invalid flight record: {e.errors()}",
                record_id=flight.get("icao24", "unknown"),
            )


class EnrichFlightData(MapFunction):
    """Enrich flight data with airport metadata."""

    def map(self, flight: Dict) -> Dict:
        dep = flight.get("departure_airport")
        arr = flight.get("arrival_airport")

        if dep and dep in MAJOR_AIRPORTS:
            flight["departure_city"] = MAJOR_AIRPORTS[dep]["city"]
            flight["departure_region"] = MAJOR_AIRPORTS[dep]["region"]

        if arr and arr in MAJOR_AIRPORTS:
            flight["arrival_city"] = MAJOR_AIRPORTS[arr]["city"]
            flight["arrival_region"] = MAJOR_AIRPORTS[arr]["region"]

        return flight


class AnomalyDetector(ProcessFunction):
    """Detect anomalies using sliding window."""

    def __init__(self, window_minutes: int = 60):
        self.window_size = window_minutes
        self.flight_counts = None
        self.cancelled_counts = None
        self.delay_sums = None

    def open(self, runtime_context: RuntimeContext):
        self.flight_counts = runtime_context.get_state(
            Types.MAP(Types.STRING, Types.INT)
        )
        self.cancelled_counts = runtime_context.get_state(
            Types.MAP(Types.STRING, Types.INT)
        )
        self.delay_sums = runtime_context.get_state(Types.MAP(Types.STRING, Types.LONG))

    def process_element(self, flight: Dict, ctx: ProcessFunction.Context):
        """Process each flight record."""
        airport = flight.get("departure_airport")
        if not airport:
            return

        # Update state
        counts = self.flight_counts.value() or {}
        cancelled = self.cancelled_counts.value() or {}
        delays = self.delay_sums.value() or {}

        counts[airport] = counts.get(airport, 0) + 1

        status = flight.get("flight_status", "active")
        if status == "cancelled":
            cancelled[airport] = cancelled.get(airport, 0) + 1

        delay = flight.get("delay_minutes", 0) or 0
        delays[airport] = delays.get(airport, 0) + delay

        self.flight_counts.update(counts)
        self.cancelled_counts.update(cancelled)
        self.delay_sums.update(delays)

        # Check for anomalies
        for ap, count in counts.items():
            if count >= 10:
                cancel_rate = cancelled.get(ap, 0) / count
                avg_delay = delays.get(ap, 0) / count

                yield Row(
                    anomaly_id=f"{ap}_{datetime.utcnow().strftime('%Y%m%d%H%M')}",
                    detection_timestamp=datetime.utcnow().isoformat(),
                    anomaly_type="high_cancellation_rate"
                    if cancel_rate > CANCELLATION_THRESHOLD
                    else "excessive_delay",
                    severity="critical"
                    if cancel_rate > 0.5 or avg_delay > 120
                    else "high"
                    if cancel_rate > CANCELLATION_THRESHOLD or avg_delay > 60
                    else "medium",
                    city=ap,
                    airport_code=ap,
                    description=f"{'Cancellation rate' if cancel_rate > CANCELLATION_THRESHOLD else 'Avg delay'} {cancel_rate * 100:.1f}%",
                    metric_name="cancellation_rate"
                    if cancel_rate > CANCELLATION_THRESHOLD
                    else "avg_delay",
                    current_value=cancel_rate
                    if cancel_rate > CANCELLATION_THRESHOLD
                    else avg_delay,
                    threshold=CANCELLATION_THRESHOLD
                    if cancel_rate > CANCELLATION_THRESHOLD
                    else DELAY_THRESHOLD_MINUTES,
                    deviation=0,
                    window_minutes=self.window_size,
                    flight_count=count,
                    is_resolved=False,
                )


class PubSubSink(MapFunction):
    """Sink results back to Pub/Sub (for alerts topic)."""

    def __init__(self, project_id: str, topic: str = "anomalies"):
        self.project_id = project_id
        self.topic = topic
        self.publisher = None

    def open(self, runtime_context: RuntimeContext):
        from google.cloud import pubsub_v1

        self.publisher = pubsub_v1.PublisherClient()

    def map(self, row: Row):
        import base64

        data = {
            "anomaly_id": row.anomaly_id,
            "detection_timestamp": row.detection_timestamp,
            "anomaly_type": row.anomaly_type,
            "severity": row.severity,
            "city": row.city,
            "description": row.description,
        }

        if self.publisher:
            topic_path = self.publisher.topic_path(self.project_id, self.topic)
            message = pubsub_v1.types.PubsubMessage(
                data=json.dumps(data).encode("utf-8")
            )
            self.publisher.publish(topic_path, message)


def create_env() -> StreamExecutionEnvironment:
    """Create Flink streaming environment."""
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.enable_checkpointing(30)

    config = Configuration()
    config.set_integer("execution.checkpointing.interval", 30)
    config.set_string("execution.checkpointing.mode", "exactly_once")

    return env


def run_from_pubsub(
    env: StreamExecutionEnvironment, project_id: str, subscription: str
):
    """Run job consuming from Pub/Sub."""

    structured_logger = get_logger("anomaly_detector")

    # Source from Pub/Sub
    source = PubSubSource(
        project_id=project_id,
        subscription=subscription,
        deserialization_schema=PubSubDeserializationSchema.json(),
    )

    flights = env.add_source(source)

    # Map to flight dict
    mapper = PubSubToFlightMapper(structured_logger)
    validated = flights.map(mapper)

    # Filter None (invalid)
    valid_flights = validated.filter(lambda x: x is not None)

    # Enrich
    enriched = valid_flights.map(EnrichFlightData())

    # Detect anomalies
    anomalies = enriched.process(AnomalyDetector(window_minutes=60))

    # Print to stdout for debugging
    anomalies.print()

    return anomalies


def run_local_test(env: StreamExecutionEnvironment):
    """Run local test with sample data."""

    sample_data = [
        {
            "icao24": "abc123",
            "callsign": "AA123",
            "departure_airport": "KJFK",
            "arrival_airport": "KLAX",
            "flight_status": "active",
            "delay_minutes": 15,
        },
        {
            "icao24": "def456",
            "callsign": "DL456",
            "departure_airport": "KORD",
            "arrival_airport": "KJFK",
            "flight_status": "cancelled",
            "delay_minutes": 0,
        },
        {
            "icao24": "ghi789",
            "callsign": "UA789",
            "departure_airport": "KORD",
            "arrival_airport": "KLAX",
            "flight_status": "active",
            "delay_minutes": 90,
        },
    ]

    from pyflink.datastream import SourceContext
    from typing import Iterable

    class TestSource:
        def run(self, collector):
            for d in sample_data:
                collector.collect((json.dumps(d).encode(), {}))

    flights = env.add_source(TestSource())
    mapped = flights.map(EnrichFlightData())
    mapped.print()

    return mapped


def main():
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--project_id", required=True)
    parser.add_argument("--subscription", default="flights_consumer")
    parser.add_argument("--mode", default="local")
    parser.add_argument("--mode-local", action="store_true")

    args = parser.parse_args()

    env = create_env()

    if args.mode == "local" or args.mode_local:
        logger.info("Running in local test mode")
        run_local_test(env)
    else:
        logger.info(f"Consuming from Pub/Sub: {args.subscription}")
        run_from_pubsub(env, args.project_id, args.subscription)

    env.execute("AnomalyDetector")


if __name__ == "__main__":
    main()
