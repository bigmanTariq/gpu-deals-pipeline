"""
Data Enricher - PyFlink Streaming Job
Enriches raw flight data with additional metadata and metrics.

This job enriches incoming flight data:
1. Adds airport city/region mapping
2. Calculates derived metrics (delays, route paths)
3. Adds timestamps and processing metadata
4. Outputs to GCS Bronze layer

Usage:
    pyflink run data_enricher.py --input <source> --output gs://bucket/bronze/
"""

from pyflink.datastream import StreamExecutionEnvironment, RuntimeExecutionMode
from pyflink.datastream.functions import MapFunction, ProcessFunction, RuntimeContext
from pyflink.common import Types, Row, Configuration, Time
import json
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

AIRPORT_METADATA = {
    "KJFK": {
        "city": "New York",
        "country": "USA",
        "region": "Northeast",
        "timezone": "America/New_York",
    },
    "KORD": {
        "city": "Chicago",
        "country": "USA",
        "region": "Midwest",
        "timezone": "America/Chicago",
    },
    "KLAX": {
        "city": "Los Angeles",
        "country": "USA",
        "region": "West",
        "timezone": "America/Los_Angeles",
    },
    "KATL": {
        "city": "Atlanta",
        "country": "USA",
        "region": "Southeast",
        "timezone": "America/New_York",
    },
    "KSFO": {
        "city": "San Francisco",
        "country": "USA",
        "region": "West",
        "timezone": "America/Los_Angeles",
    },
    "EGLL": {
        "city": "London",
        "country": "UK",
        "region": "Europe",
        "timezone": "Europe/London",
    },
    "LFPG": {
        "city": "Paris",
        "country": "France",
        "region": "Europe",
        "timezone": "Europe/Paris",
    },
    "EHAM": {
        "city": "Amsterdam",
        "country": "Netherlands",
        "region": "Europe",
        "timezone": "Europe/Amsterdam",
    },
    "ZBAA": {
        "city": "Beijing",
        "country": "China",
        "region": "Asia",
        "timezone": "Asia/Shanghai",
    },
    "RJTT": {
        "city": "Tokyo",
        "country": "Japan",
        "region": "Asia",
        "timezone": "Asia/Tokyo",
    },
}


class FlightEnricher(MapFunction):
    """Enrich flight data with airport metadata."""

    def map(self, flight):
        dep = flight.get("departure_airport")
        arr = flight.get("arrival_airport")

        if dep and dep in AIRPORT_METADATA:
            flight["departure_city"] = AIRPORT_METADATA[dep]["city"]
            flight["departure_country"] = AIRPORT_METADATA[dep]["country"]
            flight["departure_region"] = AIRPORT_METADATA[dep]["region"]

        if arr and arr in AIRPORT_METADATA:
            flight["arrival_city"] = AIRPORT_METADATA[arr]["city"]
            flight["arrival_country"] = AIRPORT_METADATA[arr]["country"]
            flight["arrival_region"] = AIRPORT_METADATA[arr]["region"]

        flight["processing_timestamp"] = datetime.utcnow().isoformat()

        return flight


class DelayCalculator(MapFunction):
    """Calculate derived delay metrics."""

    def map(self, flight):
        delay = flight.get("delay_minutes", 0) or 0

        flight["delay_category"] = (
            "on_time"
            if delay <= 15
            else "minor_delay"
            if delay <= 60
            else "major_delay"
        )

        flight["delay_severity"] = (
            "low" if delay <= 15 else "medium" if delay <= 60 else "high"
        )

        estimated_arrival = None
        if delay > 0:
            est = flight.get("estimated_arrival")
            if est:
                try:
                    from datetime import timedelta

                    est_dt = datetime.fromisoformat(est)
                    estimated_arrival = (est_dt + timedelta(minutes=delay)).isoformat()
                except:
                    pass

        flight["estimated_arrival_adjusted"] = estimated_arrival

        return flight


class RouteProcessor(ProcessFunction):
    """Process route-level aggregations."""

    def __init__(self):
        self.route_state = None

    def open(self, runtime_context: RuntimeContext):
        self.route_state = runtime_context.get_state(
            ValueState_spec("route_counts", Types.MAP(Types.STRING, Types.INT))
        )

    def process_element(self, value, context):
        route = f"{value.get('departure_airport')}-{value.get('arrival_airport')}"

        counts = self.route_state.value() or {}
        counts[route] = counts.get(route, 0) + 1

        self.route_state.update(counts)

        yield value


def create_env() -> StreamExecutionEnvironment:
    """Create Flink streaming environment."""
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.enable_checkpointing(30)
    return env


def run_enrichment(env: StreamExecutionEnvironment):
    """Run data enrichment pipeline."""

    class SourceFunction:
        def __init__(self):
            self.running = True

        def run(self, collector):
            while self.running:
                collector.collect({"sample": "data"})
                import time

                time.sleep(5)

        def cancel(self):
            self.running = False

    ds = env.add_source(SourceFunction())

    enriched = ds.map(FlightEnricher())
    calculated = enriched.map(DelayCalculator())

    output = calculated.map(json.dumps)
    output.print()

    return calculated


def main():
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", default="local")
    args = parser.parse_args()

    env = create_env()
    run_enrichment(env)
    env.execute("DataEnricher")


if __name__ == "__main__":
    main()
