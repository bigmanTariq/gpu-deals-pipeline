/* @bruin

name: flights_bronze
description: Raw flight data from OpenSky Network API
materialization:
  type: table

@bruin */

SELECT
    icao24,
    callsign,
    origin_country,
    TIMESTAMP_MICROS(SAFE_CAST(time_position AS INT64) * 1000000) AS time_position,
    TIMESTAMP_MICROS(SAFE_CAST(last_contact AS INT64) * 1000000) AS last_contact,
    longitude,
    latitude,
    geo_altitude,
    on_ground,
    velocity,
    heading,
    vertical_speed,
    departure_airport,
    arrival_airport,
    flight_status,
    delay_minutes,
    ingestion_timestamp,
    DATE(ingestion_timestamp) AS _partition_date
FROM
    `your-project.supply_chain.flights_raw`