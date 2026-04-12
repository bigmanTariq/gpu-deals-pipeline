/* @bruin

name: anomalies
description: Detected flight anomalies from real-time monitoring
materialization:
  type: table

@bruin */

WITH latest_flights AS (
    SELECT
        departure_airport,
        arrival_airport,
        flight_status,
        delay_minutes,
        COUNT(*) AS flight_count,
        COUNTIF(flight_status = 'cancelled') AS cancelled_count,
        AVG(delay_minutes) AS avg_delay
    FROM
        `your-project.supply_chain.flights_silver`
    WHERE
        ingestion_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 60 MINUTE)
    GROUP BY
        departure_airport,
        arrival_airport,
        flight_status,
        delay_minutes
)

SELECT
    CONCAT(
        departure_airport,
        '_',
        CAST(CURRENT_TIMESTAMP() AS STRING)
    ) AS anomaly_id,
    CURRENT_TIMESTAMP() AS detection_timestamp,
    CASE
        WHEN cancelled_count / NULLIF(flight_count, 0) > 0.2 THEN 'high_cancellation_rate'
        WHEN avg_delay > 60 THEN 'excessive_delay'
        ELSE 'other'
    END AS anomaly_type,
    CASE
        WHEN cancelled_count / NULLIF(flight_count, 0) > 0.5 THEN 'critical'
        WHEN cancelled_count / NULLIF(flight_count, 0) > 0.2 THEN 'high'
        WHEN avg_delay > 120 THEN 'high'
        WHEN avg_delay > 60 THEN 'medium'
        ELSE 'low'
    END AS severity,
    departure_airport AS city,
    departure_airport AS airport_code,
    CONCAT(
        'Anomaly detected: ',
        CAST(ROUND(cancelled_count / NULLIF(flight_count, 0) * 100, 1) AS STRING),
        '% cancellation rate'
    ) AS description,
    'cancellation_rate' AS metric_name,
    COALESCE(cancelled_count / NULLIF(flight_count, 0), 0) AS current_value,
    0.2 AS threshold,
    COALESCE(cancelled_count / NULLIF(flight_count, 0), 0) - 0.2 AS deviation,
    60 AS window_minutes,
    flight_count,
    JSON_ARRAY(flight_status) AS affected_routes,
    FALSE AS is_resolved,
    NULL AS resolved_timestamp,
    CURRENT_DATE() AS _partition_date
FROM latest_flights
WHERE
    cancelled_count / NULLIF(flight_count, 0) > 0.2
    OR avg_delay > 60