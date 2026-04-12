/* @bruin

name: city_risk_scores
description: Aggregated supply chain risk scores by city
materialization:
  type: table

@bruin */

WITH flight_risk AS (
    SELECT
        origin_city AS city,
        COUNT(*) AS total_flights,
        COUNTIF(departure_delay > 15) AS delayed_flights,
        COUNTIF(departure_delay > 60) AS highly_delayed_flights,
        COUNTIF(flight_status = 'cancelled') AS cancelled_flights,
        AVG(CASE WHEN departure_delay > 0 THEN departure_delay ELSE 0 END) AS avg_delay,
        MAX(departure_delay) AS max_delay
    FROM
        `your-project.supply_chain.flights_silver`
    WHERE
        DATE(ingestion_timestamp) = CURRENT_DATE()
    GROUP BY
        origin_city
),

weather_risk AS (
    SELECT
        city,
        MAX(severity) AS severity,
        MAX(flight_operations_impact) AS impact
    FROM
        `your-project.supply_chain.weather_silver`
    WHERE
        weather_date = CURRENT_DATE()
    GROUP BY
        city
),

anomaly_risk AS (
    SELECT
        city,
        COUNT(*) AS anomaly_count,
        MAX(CASE WHEN severity IN ('critical', 'high') THEN TRUE ELSE FALSE END) AS has_high_severity
    FROM
        `your-project.supply_chain.anomalies`
    WHERE
        DATE(detection_timestamp) = CURRENT_DATE()
        AND is_resolved = FALSE
    GROUP BY
        city
)

SELECT
    CURRENT_DATE() AS risk_date,
    COALESCE(f.city, w.city, a.city) AS city,
    w.country AS country,
    CASE
        WHEN COALESCE(f.cancelled_flights, 0) > 10 
            OR (f.max_delay > 120 AND a.has_high_severity) THEN 'critical'
        WHEN COALESCE(f.cancelled_flights, 0) > 5 
            OR f.highly_delayed_flights > 20 
            OR w.severity = 'high' THEN 'high'
        WHEN COALESCE(f.cancelled_flights, 0) > 2 
            OR f.delayed_flights > 10 
            OR w.severity = 'medium' THEN 'medium'
        ELSE 'low'
    END AS risk_score,
    CASE
        WHEN f.cancelled_flights > 5 THEN 40
        WHEN f.cancelled_flights > 2 THEN 30
        WHEN f.delayed_flights > 10 THEN 20
        ELSE 10
    END AS flight_anomaly_score,
    COALESCE(w.impact * 30, 0) AS weather_impact_score,
    COALESCE(w.impact * 20, 0) AS delivery_impact_score,
    COALESCE(f.delayed_flights, 0) AS active_delayed_flights,
    COALESCE(f.cancelled_flights, 0) AS active_cancelled_flights,
    w.severity AS weather_severity,
    f.avg_delay AS historical_avg_delay,
    CURRENT_TIMESTAMP() AS processing_timestamp
FROM flight_risk f
FULL OUTER JOIN weather_risk w ON f.city = w.city
LEFT JOIN anomaly_risk a ON COALESCE(f.city, w.city) = a.city