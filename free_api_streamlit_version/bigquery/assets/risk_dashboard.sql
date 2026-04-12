/* @bruin

name: risk_dashboard
description: Aggregated dashboard metrics for Streamlit visualization
materialization:
  type: view

columns:
  - name: risk_date
    type: date
    description: Date of metrics
  - name: total_cities
    type: integer
    description: Total cities monitored
  - name: critical_cities
    type: integer
    description: Cities with critical risk
  - name: high_risk_cities
    type: integer
    description: Cities with high risk
  - name: medium_risk_cities
    type: integer
    description: Cities with medium risk
  - name: low_risk_cities
    type: integer
    description: Cities with low risk
  - name: avg_risk_score
    type: float
    description: Average risk score across all cities
  - name: total_delayed_flights
    type: integer
    description: Total delayed flights
  - name: total_cancelled_flights
    type: integer
    description: Total cancelled flights
  - name: active_anomalies
    type: integer
    description: Currently active anomalies
  - name: weather_alerts
    type: integer
    description: Active weather alerts

@bruin */

SELECT
    r.risk_date AS risk_date,
    COUNT(*) AS total_cities,
    COUNTIF(r.risk_level = 'critical') AS critical_cities,
    COUNTIF(r.risk_level = 'high') AS high_risk_cities,
    COUNTIF(r.risk_level = 'medium') AS medium_risk_cities,
    COUNTIF(r.risk_level = 'low') AS low_risk_cities,
    AVG(r.risk_score) AS avg_risk_score,
    SUM(active_delayed_flights) AS total_delayed_flights,
    SUM(active_cancelled_flights) AS total_cancelled_flights,
    (SELECT COUNT(*) FROM 
        {{ anomalies | default('`your-project.supply_chain.anomalies`') }} a
        WHERE DATE(a.detection_timestamp) = CURRENT_DATE() 
        AND a.is_resolved = FALSE) AS active_anomalies,
    (SELECT COUNT(*) FROM 
        {{ weather_silver | default('`your-project.supply_chain.weather_silver`') }} w
        WHERE w.weather_date = CURRENT_DATE() 
        AND w.severity IN ('high', 'critical')) AS weather_alerts
FROM
    {{ city_risk | default('`your-project.supply_chain.city_risk_scores`') }} r
WHERE
    r.risk_date = CURRENT_DATE()
GROUP BY r.risk_date