/* @bruin

name: weather_silver
description: Transformed weather data with categorizations
materialization:
  type: table

@bruin */

SELECT
    CONCAT(city, '_', CAST(weather_date AS STRING)) AS weather_id,
    city,
    country,
    latitude,
    longitude,
    weather_date,
    temperature_max,
    temperature_min,
    temperature_mean,
    precipitation_mm,
    has_rain,
    has_snow,
    wind_speed_max,
    wind_gust_max,
    CASE 
        WHEN wind_direction BETWEEN 0 AND 45 THEN 'N'
        WHEN wind_direction BETWEEN 45 AND 135 THEN 'E'
        WHEN wind_direction BETWEEN 135 AND 225 THEN 'S'
        WHEN wind_direction BETWEEN 225 AND 315 THEN 'W'
        ELSE 'N'
    END AS wind_direction,
    CASE
        WHEN snowfall_sum > 0 THEN 'snow'
        WHEN rain_sum > 0 THEN 'rain'
        WHEN weather_code > 50 THEN 'fog'
        ELSE 'clear'
    END AS weather_type,
    CASE
        WHEN wind_speed_max > 20 OR precipitation_mm > 50 THEN 'critical'
        WHEN wind_speed_max > 15 OR precipitation_mm > 25 THEN 'high'
        WHEN wind_speed_max > 10 OR precipitation_mm > 10 THEN 'medium'
        ELSE 'low'
    END AS severity,
    CASE
        WHEN wind_speed_max > 20 OR precipitation_mm > 50 THEN 1.0
        WHEN wind_speed_max > 15 OR precipitation_mm > 25 THEN 0.8
        WHEN wind_speed_max > 10 OR precipitation_mm > 10 THEN 0.5
        ELSE 0.2
    END AS flight_operations_impact,
    CASE
        WHEN precipitation_mm > 50 THEN 1.0
        WHEN precipitation_mm > 25 THEN 0.7
        WHEN precipitation_mm > 10 THEN 0.4
        ELSE 0.1
    END AS delivery_operations_impact,
    CURRENT_TIMESTAMP() AS processing_timestamp
FROM
    `your-project.supply_chain.weather_bronze`