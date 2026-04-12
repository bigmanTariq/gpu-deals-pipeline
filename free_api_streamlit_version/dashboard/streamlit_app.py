"""
Supply Chain Risk Dashboard - Main Application
Real-time monitoring of global logistics disruptions and downstream impacts.

This Streamlit dashboard provides:
- Supply chain risk levels by city
- Real-time anomaly detection alerts
- Weather impact visualization
- Historical trend analysis
- What-if scenario simulator

Usage:
    streamlit run streamlit_app.py

For GCP deployment:
    gcloud run deploy supply-chain-dashboard --image dashboard:latest
"""

import streamlit as st
import pandas as pd
import numpy as np
import pydeck as pdk
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import requests
import json
from datetime import datetime, timedelta
from typing import Optional, Dict, List
import os

st.set_page_config(
    page_title="Supply Chain Risk Monitor",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded",
)

PROJECT_ID = os.getenv("GCP_PROJECT", "your-project-id")
DATASET = os.getenv("BQ_DATASET", "supply_chain")


@st.cache_resource
def get_bigquery_client():
    """Initialize BigQuery client."""
    from google.cloud import bigquery

    client = bigquery.Client(project=PROJECT_ID)
    return client


def load_city_risk_scores(bq_client) -> pd.DataFrame:
    """Load city risk scores from BigQuery."""
    query = f"""
    SELECT 
        risk_date,
        city,
        country,
        risk_level,
        risk_score,
        active_delayed_flights,
        active_cancelled_flights,
        weather_severity
    FROM `{PROJECT_ID}.{DATASET}.city_risk_scores`
    WHERE risk_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
    ORDER BY risk_date DESC, risk_score DESC
    """
    try:
        return bq_client.query(query).result().to_dataframe()
    except Exception as e:
        st.error(f"Error loading data: {e}")
        return pd.DataFrame()


def load_anomalies(bq_client) -> pd.DataFrame:
    """Load active anomalies from BigQuery."""
    query = f"""
    SELECT 
        anomaly_id,
        detection_timestamp,
        anomaly_type,
        severity,
        city,
        description,
        current_value,
        threshold
    FROM `{PROJECT_ID}.{DATASET}.anomalies`
    WHERE is_resolved = FALSE
    ORDER BY detection_timestamp DESC
    LIMIT 100
    """
    try:
        return bq_client.query(query).result().to_dataframe()
    except Exception as e:
        st.error(f"Error loading anomalies: {e}")
        return pd.DataFrame()


def load_weather_silver(bq_client) -> pd.DataFrame:
    """Load weather data from BigQuery."""
    query = f"""
    SELECT 
        weather_date,
        city,
        weather_type,
        severity,
        flight_operations_impact,
        delivery_operations_impact,
        temperature_max,
        precipitation_mm,
        wind_speed_max
    FROM `{PROJECT_ID}.{DATASET}.weather_silver`
    WHERE weather_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
    """
    try:
        return bq_client.query(query).result().to_dataframe()
    except Exception:
        return pd.DataFrame()


def generate_demo_data() -> Dict[str, pd.DataFrame]:
    """Generate demo data for testing without GCP."""

    cities = [
        {"city": "New York", "lat": 40.7128, "lon": -74.0060, "country": "USA"},
        {"city": "Chicago", "lat": 41.8781, "lon": -87.6298, "country": "USA"},
        {"city": "Los Angeles", "lat": 34.0522, "lon": -118.2437, "country": "USA"},
        {"city": "Atlanta", "lat": 33.7490, "lon": -84.3880, "country": "USA"},
        {"city": "London", "lat": 51.5074, "lon": -0.1278, "country": "UK"},
        {"city": "Paris", "lat": 48.8566, "lon": 2.3522, "country": "France"},
        {"city": "Tokyo", "lat": 35.6762, "lon": 139.6503, "country": "Japan"},
        {"city": "Frankfurt", "lat": 50.1109, "lon": 8.6821, "country": "Germany"},
    ]

    risk_data = []
    for city in cities:
        score = np.random.randint(10, 95)
        level = (
            "critical"
            if score > 75
            else "high"
            if score > 50
            else "medium"
            if score > 25
            else "low"
        )
        risk_data.append(
            {
                "risk_date": datetime.now().date(),
                "city": city["city"],
                "country": city["country"],
                "risk_level": level,
                "risk_score": score,
                "risk_lat": city["lat"],
                "risk_lon": city["lon"],
                "active_delayed_flights": np.random.randint(0, 50),
                "active_cancelled_flights": np.random.randint(0, 10),
                "weather_severity": np.random.choice(
                    ["low", "medium", "high", "critical"]
                ),
            }
        )

    anomalies = []
    for _ in range(5):
        anomalies.append(
            {
                "anomaly_id": f"anomaly_{np.random.randint(1000, 9999)}",
                "detection_timestamp": datetime.now()
                - timedelta(minutes=np.random.randint(5, 120)),
                "anomaly_type": np.random.choice(
                    ["high_cancellation_rate", "excessive_delay", "weather_impact"]
                ),
                "severity": np.random.choice(["medium", "high", "critical"]),
                "city": np.random.choice([c["city"] for c in cities]),
                "description": "Cancellation rate exceeds 20% threshold",
                "current_value": np.random.uniform(0.2, 0.6),
                "threshold": 0.2,
            }
        )

    weather_data = []
    weather_types = ["clear", "rain", "snow", "fog"]
    for city in cities:
        for days_ago in range(7):
            weather_data.append(
                {
                    "weather_date": datetime.now().date() - timedelta(days=days_ago),
                    "city": city["city"],
                    "weather_type": np.random.choice(weather_types),
                    "severity": np.random.choice(["low", "medium", "high", "critical"]),
                    "flight_operations_impact": np.random.uniform(0.1, 0.9),
                    "delivery_operations_impact": np.random.uniform(0.1, 0.8),
                    "temperature_max": np.random.uniform(-10, 35),
                    "precipitation_mm": np.random.uniform(0, 50),
                    "wind_speed_max": np.random.uniform(5, 30),
                }
            )

    return {
        "risk": pd.DataFrame(risk_data),
        "anomalies": pd.DataFrame(anomalies),
        "weather": pd.DataFrame(weather_data),
    }


def render_metric_card(label: str, value: str, delta: str = None, color: str = "blue"):
    """Render a metric card."""
    st.metric(label=label, value=value, delta=delta)


def render_risk_map(df: pd.DataFrame):
    """Render interactive risk map with pydeck."""

    if df.empty:
        st.info("No risk data available")
        return

    df = df.copy()
    if "risk_lat" not in df.columns:
        lats = {
            "New York": 40.7128,
            "Chicago": 41.8781,
            "Los Angeles": 34.0522,
            "Atlanta": 33.7490,
            "London": 51.5074,
            "Paris": 48.8566,
            "Tokyo": 35.6762,
            "Frankfurt": 50.1109,
        }
        lons = {
            "New York": -74.0060,
            "Chicago": -87.6298,
            "Los Angeles": -118.2437,
            "Atlanta": -84.3880,
            "London": -0.1278,
            "Paris": 2.3522,
            "Tokyo": 139.6503,
            "Frankfurt": 8.6821,
        }
        df["risk_lat"] = df["city"].map(lats)
        df["risk_lon"] = df["city"].map(lons)

    layer = pdk.Layer(
        "ScatterplotLayer",
        df,
        get_position="[risk_lon, risk_lat]",
        get_fill_color="[255, {r}, {b}, 200]".format(
            r="255 if risk_score > 75 else 200 if risk_score > 50 else 100 if risk_score > 25 else 50",
            b="50 if risk_score > 75 else 100 if risk_score > 50 else 200 if risk_score > 25 else 255",
        ),
        get_radius="risk_score * 500",
        radius_scale=True,
        pickable=True,
    )

    view_state = pdk.ViewState(latitude=40, longitude=-40, zoom=1, pitch=40)

    st.pydeck_chart(
        pdk.Deck(
            map_style="mapbox://styles/mapbox/dark-v10",
            initial_view_state=view_state,
            layers=[layer],
            tooltip={"html": "<b>{city}</b><br>Risk: {risk_score}<br>{risk_level}"},
        )
    )


def render_risk_bars(df: pd.DataFrame):
    """Render risk scores as horizontal bar chart."""

    if df.empty:
        return

    colors = {
        "critical": "#ff0000",
        "high": "#ff6600",
        "medium": "#ffcc00",
        "low": "#00cc66",
    }

    fig = px.bar(
        df.sort_values("risk_score", ascending=True),
        x="risk_score",
        y="city",
        orientation="h",
        color="risk_level",
        color_discrete_map=colors,
        title="Risk Scores by City",
        labels={"city": "City", "risk_score": "Risk Score"},
    )

    fig.update_layout(
        height=400,
        showlegend=True,
    )

    st.plotly_chart(fig, use_container_width=True)


def render_anomalies_table(df: pd.DataFrame):
    """Render anomalies as styled table."""

    if df.empty:
        st.info("No active anomalies")
        return

    severity_colors = {"critical": "🔴", "high": "🟠", "medium": "🟡", "low": "🟢"}

    for _, row in df.head(10).iterrows():
        icon = severity_colors.get(row.get("severity", "low"), "⚪")
        st.markdown(f"""
        **{icon} {row["anomaly_type"]}** - {row["city"]}
        
        {row["description"]} | Detected: {row["detection_timestamp"].strftime("%H:%M") if isinstance(row["detection_timestamp"], datetime) else "recently"}
        
        ---
        """)


def render_trends_chart(df: pd.DataFrame):
    """Render historical trends chart."""

    if df.empty or "weather_date" not in df.columns:
        return

    daily = (
        df.groupby("weather_date")
        .agg({"flight_operations_impact": "mean", "delivery_operations_impact": "mean"})
        .reset_index()
    )

    fig = make_subplots(specs=[[{"secondary_y": True}]])

    fig.add_trace(
        go.Scatter(
            x=daily["weather_date"],
            y=daily["flight_operations_impact"],
            name="Flight Impact",
            line=dict(color="red"),
        ),
        secondary_y=False,
    )

    fig.add_trace(
        go.Scatter(
            x=daily["weather_date"],
            y=daily["delivery_operations_impact"],
            name="Delivery Impact",
            line=dict(color="blue"),
        ),
        secondary_y=True,
    )

    fig.update_layout(
        title="Weather Impact Trends",
        xaxis_title="Date",
        height=350,
    )

    st.plotly_chart(fig, use_container_width=True)


def main():
    st.title("✈️ Supply Chain Risk Monitor")
    st.markdown("### Global Logistics Disruption & Impact Prediction")

    st.sidebar.title("⚙️ Configuration")

    use_demo = st.sidebar.checkbox("Use Demo Data", value=True)
    refresh_rate = st.sidebar.slider("Refresh Rate (seconds)", 30, 300, 60)

    if not use_demo:
        try:
            bq = get_bigquery_client()
            data = {
                "risk": load_city_risk_scores(bq),
                "anomalies": load_anomalies(bq),
                "weather": load_weather_silver(bq),
            }
        except Exception as e:
            st.error(f"BigQuery error: {e}")
            st.info("Falling back to demo data")
            use_demo = True
            data = generate_demo_data()
    else:
        data = generate_demo_data()

    risk_df = data["risk"]
    anomaly_df = data["anomalies"]
    weather_df = data["weather"]

    col1, col2, col3, col4 = st.columns(4)

    with col1:
        render_metric_card(
            "Total Cities",
            str(len(risk_df)) if not risk_df.empty else "8",
        )
    with col2:
        critical = (
            len(risk_df[risk_df["risk_level"] == "critical"])
            if not risk_df.empty
            else "2"
        )
        render_metric_card("Critical Risk", str(critical), color="red")
    with col3:
        anomaly_count = len(anomaly_df) if not anomaly_df.empty else 0
        render_metric_card("Active Anomalies", str(anomaly_count))
    with col4:
        delayed = (
            risk_df["active_delayed_flights"].sum()
            if not risk_df.empty
            else np.random.randint(20, 100)
        )
        render_metric_card("Delayed Flights", str(delayed))

    st.markdown("---")

    tab_map, tab_risks, tab_anomalies, tab_trends = st.tabs(
        ["🗺️ Risk Map", "📊 Risk Details", "⚠️ Anomalies", "📈 Trends"]
    )

    with tab_map:
        render_risk_map(risk_df)

    with tab_risks:
        render_risk_bars(risk_df)

    with tab_anomalies:
        render_anomalies_table(anomaly_df)

    with tab_trends:
        render_trends_chart(weather_df)

    st.markdown("---")

    col1, col2 = st.columns([2, 1])

    with col1:
        st.markdown("### 📍 Recent Risk Events")
        if not risk_df.empty:
            st.dataframe(
                risk_df[["city", "risk_level", "risk_score", "weather_severity"]].head(
                    15
                ),
                use_container_width=True,
                hide_index=True,
            )

    with col2:
        st.markdown("### 🔗 Quick Links")
        st.markdown("""
        - [View BigQuery Data](https://console.cloud.google.com/bigquery)
        - [GCS Bucket](https://console.cloud.google.com/storage)
        - [Cloud Monitoring](https://console.cloud.google.com/monitoring)
        """)

    st.markdown("---")
    st.caption(
        f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} | Data source: {PROJECT_ID}"
    )


if __name__ == "__main__":
    main()
