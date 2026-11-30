"""Local Streamlit analytical dashboard powered by the Gold Star Schema."""

from __future__ import annotations

import sqlite3
import pandas as pd
import streamlit as st

from src.config import PipelineConfig

st.set_page_config(page_title="Earthquake & Weather Alerts Dashboard", layout="wide")


def load_star_data() -> pd.DataFrame:
    cfg = PipelineConfig.from_env()
    if not cfg.star_db_path.exists():
        st.error(
            f"Star Schema database not found at `{cfg.star_db_path}`. "
            "Run `python -m src.load_normalized` and `python -m src.transform_star_schema` first."
        )
        st.stop()

    conn = sqlite3.connect(cfg.star_db_path)
    try:
        query = """
        SELECT
            f.event_id,
            d.full_date,
            l.region_name,
            l.place_description,
            l.latitude,
            l.longitude,
            n.network_name,
            w.condition_label,
            w.severity_category,
            f.magnitude,
            f.depth_km,
            f.tsunami_flag,
            f.temperature_2m_c,
            f.relative_humidity_pct,
            f.precipitation_mm,
            f.wind_speed_10m_kmh,
            f.composite_hazard_score,
            f.alert_priority_tier,
            f.event_time_utc
        FROM fact_earthquake_weather_alerts f
        JOIN dim_date d ON f.date_key = d.date_key
        JOIN dim_location l ON f.location_key = l.location_key
        JOIN dim_weather_condition w ON f.weather_condition_key = w.weather_condition_key
        JOIN dim_seismic_network n ON f.network_key = n.network_key
        ORDER BY f.composite_hazard_score DESC
        """
        return pd.read_sql_query(query, conn)
    finally:
        conn.close()


def main() -> None:
    st.title("Earthquake & Weather Alerts — Gold Star Schema Dashboard")
    df = load_star_data()

    tiers = st.sidebar.multiselect(
        "Alert Priority Tier",
        options=["Critical", "High", "Moderate", "Low"],
        default=["Critical", "High", "Moderate", "Low"],
    )
    filtered = df[df["alert_priority_tier"].isin(tiers)]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Events", int(len(filtered)))
    c2.metric("Max Magnitude", f"{filtered['magnitude'].max():.2f}" if not filtered.empty else "N/A")
    c3.metric("Avg Temp (°C)", f"{filtered['temperature_2m_c'].mean():.1f}" if not filtered.empty else "N/A")
    c4.metric(
        "High/Critical Alerts",
        int(filtered["alert_priority_tier"].isin(["Critical", "High"]).sum()),
    )

    col_left, col_right = st.columns(2)
    with col_left:
        st.subheader("Epicenter Map")
        if not filtered.empty:
            st.map(filtered.rename(columns={"latitude": "lat", "longitude": "lon"})[["lat", "lon"]])

    with col_right:
        st.subheader("Events by Weather Severity")
        if not filtered.empty:
            sev_counts = filtered.groupby("severity_category")["event_id"].count()
            st.bar_chart(sev_counts)

    st.subheader("Top Compound Hazard Events")
    st.dataframe(filtered, use_container_width=True)


if __name__ == "__main__":
    main()
