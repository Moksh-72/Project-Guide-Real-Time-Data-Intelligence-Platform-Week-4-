"""Transform normalized 3NF tables into the Gold Star Schema (local SQLite).

Reads from landing_zone/earthquake_weather_3nf.db, computes hazard scores and
alert tiers, populates dimension and fact tables via idempotent upserts, and
optionally prints summary analytics.
"""

from __future__ import annotations

import argparse
import logging
import sqlite3
from datetime import datetime
from pathlib import Path

from src.config import PROJECT_ROOT, PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("transform_star_schema")


def compute_hazard_score(
    magnitude: float | None,
    tsunami_flag: int,
    precipitation_mm: float | None,
    wind_speed_kmh: float | None,
) -> float:
    """Compute a composite seismic + weather hazard score."""
    mag_component = max(float(magnitude or 0.0), 0.0) * 10.0
    tsunami_component = 25.0 if tsunami_flag else 0.0
    precip_component = max(float(precipitation_mm or 0.0), 0.0) * 1.5
    wind_component = max(float(wind_speed_kmh or 0.0), 0.0) * 0.25
    return round(mag_component + tsunami_component + precip_component + wind_component, 2)


def classify_alert_tier(hazard_score: float, tsunami_flag: int) -> str:
    """Map composite hazard score and tsunami flag into operational priority tiers."""
    if tsunami_flag == 1 or hazard_score >= 70.0:
        return "Critical"
    if hazard_score >= 45.0:
        return "High"
    if hazard_score >= 25.0:
        return "Moderate"
    return "Low"


def parse_date_dim_row(event_time_utc: str) -> tuple[int, str, int, int, int, str, int, int, str, int]:
    """Build a dim_date tuple from an ISO-8601 UTC timestamp string."""
    dt = datetime.fromisoformat(event_time_utc.replace("Z", "+00:00"))
    date_key = int(dt.strftime("%Y%m%d"))
    quarter = (dt.month - 1) // 3 + 1
    dow = dt.isoweekday()
    return (
        date_key,
        dt.strftime("%Y-%m-%d"),
        dt.year,
        quarter,
        dt.month,
        dt.strftime("%B"),
        dt.day,
        dow,
        dt.strftime("%A"),
        1 if dow >= 6 else 0,
    )


def transform_3nf_to_star(
    source_db_path: Path,
    star_db_path: Path,
    star_ddl_path: Path | None = None,
) -> dict[str, int]:
    """Populate Star Schema dimensions and fact table from the 3NF database."""
    if not source_db_path.exists():
        raise FileNotFoundError(f"3NF database not found at {source_db_path}")

    ddl_file = star_ddl_path or (PROJECT_ROOT / "sql" / "create_star_schema.sql")
    star_ddl = ddl_file.read_text(encoding="utf-8")

    star_db_path.parent.mkdir(parents=True, exist_ok=True)
    src_conn = sqlite3.connect(source_db_path)
    src_conn.row_factory = sqlite3.Row
    star_conn = sqlite3.connect(star_db_path)

    counts = {
        "dim_date_upserted": 0,
        "dim_location_upserted": 0,
        "dim_weather_upserted": 0,
        "dim_network_upserted": 0,
        "fact_upserted": 0,
    }

    try:
        star_conn.executescript(star_ddl)

        # Ensure Unknown WMO fallback exists for failed weather lookups
        star_conn.execute(
            """
            INSERT OR IGNORE INTO dim_weather_condition (
                wmo_code, condition_label, severity_category, is_precipitation_event
            ) VALUES (-1, 'Unavailable', 'Unknown', 0)
            """
        )

        # 1. Load dim_location
        for row in src_conn.execute("SELECT * FROM locations"):
            hem_ns = "N" if row["latitude"] >= 0 else "S"
            hem_ew = "E" if row["longitude"] >= 0 else "W"
            star_conn.execute(
                """
                INSERT INTO dim_location (
                    location_id, latitude, longitude, hemisphere_ns, hemisphere_ew,
                    place_description, region_name, elevation_m, timezone
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(location_id) DO UPDATE SET
                    place_description = excluded.place_description,
                    region_name = excluded.region_name,
                    elevation_m = excluded.elevation_m,
                    timezone = excluded.timezone
                """,
                (
                    row["location_id"],
                    row["latitude"],
                    row["longitude"],
                    hem_ns,
                    hem_ew,
                    row["place_description"],
                    row["region_name"] or "Unknown",
                    row["elevation_m"],
                    row["timezone"],
                ),
            )
            counts["dim_location_upserted"] += 1

        # 2. Load dim_weather_condition
        for row in src_conn.execute("SELECT * FROM weather_codes"):
            star_conn.execute(
                """
                INSERT INTO dim_weather_condition (
                    wmo_code, condition_label, severity_category, is_precipitation_event
                ) VALUES (?, ?, ?, ?)
                ON CONFLICT(wmo_code) DO UPDATE SET
                    condition_label = excluded.condition_label,
                    severity_category = excluded.severity_category,
                    is_precipitation_event = excluded.is_precipitation_event
                """,
                (
                    row["wmo_code"],
                    row["condition_label"],
                    row["severity_category"],
                    row["is_precipitation_event"],
                ),
            )
            counts["dim_weather_upserted"] += 1

        # 3. Load dim_seismic_network
        for row in src_conn.execute("SELECT * FROM seismic_networks"):
            star_conn.execute(
                """
                INSERT INTO dim_seismic_network (network_code, network_name, agency_region)
                VALUES (?, ?, ?)
                ON CONFLICT(network_code) DO UPDATE SET
                    network_name = excluded.network_name,
                    agency_region = excluded.agency_region
                """,
                (row["network_code"], row["network_name"], row["agency_region"]),
            )
            counts["dim_network_upserted"] += 1

        # Lookup surrogate key maps
        loc_keys = {
            r[0]: r[1]
            for r in star_conn.execute("SELECT location_id, location_key FROM dim_location")
        }
        wx_keys = {
            r[0]: r[1]
            for r in star_conn.execute("SELECT wmo_code, weather_condition_key FROM dim_weather_condition")
        }
        net_keys = {
            r[0]: r[1]
            for r in star_conn.execute("SELECT network_code, network_key FROM dim_seismic_network")
        }

        # 4. Build dim_date & fact_earthquake_weather_alerts
        joined_rows = src_conn.execute(
            """
            SELECT
                e.event_id,
                e.location_id,
                e.network_code,
                e.magnitude,
                l.depth_km,
                e.significance,
                e.tsunami_flag,
                e.alert_level,
                e.felt_reports,
                e.event_time_utc,
                e.updated_time_utc,
                w.wmo_code,
                w.temperature_2m_c,
                w.relative_humidity_pct,
                w.precipitation_mm,
                w.wind_speed_10m_kmh,
                w.surface_pressure_hpa
            FROM earthquakes e
            JOIN locations l ON e.location_id = l.location_id
            LEFT JOIN weather_observations w ON e.event_id = w.event_id
            """
        )

        seen_dates: set[int] = set()
        for row in joined_rows:
            date_tuple = parse_date_dim_row(row["event_time_utc"])
            date_key = date_tuple[0]
            if date_key not in seen_dates:
                star_conn.execute(
                    """
                    INSERT OR IGNORE INTO dim_date (
                        date_key, full_date, year, quarter, month, month_name,
                        day_of_month, day_of_week, day_name, is_weekend
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    date_tuple,
                )
                seen_dates.add(date_key)
                counts["dim_date_upserted"] += 1

            wmo_code = row["wmo_code"] if row["wmo_code"] is not None else -1
            hazard_score = compute_hazard_score(
                row["magnitude"],
                row["tsunami_flag"],
                row["precipitation_mm"],
                row["wind_speed_10m_kmh"],
            )
            priority_tier = classify_alert_tier(hazard_score, row["tsunami_flag"])

            star_conn.execute(
                """
                INSERT INTO fact_earthquake_weather_alerts (
                    event_id, date_key, location_key, weather_condition_key, network_key,
                    magnitude, depth_km, significance_score, tsunami_flag, alert_level,
                    felt_reports, temperature_2m_c, relative_humidity_pct,
                    precipitation_mm, wind_speed_10m_kmh, surface_pressure_hpa,
                    composite_hazard_score, alert_priority_tier,
                    event_time_utc, updated_time_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(event_id) DO UPDATE SET
                    date_key = excluded.date_key,
                    location_key = excluded.location_key,
                    weather_condition_key = excluded.weather_condition_key,
                    network_key = excluded.network_key,
                    magnitude = excluded.magnitude,
                    depth_km = excluded.depth_km,
                    significance_score = excluded.significance_score,
                    tsunami_flag = excluded.tsunami_flag,
                    alert_level = excluded.alert_level,
                    felt_reports = excluded.felt_reports,
                    temperature_2m_c = excluded.temperature_2m_c,
                    relative_humidity_pct = excluded.relative_humidity_pct,
                    precipitation_mm = excluded.precipitation_mm,
                    wind_speed_10m_kmh = excluded.wind_speed_10m_kmh,
                    surface_pressure_hpa = excluded.surface_pressure_hpa,
                    composite_hazard_score = excluded.composite_hazard_score,
                    alert_priority_tier = excluded.alert_priority_tier,
                    event_time_utc = excluded.event_time_utc,
                    updated_time_utc = excluded.updated_time_utc
                WHERE excluded.updated_time_utc >= fact_earthquake_weather_alerts.updated_time_utc
                """,
                (
                    row["event_id"],
                    date_key,
                    loc_keys[row["location_id"]],
                    wx_keys.get(wmo_code, wx_keys[-1]),
                    net_keys[row["network_code"]],
                    row["magnitude"],
                    row["depth_km"],
                    row["significance"],
                    row["tsunami_flag"],
                    row["alert_level"],
                    row["felt_reports"],
                    row["temperature_2m_c"],
                    row["relative_humidity_pct"],
                    row["precipitation_mm"],
                    row["wind_speed_10m_kmh"],
                    row["surface_pressure_hpa"],
                    hazard_score,
                    priority_tier,
                    row["event_time_utc"],
                    row["updated_time_utc"],
                ),
            )
            counts["fact_upserted"] += 1

        star_conn.commit()
        logger.info("Star Schema transform complete: %s -> %s", counts, star_db_path)
        return counts
    finally:
        src_conn.close()
        star_conn.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Transform 3NF SQLite tables into Star Schema.")
    parser.add_argument("--source-db", type=Path, default=None, help="Path to 3NF SQLite DB.")
    parser.add_argument("--star-db", type=Path, default=None, help="Path to Star Schema SQLite DB.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    cfg = PipelineConfig.from_env()
    transform_3nf_to_star(
        args.source_db or cfg.sqlite_db_path,
        args.star_db or cfg.star_db_path,
    )


if __name__ == "__main__":
    main()
