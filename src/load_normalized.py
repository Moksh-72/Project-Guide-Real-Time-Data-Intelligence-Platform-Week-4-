"""Load landing-zone JSON records into the normalized (3NF) SQLite database.

Executes sql/create_tables.sql, seeds WMO weather code and USGS network lookup
tables, validates records, and performs idempotent upserts keyed on natural IDs
and updated timestamps/payload hashes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import sqlite3
from pathlib import Path
from typing import Any

from src.config import PROJECT_ROOT, PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("load_normalized")

SEISMIC_NETWORK_CATALOG: dict[str, tuple[str, str]] = {
    "ak": ("Alaska Earthquake Center", "Alaska"),
    "at": ("National Tsunami Warning Center", "Pacific / Alaska"),
    "ci": ("Southern California Seismic Network", "Southern California"),
    "hv": ("Hawaiian Volcano Observatory", "Hawaii"),
    "mb": ("Montana Bureau of Mines and Geology", "Montana"),
    "nc": ("Northern California Seismic System", "Northern California"),
    "nm": ("New Madrid Seismic Network", "Central US"),
    "nn": ("Nevada Seismological Laboratory", "Nevada"),
    "ok": ("Oklahoma Geological Survey", "Oklahoma"),
    "pr": ("Puerto Rico Seismic Network", "Puerto Rico"),
    "se": ("Southeastern US Seismic Network", "Southeast US"),
    "tx": ("Texas Seismological Network (TexNet)", "Texas"),
    "us": ("USGS National Earthquake Information Center", "Global"),
    "uu": ("University of Utah Seismograph Stations", "Utah"),
    "uw": ("Pacific Northwest Seismic Network", "Pacific Northwest"),
}

WMO_WEATHER_CODES: dict[int, tuple[str, str, int]] = {
    0: ("Clear sky", "Clear", 0),
    1: ("Mainly clear", "Clear", 0),
    2: ("Partly cloudy", "Cloudy", 0),
    3: ("Overcast", "Cloudy", 0),
    45: ("Fog", "Fog", 0),
    48: ("Depositing rime fog", "Fog", 0),
    51: ("Light drizzle", "Precipitation", 1),
    53: ("Moderate drizzle", "Precipitation", 1),
    55: ("Dense drizzle", "Precipitation", 1),
    56: ("Light freezing drizzle", "Precipitation", 1),
    57: ("Dense freezing drizzle", "Precipitation", 1),
    61: ("Slight rain", "Precipitation", 1),
    63: ("Moderate rain", "Precipitation", 1),
    65: ("Heavy rain", "Precipitation", 1),
    66: ("Light freezing rain", "Precipitation", 1),
    67: ("Heavy freezing rain", "Precipitation", 1),
    71: ("Slight snow fall", "Precipitation", 1),
    73: ("Moderate snow fall", "Precipitation", 1),
    75: ("Heavy snow fall", "Precipitation", 1),
    77: ("Snow grains", "Precipitation", 1),
    80: ("Slight rain showers", "Precipitation", 1),
    81: ("Moderate rain showers", "Precipitation", 1),
    82: ("Violent rain showers", "Precipitation", 1),
    85: ("Slight snow showers", "Precipitation", 1),
    86: ("Heavy snow showers", "Precipitation", 1),
    95: ("Thunderstorm", "Storm", 1),
    96: ("Thunderstorm with slight hail", "Storm", 1),
    99: ("Thunderstorm with heavy hail", "Storm", 1),
}


def extract_region_name(place: str | None) -> str:
    """Derive a clean region string from USGS place descriptions."""
    if not place:
        return "Unknown"
    if "," in place:
        return place.split(",")[-1].strip() or "Unknown"
    return place.strip()


def make_location_id(lat: float, lon: float, depth_km: float | None) -> str:
    """Create a deterministic surrogate key for a spatial coordinate + depth."""
    depth_part = f"{depth_km:.2f}" if depth_km is not None else "na"
    raw = f"{lat:.4f}|{lon:.4f}|{depth_part}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def make_observation_id(event_id: str, observed_time_utc: str | None) -> str:
    """Create a deterministic key for a weather observation tied to an event."""
    obs_part = observed_time_utc or "unknown"
    raw = f"{event_id}|{obs_part}"
    return hashlib.sha1(raw.encode("utf-8")).hexdigest()[:16]


def validate_record(record: dict[str, Any]) -> list[str]:
    """Validate required fields and numeric ranges before loading into 3NF tables."""
    errors: list[str] = []
    event_id = record.get("event_id")
    eq = record.get("earthquake") or {}
    loc = record.get("location") or {}
    wx = record.get("weather") or {}

    if not event_id:
        errors.append("Missing event_id")
    if not eq.get("event_time_utc") or not eq.get("updated_time_utc"):
        errors.append("Missing event_time_utc or updated_time_utc")

    lat = loc.get("latitude")
    lon = loc.get("longitude")
    if lat is None or not (-90.0 <= float(lat) <= 90.0):
        errors.append(f"Invalid latitude: {lat}")
    if lon is None or not (-180.0 <= float(lon) <= 180.0):
        errors.append(f"Invalid longitude: {lon}")

    mag = eq.get("magnitude")
    if mag is not None and not (-2.0 <= float(mag) <= 10.5):
        errors.append(f"Out-of-range magnitude: {mag}")

    hum = wx.get("relative_humidity_pct")
    if hum is not None and not (0.0 <= float(hum) <= 100.0):
        errors.append(f"Out-of-range humidity: {hum}")

    return errors


def seed_reference_tables(conn: sqlite3.Connection) -> None:
    """Populate lookup tables for seismic networks and WMO weather codes."""
    conn.executemany(
        """
        INSERT INTO seismic_networks (network_code, network_name, agency_region)
        VALUES (?, ?, ?)
        ON CONFLICT(network_code) DO UPDATE SET
            network_name = excluded.network_name,
            agency_region = excluded.agency_region
        """,
        [(code, name, region) for code, (name, region) in SEISMIC_NETWORK_CATALOG.items()],
    )
    conn.executemany(
        """
        INSERT INTO weather_codes (wmo_code, condition_label, severity_category, is_precipitation_event)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(wmo_code) DO UPDATE SET
            condition_label = excluded.condition_label,
            severity_category = excluded.severity_category,
            is_precipitation_event = excluded.is_precipitation_event
        """,
        [(code, label, sev, precip) for code, (label, sev, precip) in WMO_WEATHER_CODES.items()],
    )


def ensure_network_exists(conn: sqlite3.Connection, network_code: str) -> None:
    """Insert an unknown network code on the fly to preserve FK integrity."""
    conn.execute(
        """
        INSERT OR IGNORE INTO seismic_networks (network_code, network_name, agency_region)
        VALUES (?, ?, ?)
        """,
        (network_code, f"Network ({network_code.upper()})", "Unspecified"),
    )


def ensure_wmo_code_exists(conn: sqlite3.Connection, wmo_code: int | None) -> None:
    """Insert an unrecognized WMO code safely if Open-Meteo introduces a new code."""
    if wmo_code is None:
        return
    conn.execute(
        """
        INSERT OR IGNORE INTO weather_codes (wmo_code, condition_label, severity_category, is_precipitation_event)
        VALUES (?, ?, 'Unknown', 0)
        """,
        (wmo_code, f"WMO Code {wmo_code}"),
    )


def resolve_input_files(landing_dir: Path, input_path: Path | None) -> list[Path]:
    """Choose either an explicit JSON file or the latest enriched landing-zone file."""
    if input_path is not None:
        return [input_path]

    candidates = sorted(landing_dir.glob("earthquake_weather_*.json"))
    if candidates:
        return [candidates[-1]]

    sample = landing_dir / "sample_earthquake_weather.json"
    if sample.exists():
        return [sample]

    raise FileNotFoundError(f"No enriched landing-zone JSON files found in {landing_dir}")


def load_json_to_3nf(
    db_path: Path,
    input_files: list[Path],
    ddl_path: Path | None = None,
) -> dict[str, int]:
    """Create 3NF tables and load validated records with idempotent upserts."""
    ddl_file = ddl_path or (PROJECT_ROOT / "sql" / "create_tables.sql")
    ddl_sql = ddl_file.read_text(encoding="utf-8")

    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path)
    stats = {"files_processed": 0, "records_loaded": 0, "records_skipped": 0}

    try:
        conn.executescript(ddl_sql)
        seed_reference_tables(conn)

        for file_path in input_files:
            payload = json.loads(file_path.read_text(encoding="utf-8"))
            batch = payload.get("batch_metadata") or {}
            records = payload.get("records") or []
            batch_id = batch.get("batch_id") or hashlib.sha1(file_path.name.encode()).hexdigest()[:16]

            conn.execute(
                """
                INSERT INTO ingestion_batches (
                    batch_id, source_feed_url, ingested_at_utc,
                    total_usgs_features, processed_records,
                    weather_success_count, weather_failed_count
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(batch_id) DO UPDATE SET
                    processed_records = excluded.processed_records,
                    weather_success_count = excluded.weather_success_count,
                    weather_failed_count = excluded.weather_failed_count
                """,
                (
                    batch_id,
                    batch.get("source_feed_url", "unknown"),
                    batch.get("ingested_at_utc", ""),
                    batch.get("total_usgs_features"),
                    batch.get("processed_records"),
                    batch.get("weather_success_count"),
                    batch.get("weather_failed_count"),
                ),
            )

            for rec in records:
                validation_errors = validate_record(rec)
                if validation_errors:
                    logger.warning(
                        "Skipping invalid record %s: %s",
                        rec.get("event_id"),
                        "; ".join(validation_errors),
                    )
                    stats["records_skipped"] += 1
                    continue

                eq = rec["earthquake"]
                loc = rec["location"]
                wx = rec["weather"]
                meta = rec.get("ingestion_metadata") or {}

                lat = float(loc["latitude"])
                lon = float(loc["longitude"])
                depth_km = float(loc["depth_km"]) if loc.get("depth_km") is not None else None
                location_id = make_location_id(lat, lon, depth_km)

                conn.execute(
                    """
                    INSERT INTO locations (
                        location_id, latitude, longitude, depth_km,
                        place_description, region_name, elevation_m,
                        timezone, timezone_abbreviation, utc_offset_seconds
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(location_id) DO UPDATE SET
                        place_description = COALESCE(excluded.place_description, locations.place_description),
                        elevation_m = COALESCE(excluded.elevation_m, locations.elevation_m),
                        timezone = COALESCE(excluded.timezone, locations.timezone)
                    """,
                    (
                        location_id,
                        lat,
                        lon,
                        depth_km,
                        eq.get("place"),
                        extract_region_name(eq.get("place")),
                        loc.get("elevation_m"),
                        loc.get("timezone"),
                        loc.get("timezone_abbreviation"),
                        loc.get("utc_offset_seconds"),
                    ),
                )

                network_code = (eq.get("net") or "us").lower()
                ensure_network_exists(conn, network_code)

                event_id = str(rec["event_id"])
                conn.execute(
                    """
                    INSERT INTO earthquakes (
                        event_id, location_id, network_code, batch_id,
                        magnitude, mag_type, event_type, status,
                        tsunami_flag, alert_level, significance,
                        felt_reports, cdi, mmi,
                        event_time_utc, updated_time_utc, detail_url, payload_hash
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(event_id) DO UPDATE SET
                        location_id = excluded.location_id,
                        network_code = excluded.network_code,
                        batch_id = excluded.batch_id,
                        magnitude = excluded.magnitude,
                        mag_type = excluded.mag_type,
                        event_type = excluded.event_type,
                        status = excluded.status,
                        tsunami_flag = excluded.tsunami_flag,
                        alert_level = excluded.alert_level,
                        significance = excluded.significance,
                        felt_reports = excluded.felt_reports,
                        cdi = excluded.cdi,
                        mmi = excluded.mmi,
                        event_time_utc = excluded.event_time_utc,
                        updated_time_utc = excluded.updated_time_utc,
                        detail_url = excluded.detail_url,
                        payload_hash = excluded.payload_hash
                    WHERE excluded.updated_time_utc >= earthquakes.updated_time_utc
                      AND excluded.payload_hash != earthquakes.payload_hash
                    """,
                    (
                        event_id,
                        location_id,
                        network_code,
                        meta.get("batch_id", batch_id),
                        eq.get("magnitude"),
                        eq.get("mag_type"),
                        eq.get("type") or "earthquake",
                        eq.get("status"),
                        1 if eq.get("tsunami") else 0,
                        eq.get("alert"),
                        eq.get("sig"),
                        eq.get("felt"),
                        eq.get("cdi"),
                        eq.get("mmi"),
                        eq["event_time_utc"],
                        eq["updated_time_utc"],
                        eq.get("detail_url"),
                        meta.get("payload_hash", ""),
                    ),
                )

                wmo_code = wx.get("wmo_code")
                ensure_wmo_code_exists(conn, wmo_code)
                observed_time = wx.get("observed_time_utc")
                obs_id = make_observation_id(event_id, observed_time)

                conn.execute(
                    """
                    INSERT INTO weather_observations (
                        observation_id, event_id, location_id, wmo_code, batch_id,
                        observed_time_utc, weather_status,
                        temperature_2m_c, relative_humidity_pct, apparent_temp_c,
                        precipitation_mm, surface_pressure_hpa,
                        wind_speed_10m_kmh, wind_direction_10m_deg, is_day
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(event_id, observed_time_utc) DO UPDATE SET
                        wmo_code = excluded.wmo_code,
                        weather_status = excluded.weather_status,
                        temperature_2m_c = excluded.temperature_2m_c,
                        relative_humidity_pct = excluded.relative_humidity_pct,
                        apparent_temp_c = excluded.apparent_temp_c,
                        precipitation_mm = excluded.precipitation_mm,
                        surface_pressure_hpa = excluded.surface_pressure_hpa,
                        wind_speed_10m_kmh = excluded.wind_speed_10m_kmh,
                        wind_direction_10m_deg = excluded.wind_direction_10m_deg,
                        is_day = excluded.is_day
                    """,
                    (
                        obs_id,
                        event_id,
                        location_id,
                        wmo_code,
                        meta.get("batch_id", batch_id),
                        observed_time,
                        wx.get("status", "ok"),
                        wx.get("temperature_2m_c"),
                        wx.get("relative_humidity_pct"),
                        wx.get("apparent_temp_c"),
                        wx.get("precipitation_mm"),
                        wx.get("surface_pressure_hpa"),
                        wx.get("wind_speed_10m_kmh"),
                        wx.get("wind_direction_10m_deg"),
                        wx.get("is_day"),
                    ),
                )
                stats["records_loaded"] += 1

            stats["files_processed"] += 1

        conn.commit()
        logger.info("3NF load finished: %s -> %s", stats, db_path)
        return stats
    finally:
        conn.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load landing-zone JSON into 3NF SQLite tables.")
    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help="Path to a specific landing-zone JSON file (defaults to latest in landing_zone/).",
    )
    parser.add_argument(
        "--db",
        type=Path,
        default=None,
        help="Target SQLite database path (defaults to SQLITE_DB_PATH).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    cfg = PipelineConfig.from_env()
    files = resolve_input_files(cfg.landing_zone_dir, args.input)
    load_json_to_3nf(args.db or cfg.sqlite_db_path, files)


if __name__ == "__main__":
    main()
