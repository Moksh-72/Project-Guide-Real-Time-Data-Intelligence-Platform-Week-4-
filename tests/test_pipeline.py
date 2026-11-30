"""Integration tests for 3NF loading, deduplication, and Star Schema transforms."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

from src.config import PROJECT_ROOT
from src.ingest import compute_payload_hash
from src.load_normalized import load_json_to_3nf
from src.transform_star_schema import transform_3nf_to_star


def test_sample_end_to_end_3nf_and_star_schema(tmp_path: Path) -> None:
    sample_file = PROJECT_ROOT / "landing_zone" / "sample_earthquake_weather.json"
    assert sample_file.exists(), "sample_earthquake_weather.json must exist in landing_zone/"

    db_3nf = tmp_path / "test_3nf.db"
    db_star = tmp_path / "test_star.db"

    load_stats = load_json_to_3nf(db_3nf, [sample_file])
    assert load_stats["records_loaded"] > 0
    assert load_stats["records_skipped"] == 0

    star_stats = transform_3nf_to_star(db_3nf, db_star)
    assert star_stats["fact_upserted"] == load_stats["records_loaded"]

    # Verify every analytics query runs cleanly against the Star Schema DB
    queries_sql = (PROJECT_ROOT / "sql" / "analytics_queries.sql").read_text(encoding="utf-8")
    conn = sqlite3.connect(db_star)
    try:
        statements = [s.strip() for s in queries_sql.split(";") if s.strip()]
        for stmt in statements:
            rows = conn.execute(stmt).fetchall()
            assert len(rows) >= 1
    finally:
        conn.close()


def test_deduplication_ignores_stale_and_updates_newer_revisions(tmp_path: Path) -> None:
    db_3nf = tmp_path / "dedup_3nf.db"

    def make_batch_file(name: str, magnitude: float, updated_utc: str, status: str) -> Path:
        core = {
            "event_id": "us9999test",
            "earthquake": {
                "magnitude": magnitude,
                "mag_type": "mww",
                "place": "20 km E of Testville, AK",
                "event_time_utc": "2026-11-30T10:00:00+00:00",
                "updated_time_utc": updated_utc,
                "tsunami": 0,
                "net": "ak",
                "status": status,
                "type": "earthquake",
            },
            "location": {
                "latitude": 61.5,
                "longitude": -149.2,
                "depth_km": 12.0,
                "elevation_m": 150.0,
                "timezone": "UTC",
                "timezone_abbreviation": "UTC",
                "utc_offset_seconds": 0,
            },
            "weather": {
                "status": "ok",
                "observed_time_utc": "2026-11-30T10:00",
                "temperature_2m_c": -3.5,
                "relative_humidity_pct": 80.0,
                "apparent_temp_c": -7.0,
                "precipitation_mm": 0.2,
                "wmo_code": 71,
                "surface_pressure_hpa": 1005.0,
                "wind_speed_10m_kmh": 15.0,
                "wind_direction_10m_deg": 90.0,
                "is_day": 0,
            },
        }
        doc = {
            "batch_metadata": {
                "batch_id": name,
                "source_feed_url": "https://usgs.test/feed.geojson",
                "ingested_at_utc": updated_utc,
                "total_usgs_features": 1,
                "processed_records": 1,
                "weather_success_count": 1,
                "weather_failed_count": 0,
            },
            "records": [
                {
                    **core,
                    "ingestion_metadata": {
                        "batch_id": name,
                        "ingested_at_utc": updated_utc,
                        "source_feed": "https://usgs.test/feed.geojson",
                        "payload_hash": compute_payload_hash(core),
                    },
                }
            ],
        }
        out = tmp_path / f"{name}.json"
        out.write_text(json.dumps(doc), encoding="utf-8")
        return out

    f_initial = make_batch_file("b1", 4.1, "2026-11-30T10:05:00+00:00", "automatic")
    f_stale = make_batch_file("b2", 3.5, "2026-11-30T10:02:00+00:00", "automatic")
    f_revised = make_batch_file("b3", 4.6, "2026-11-30T10:20:00+00:00", "reviewed")

    load_json_to_3nf(db_3nf, [f_initial])
    # Stale update must be ignored
    load_json_to_3nf(db_3nf, [f_stale])

    conn = sqlite3.connect(db_3nf)
    try:
        row = conn.execute(
            "SELECT COUNT(*), MAX(magnitude), MAX(status) FROM earthquakes WHERE event_id = 'us9999test'"
        ).fetchone()
        assert row == (1, 4.1, "automatic")
    finally:
        conn.close()

    # Newer USGS revision must update in place without adding a duplicate row
    load_json_to_3nf(db_3nf, [f_revised])
    conn = sqlite3.connect(db_3nf)
    try:
        row = conn.execute(
            "SELECT COUNT(*), MAX(magnitude), MAX(status) FROM earthquakes WHERE event_id = 'us9999test'"
        ).fetchone()
        assert row == (1, 4.6, "reviewed")
    finally:
        conn.close()
