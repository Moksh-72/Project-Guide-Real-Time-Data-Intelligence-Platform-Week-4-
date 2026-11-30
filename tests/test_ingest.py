"""Unit tests for API ingestion, retry/backoff logic, and coordinate caching."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.config import PipelineConfig
from src.ingest import (
    IngestionError,
    compute_backoff_delay,
    fetch_json_with_backoff,
    run_ingestion,
    validate_coordinates,
)


def _make_response(status_code: int, payload: dict | None = None, headers: dict | None = None) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.status_code = status_code
    resp.headers = headers or {}
    if payload is not None:
        resp.json.return_value = payload
    if status_code >= 400:
        err = requests.exceptions.HTTPError(f"HTTP {status_code}", response=resp)
        resp.raise_for_status.side_effect = err
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_validate_coordinates_bounds() -> None:
    assert validate_coordinates(35.5, -117.6) == (35.5, -117.6)
    assert validate_coordinates("0", "0") == (0.0, 0.0)
    assert validate_coordinates(91.0, 10.0) is None
    assert validate_coordinates(10.0, -181.0) is None
    assert validate_coordinates("bad", 10.0) is None


def test_compute_backoff_respects_retry_after() -> None:
    assert compute_backoff_delay(0, base_delay=1.0, max_delay=30.0, retry_after="5") == 5.0
    assert compute_backoff_delay(0, base_delay=1.0, max_delay=10.0, retry_after="99") == 10.0


def test_fetch_json_retries_on_429_and_503() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.side_effect = [
        _make_response(429, headers={"Retry-After": "0.1"}),
        _make_response(503),
        _make_response(200, payload={"ok": True}),
    ]

    with patch("src.ingest.time.sleep") as mock_sleep:
        data = fetch_json_with_backoff(session, "https://example.test/api", max_retries=3)

    assert data == {"ok": True}
    assert session.get.call_count == 3
    assert mock_sleep.call_count == 2


def test_fetch_json_raises_after_exhausting_retries() -> None:
    session = MagicMock(spec=requests.Session)
    session.get.return_value = _make_response(503)

    with patch("src.ingest.time.sleep"):
        with pytest.raises(IngestionError):
            fetch_json_with_backoff(session, "https://example.test/api", max_retries=2)


def test_run_ingestion_caches_nearby_coordinates(tmp_path: Path) -> None:
    usgs_payload = {
        "type": "FeatureCollection",
        "metadata": {"generated": 1700000000000, "title": "Test Feed"},
        "features": [
            {
                "id": "eq1",
                "properties": {
                    "mag": 3.2,
                    "magType": "ml",
                    "place": "10 km N of Ridgecrest, CA",
                    "time": 1700000000000,
                    "updated": 1700000050000,
                    "tsunami": 0,
                    "net": "ci",
                    "status": "reviewed",
                    "type": "earthquake",
                },
                "geometry": {"type": "Point", "coordinates": [-117.651, 35.621, 8.4]},
            },
            {
                "id": "eq2",
                "properties": {
                    "mag": 2.4,
                    "magType": "ml",
                    "place": "11 km N of Ridgecrest, CA",
                    "time": 1700000100000,
                    "updated": 1700000150000,
                    "tsunami": 0,
                    "net": "ci",
                    "status": "automatic",
                    "type": "earthquake",
                },
                # Rounds to same (35.62, -117.65) Open-Meteo grid cache key
                "geometry": {"type": "Point", "coordinates": [-117.654, 35.624, 7.1]},
            },
        ],
    }

    open_meteo_payload = {
        "elevation": 700.0,
        "timezone": "GMT",
        "timezone_abbreviation": "GMT",
        "utc_offset_seconds": 0,
        "current": {
            "time": "2026-11-30T13:00",
            "temperature_2m": 18.5,
            "relative_humidity_2m": 40,
            "apparent_temperature": 17.2,
            "is_day": 1,
            "precipitation": 0.0,
            "weather_code": 0,
            "surface_pressure": 940.0,
            "wind_speed_10m": 12.0,
            "wind_direction_10m": 210,
        },
    }

    session = MagicMock(spec=requests.Session)
    session.get.side_effect = [
        _make_response(200, payload=usgs_payload),
        _make_response(200, payload=open_meteo_payload),
    ]

    cfg = PipelineConfig(
        usgs_feed="all_day",
        usgs_feed_url="https://usgs.test/feed.geojson",
        open_meteo_url="https://meteo.test/forecast",
        max_events=10,
        request_timeout_sec=5.0,
        max_retries=2,
        backoff_base_sec=0.1,
        backoff_max_sec=1.0,
        open_meteo_delay_sec=0.0,
        landing_zone_dir=tmp_path,
        sqlite_db_path=tmp_path / "3nf.db",
        star_db_path=tmp_path / "star.db",
    )

    summary = run_ingestion(cfg, save_sample=True, session=session)
    assert summary["processed_records"] == 2
    assert summary["weather_success_count"] == 2
    # 1 call for USGS + 1 cached call for Open-Meteo = 2 total HTTP calls
    assert session.get.call_count == 2

    sample_data = json.loads((tmp_path / "sample_earthquake_weather.json").read_text(encoding="utf-8"))
    assert len(sample_data["records"]) == 2
