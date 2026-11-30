"""Centralized environment-driven configuration for the pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

USGS_FEED_URLS: dict[str, str] = {
    "all_hour": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson",
    "all_day": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson",
    "m2.5_day": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/2.5_day.geojson",
    "m4.5_day": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/4.5_day.geojson",
    "all_week": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_week.geojson",
    "significant_month": "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/significant_month.geojson",
}


@dataclass(frozen=True)
class PipelineConfig:
    """Configuration values loaded from environment variables with safe defaults."""

    usgs_feed: str
    usgs_feed_url: str
    open_meteo_url: str
    max_events: int
    request_timeout_sec: float
    max_retries: int
    backoff_base_sec: float
    backoff_max_sec: float
    open_meteo_delay_sec: float
    landing_zone_dir: Path
    sqlite_db_path: Path
    star_db_path: Path

    @classmethod
    def from_env(cls) -> "PipelineConfig":
        feed_name = os.getenv("USGS_FEED", "all_day").strip()
        override_url = os.getenv("USGS_FEED_URL", "").strip()
        feed_url = override_url or USGS_FEED_URLS.get(feed_name, USGS_FEED_URLS["all_day"])

        landing_dir = Path(os.getenv("LANDING_ZONE_DIR", "landing_zone"))
        if not landing_dir.is_absolute():
            landing_dir = PROJECT_ROOT / landing_dir

        sqlite_path = Path(os.getenv("SQLITE_DB_PATH", "landing_zone/earthquake_weather_3nf.db"))
        if not sqlite_path.is_absolute():
            sqlite_path = PROJECT_ROOT / sqlite_path

        star_path = Path(os.getenv("STAR_DB_PATH", "landing_zone/earthquake_weather_star.db"))
        if not star_path.is_absolute():
            star_path = PROJECT_ROOT / star_path

        return cls(
            usgs_feed=feed_name,
            usgs_feed_url=feed_url,
            open_meteo_url=os.getenv(
                "OPEN_METEO_URL", "https://api.open-meteo.com/v1/forecast"
            ).strip(),
            max_events=int(os.getenv("MAX_EVENTS", "25")),
            request_timeout_sec=float(os.getenv("REQUEST_TIMEOUT_SEC", "15")),
            max_retries=int(os.getenv("MAX_RETRIES", "4")),
            backoff_base_sec=float(os.getenv("BACKOFF_BASE_SEC", "1.0")),
            backoff_max_sec=float(os.getenv("BACKOFF_MAX_SEC", "30.0")),
            open_meteo_delay_sec=float(os.getenv("OPEN_METEO_DELAY_SEC", "0.15")),
            landing_zone_dir=landing_dir,
            sqlite_db_path=sqlite_path,
            star_db_path=star_path,
        )
