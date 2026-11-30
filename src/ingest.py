"""API ingestion for Track A: USGS Earthquakes + Open-Meteo Weather.

Fetches live earthquake events from the USGS GeoJSON feed, enriches each event
location with current weather data from Open-Meteo, applies retry/exponential
backoff with jitter for rate limits and transient errors, and persists raw and
enriched JSON payloads into the landing zone.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

from src.config import USGS_FEED_URLS, PipelineConfig

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingest")

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}

OPEN_METEO_CURRENT_VARS = ",".join(
    [
        "temperature_2m",
        "relative_humidity_2m",
        "apparent_temperature",
        "is_day",
        "precipitation",
        "weather_code",
        "surface_pressure",
        "wind_speed_10m",
        "wind_direction_10m",
    ]
)


class IngestionError(RuntimeError):
    """Raised when a required upstream API fetch fails after all retries."""


def compute_backoff_delay(
    attempt: int,
    base_delay: float,
    max_delay: float,
    retry_after: str | None = None,
) -> float:
    """Calculate retry delay using Retry-After header or full-jitter exponential backoff."""
    if retry_after:
        try:
            parsed = float(retry_after.strip())
            if parsed > 0:
                return min(parsed, max_delay)
        except ValueError:
            pass
    cap = min(max_delay, base_delay * (2**attempt))
    return random.uniform(max(0.1, cap * 0.5), cap)


def fetch_json_with_backoff(
    session: requests.Session,
    url: str,
    *,
    params: dict[str, Any] | None = None,
    max_retries: int = 4,
    base_delay: float = 1.0,
    max_delay: float = 30.0,
    timeout: float = 15.0,
) -> dict[str, Any]:
    """Perform an HTTP GET returning JSON with retries and exponential backoff."""
    last_error: Exception | None = None

    for attempt in range(max_retries + 1):
        try:
            response = session.get(url, params=params, timeout=timeout)
            if response.status_code in RETRYABLE_STATUS_CODES:
                delay = compute_backoff_delay(
                    attempt,
                    base_delay,
                    max_delay,
                    retry_after=response.headers.get("Retry-After"),
                )
                logger.warning(
                    "HTTP %s from %s (attempt %d/%d); backing off %.2fs",
                    response.status_code,
                    url,
                    attempt + 1,
                    max_retries + 1,
                    delay,
                )
                if attempt == max_retries:
                    response.raise_for_status()
                time.sleep(delay)
                continue

            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict):
                raise IngestionError(f"Expected JSON object from {url}, got {type(payload).__name__}")
            return payload

        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
            last_error = exc
            if attempt == max_retries:
                break
            delay = compute_backoff_delay(attempt, base_delay, max_delay)
            logger.warning(
                "Network error calling %s (attempt %d/%d): %s; retrying in %.2fs",
                url,
                attempt + 1,
                max_retries + 1,
                exc,
                delay,
            )
            time.sleep(delay)

        except requests.exceptions.HTTPError as exc:
            last_error = exc
            status = exc.response.status_code if exc.response is not None else None
            if status not in RETRYABLE_STATUS_CODES or attempt == max_retries:
                break

        except ValueError as exc:
            raise IngestionError(f"Invalid JSON returned from {url}: {exc}") from exc

    raise IngestionError(f"Failed to fetch {url} after {max_retries + 1} attempts: {last_error}")


def validate_coordinates(lat: Any, lon: Any) -> tuple[float, float] | None:
    """Validate and coerce latitude/longitude values into valid WGS84 bounds."""
    try:
        lat_f = float(lat)
        lon_f = float(lon)
    except (TypeError, ValueError):
        return None
    if not (-90.0 <= lat_f <= 90.0 and -180.0 <= lon_f <= 180.0):
        return None
    return lat_f, lon_f


def ms_epoch_to_iso_utc(ms_value: Any) -> str | None:
    """Convert millisecond Unix timestamp from USGS into an ISO-8601 UTC string."""
    if ms_value is None:
        return None
    try:
        seconds = float(ms_value) / 1000.0
        return datetime.fromtimestamp(seconds, tz=timezone.utc).isoformat()
    except (TypeError, ValueError, OverflowError):
        return None


def compute_payload_hash(record: dict[str, Any]) -> str:
    """Compute a deterministic SHA-256 hash over business attributes for deduplication."""
    canonical = json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_enriched_record(
    feature: dict[str, Any],
    weather_payload: dict[str, Any] | None,
    weather_status: str,
    weather_error: str | None,
    *,
    batch_id: str,
    ingested_at_utc: str,
    source_feed: str,
) -> dict[str, Any]:
    """Combine a USGS GeoJSON feature and Open-Meteo response into one landing record."""
    props = feature.get("properties") or {}
    geom = feature.get("geometry") or {}
    coords = geom.get("coordinates") or []

    lon = float(coords[0]) if len(coords) > 0 and coords[0] is not None else None
    lat = float(coords[1]) if len(coords) > 1 and coords[1] is not None else None
    depth_km = float(coords[2]) if len(coords) > 2 and coords[2] is not None else None

    current_weather = (weather_payload or {}).get("current") or {}

    business_core = {
        "event_id": feature.get("id"),
        "earthquake": {
            "magnitude": props.get("mag"),
            "mag_type": props.get("magType"),
            "place": props.get("place"),
            "event_time_ms": props.get("time"),
            "updated_time_ms": props.get("updated"),
            "event_time_utc": ms_epoch_to_iso_utc(props.get("time")),
            "updated_time_utc": ms_epoch_to_iso_utc(props.get("updated")),
            "tsunami": props.get("tsunami"),
            "alert": props.get("alert"),
            "sig": props.get("sig"),
            "felt": props.get("felt"),
            "cdi": props.get("cdi"),
            "mmi": props.get("mmi"),
            "net": props.get("net"),
            "code": props.get("code"),
            "status": props.get("status"),
            "type": props.get("type"),
            "title": props.get("title"),
            "detail_url": props.get("detail"),
            "url": props.get("url"),
        },
        "location": {
            "latitude": lat,
            "longitude": lon,
            "depth_km": depth_km,
            "elevation_m": (weather_payload or {}).get("elevation"),
            "timezone": (weather_payload or {}).get("timezone"),
            "timezone_abbreviation": (weather_payload or {}).get("timezone_abbreviation"),
            "utc_offset_seconds": (weather_payload or {}).get("utc_offset_seconds"),
        },
        "weather": {
            "status": weather_status,
            "error": weather_error,
            "observed_time_utc": current_weather.get("time"),
            "temperature_2m_c": current_weather.get("temperature_2m"),
            "relative_humidity_pct": current_weather.get("relative_humidity_2m"),
            "apparent_temp_c": current_weather.get("apparent_temperature"),
            "is_day": current_weather.get("is_day"),
            "precipitation_mm": current_weather.get("precipitation"),
            "wmo_code": current_weather.get("weather_code"),
            "surface_pressure_hpa": current_weather.get("surface_pressure"),
            "wind_speed_10m_kmh": current_weather.get("wind_speed_10m"),
            "wind_direction_10m_deg": current_weather.get("wind_direction_10m"),
        },
    }

    payload_hash = compute_payload_hash(business_core)
    return {
        **business_core,
        "ingestion_metadata": {
            "batch_id": batch_id,
            "ingested_at_utc": ingested_at_utc,
            "source_feed": source_feed,
            "payload_hash": payload_hash,
        },
    }


def run_ingestion(
    config: PipelineConfig,
    *,
    limit: int | None = None,
    save_sample: bool = False,
    session: requests.Session | None = None,
) -> dict[str, Path | int]:
    """Execute full USGS + Open-Meteo ingestion and persist landing-zone files."""
    config.landing_zone_dir.mkdir(parents=True, exist_ok=True)
    own_session = session is None
    if session is None:
        session = requests.Session()
        session.headers.update({"User-Agent": "SarasAI-Module5-TrackA-Pipeline/1.0"})

    batch_id = str(uuid.uuid4())
    now_utc = datetime.now(timezone.utc)
    ingested_at_utc = now_utc.isoformat()
    stamp = now_utc.strftime("%Y%m%dT%H%M%SZ")

    try:
        logger.info("Fetching USGS earthquake feed: %s", config.usgs_feed_url)
        usgs_raw = fetch_json_with_backoff(
            session,
            config.usgs_feed_url,
            max_retries=config.max_retries,
            base_delay=config.backoff_base_sec,
            max_delay=config.backoff_max_sec,
            timeout=config.request_timeout_sec,
        )

        if usgs_raw.get("type") != "FeatureCollection" or not isinstance(
            usgs_raw.get("features"), list
        ):
            raise IngestionError("Unexpected USGS GeoJSON schema: missing FeatureCollection features")

        raw_usgs_path = config.landing_zone_dir / f"raw_usgs_{stamp}.geojson"
        raw_usgs_path.write_text(json.dumps(usgs_raw, indent=2), encoding="utf-8")
        logger.info("Saved raw USGS GeoJSON (%d features) to %s", len(usgs_raw["features"]), raw_usgs_path)

        effective_limit = config.max_events if limit is None else limit
        features = usgs_raw["features"]
        if effective_limit > 0:
            features = features[:effective_limit]

        weather_cache: dict[tuple[float, float], dict[str, Any]] = {}
        enriched_records: list[dict[str, Any]] = []
        weather_success = 0
        weather_failed = 0

        for idx, feature in enumerate(features, start=1):
            event_id = feature.get("id")
            coords = (feature.get("geometry") or {}).get("coordinates") or []
            if not event_id or len(coords) < 2:
                logger.warning("Skipping malformed USGS feature at index %d", idx - 1)
                continue

            validated = validate_coordinates(coords[1], coords[0])
            if validated is None:
                logger.warning("Skipping event %s with invalid coordinates: %s", event_id, coords)
                continue

            lat, lon = validated
            cache_key = (round(lat, 2), round(lon, 2))

            weather_payload: dict[str, Any] | None = None
            weather_status = "ok"
            weather_error: str | None = None

            if cache_key in weather_cache:
                weather_payload = weather_cache[cache_key]
            else:
                try:
                    weather_payload = fetch_json_with_backoff(
                        session,
                        config.open_meteo_url,
                        params={
                            "latitude": round(lat, 4),
                            "longitude": round(lon, 4),
                            "current": OPEN_METEO_CURRENT_VARS,
                            "timezone": "UTC",
                        },
                        max_retries=config.max_retries,
                        base_delay=config.backoff_base_sec,
                        max_delay=config.backoff_max_sec,
                        timeout=config.request_timeout_sec,
                    )
                    weather_cache[cache_key] = weather_payload
                    if config.open_meteo_delay_sec > 0:
                        time.sleep(config.open_meteo_delay_sec)
                except IngestionError as exc:
                    weather_status = "failed"
                    weather_error = str(exc)
                    logger.warning("Weather lookup failed for %s (%s, %s): %s", event_id, lat, lon, exc)

            if weather_status == "ok":
                weather_success += 1
            else:
                weather_failed += 1

            enriched_records.append(
                build_enriched_record(
                    feature,
                    weather_payload,
                    weather_status,
                    weather_error,
                    batch_id=batch_id,
                    ingested_at_utc=ingested_at_utc,
                    source_feed=config.usgs_feed_url,
                )
            )

        output_doc = {
            "batch_metadata": {
                "batch_id": batch_id,
                "ingested_at_utc": ingested_at_utc,
                "source_feed_url": config.usgs_feed_url,
                "open_meteo_url": config.open_meteo_url,
                "usgs_generated_ms": (usgs_raw.get("metadata") or {}).get("generated"),
                "usgs_title": (usgs_raw.get("metadata") or {}).get("title"),
                "total_usgs_features": len(usgs_raw["features"]),
                "processed_records": len(enriched_records),
                "unique_weather_grid_queries": len(weather_cache),
                "weather_success_count": weather_success,
                "weather_failed_count": weather_failed,
            },
            "records": enriched_records,
        }

        enriched_path = config.landing_zone_dir / f"earthquake_weather_{stamp}.json"
        enriched_path.write_text(json.dumps(output_doc, indent=2), encoding="utf-8")
        logger.info(
            "Saved %d enriched records (%d unique Open-Meteo lookups) to %s",
            len(enriched_records),
            len(weather_cache),
            enriched_path,
        )

        result: dict[str, Path | int] = {
            "raw_usgs_path": raw_usgs_path,
            "enriched_path": enriched_path,
            "processed_records": len(enriched_records),
            "weather_success_count": weather_success,
            "weather_failed_count": weather_failed,
        }

        if save_sample:
            sample_path = config.landing_zone_dir / "sample_earthquake_weather.json"
            sample_doc = {
                "batch_metadata": {
                    **output_doc["batch_metadata"],
                    "processed_records": min(10, len(enriched_records)),
                    "note": "Sample landing-zone JSON generated from live USGS + Open-Meteo APIs.",
                },
                "records": enriched_records[:10],
            }
            sample_path.write_text(json.dumps(sample_doc, indent=2), encoding="utf-8")
            result["sample_path"] = sample_path
            logger.info("Updated sample file at %s", sample_path)

        return result
    finally:
        if own_session:
            session.close()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingest live USGS earthquakes enriched with Open-Meteo weather data."
    )
    parser.add_argument(
        "--feed",
        choices=sorted(USGS_FEED_URLS.keys()),
        default=None,
        help="Named USGS GeoJSON feed (overrides USGS_FEED env var).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Max earthquake events to enrich (0 = all events in feed).",
    )
    parser.add_argument(
        "--save-sample",
        action="store_true",
        help="Also write up to 10 records to landing_zone/sample_earthquake_weather.json.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    base_cfg = PipelineConfig.from_env()
    if args.feed:
        cfg = PipelineConfig(
            usgs_feed=args.feed,
            usgs_feed_url=USGS_FEED_URLS[args.feed],
            open_meteo_url=base_cfg.open_meteo_url,
            max_events=base_cfg.max_events,
            request_timeout_sec=base_cfg.request_timeout_sec,
            max_retries=base_cfg.max_retries,
            backoff_base_sec=base_cfg.backoff_base_sec,
            backoff_max_sec=base_cfg.backoff_max_sec,
            open_meteo_delay_sec=base_cfg.open_meteo_delay_sec,
            landing_zone_dir=base_cfg.landing_zone_dir,
            sqlite_db_path=base_cfg.sqlite_db_path,
            star_db_path=base_cfg.star_db_path,
        )
    else:
        cfg = base_cfg

    summary = run_ingestion(cfg, limit=args.limit, save_sample=args.save_sample)
    logger.info("Ingestion complete: %s", summary)


if __name__ == "__main__":
    main()
