import time
from collections import Counter
from datetime import UTC, datetime

import pandas as pd
import requests
import structlog
from sqlalchemy import text

from utils.db import get_engine
from utils.logging_config import configure_logging
from utils.retry import retry

_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
_DAILY_VARS = (
    "temperature_2m_max,temperature_2m_min,precipitation_sum,"
    "wind_speed_10m_max,wind_direction_10m_dominant,wind_gusts_10m_max"
)
_BATCH_SIZE = 100

_INSERT_SQL = text("""
    INSERT INTO raw_weather_readings (
        requested_lat, requested_lon, snapped_lat, snapped_lon,
        elevation, weather_date,
        temperature_2m_max, temperature_2m_min, precipitation_sum,
        wind_speed_10m_max, wind_direction_10m_dominant, wind_gusts_10m_max,
        source
    ) VALUES (
        :requested_lat, :requested_lon, :snapped_lat, :snapped_lon,
        :elevation, :weather_date,
        :temperature_2m_max, :temperature_2m_min, :precipitation_sum,
        :wind_speed_10m_max, :wind_direction_10m_dominant, :wind_gusts_10m_max,
        :source
    )
    ON CONFLICT (requested_lat, requested_lon, weather_date) DO NOTHING
""")


@retry()
def _fetch_bulk(params: dict) -> requests.Response:
    resp = requests.get(_ARCHIVE_URL, params=params, timeout=60)
    resp.raise_for_status()
    return resp


def fetch_weather_for_incident(lat: float, lon: float, date: str) -> dict | None:
    """Cache read only. No API call. Returns dict or None."""
    engine = get_engine()
    with engine.connect() as conn:
        row = conn.execute(
            text("""
                SELECT * FROM raw_weather_readings
                WHERE requested_lat = :lat
                  AND requested_lon = :lon
                  AND weather_date = :date
            """),
            {"lat": lat, "lon": lon, "date": date},
        ).fetchone()
    engine.dispose()
    if row is None:
        return None
    log = structlog.get_logger()
    log.debug("openmeteo.cache_hit", lat=lat, lon=lon, date=date)
    return dict(row._mapping)


def run_openmeteo_batch() -> int:
    """Bulk fetch + cache. Returns number of API calls made."""
    configure_logging()
    log = structlog.get_logger()
    engine = get_engine()
    wall_start = time.monotonic()

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT incident_id, centroid_lat, centroid_lon, first_detected_at"
                " FROM fire_incidents WHERE weather_enriched = FALSE"
            )
        ).fetchall()
        incidents = [dict(r._mapping) for r in rows]

    if not incidents:
        log.info(
            "openmeteo.batch_start",
            incident_count=0,
            unique_locations=0,
            unique_dates=0,
        )
        log.info(
            "openmeteo.batch_done",
            api_calls_made=0,
            rows_inserted=0,
            duration_s=0.0,
        )
        engine.dispose()
        return 0

    for inc in incidents:
        fda = inc["first_detected_at"]
        if hasattr(fda, "astimezone"):
            inc["weather_date"] = fda.astimezone(UTC).date()
        else:
            inc["weather_date"] = (
                datetime.fromisoformat(str(fda).replace("Z", "+00:00"))
                .astimezone(UTC)
                .date()
            )

    seen: set[tuple] = set()
    dedup: list[dict] = []
    for inc in incidents:
        key = (inc["centroid_lat"], inc["centroid_lon"], inc["weather_date"])
        if key not in seen:
            seen.add(key)
            dedup.append(
                {
                    "centroid_lat": inc["centroid_lat"],
                    "centroid_lon": inc["centroid_lon"],
                    "weather_date": inc["weather_date"],
                }
            )

    unique_dates = sorted({r["weather_date"] for r in dedup})
    log.info(
        "openmeteo.batch_start",
        incident_count=len(incidents),
        unique_locations=len(dedup),
        unique_dates=len(unique_dates),
    )

    cached_keys: set[tuple] = set()
    with engine.connect() as conn:
        for d in unique_dates:
            result = conn.execute(
                text(
                    "SELECT requested_lat, requested_lon, weather_date"
                    " FROM raw_weather_readings WHERE weather_date = :d"
                ),
                {"d": d},
            )
            for r in result:
                cached_keys.add(
                    (float(r.requested_lat), float(r.requested_lon), r.weather_date)
                )

    to_fetch = [
        r
        for r in dedup
        if (float(r["centroid_lat"]), float(r["centroid_lon"]), r["weather_date"])
        not in cached_keys
    ]

    if not to_fetch:
        log.info(
            "openmeteo.batch_done",
            api_calls_made=0,
            rows_inserted=0,
            duration_s=round(time.monotonic() - wall_start, 2),
        )
        engine.dispose()
        return 0

    date_totals: Counter = Counter(r["weather_date"] for r in dedup)
    df_fetch = pd.DataFrame(to_fetch)
    api_calls_made = 0
    rows_inserted = 0

    df_fetch = df_fetch.sort_values("weather_date", ascending=False)
    for date_val, group in df_fetch.groupby("weather_date", sort=False):
        date_str = date_val.isoformat() if hasattr(date_val, "isoformat") else str(date_val)
        total_for_date = date_totals[date_val]
        n_chunks = (len(group) + _BATCH_SIZE - 1) // _BATCH_SIZE
        log.info(
            "openmeteo.date_group",
            date=date_str,
            location_count=total_for_date,
            cache_hits=total_for_date - len(group),
            api_calls_needed=n_chunks,
        )

        for i in range(0, len(group), _BATCH_SIZE):
            chunk = group.iloc[i : i + _BATCH_SIZE]
            lats = chunk["centroid_lat"].tolist()
            lons = chunk["centroid_lon"].tolist()
            params = {
                "latitude": ",".join(str(v) for v in lats),
                "longitude": ",".join(str(v) for v in lons),
                "start_date": date_str,
                "end_date": date_str,
                "daily": _DAILY_VARS,
                "timezone": "UTC",
            }

            t0 = time.monotonic()
            try:
                resp = _fetch_bulk(params)
            except Exception as exc:
                status_code = None
                reason = None
                if isinstance(exc, requests.HTTPError) and exc.response is not None:
                    status_code = exc.response.status_code
                    try:
                        body = exc.response.json()
                        reason = body.get("reason") or body.get("error") or exc.response.text[:300]
                    except Exception:
                        reason = exc.response.text[:300]
                log.error(
                    "openmeteo.api_call_failed",
                    date=date_str,
                    location_count=len(chunk),
                    exc_type=type(exc).__name__,
                    status_code=status_code,
                    reason=reason,
                )
                if status_code == 429:
                    log.warning("openmeteo.rate_limited", rows_inserted=rows_inserted)
                    engine.dispose()
                    return api_calls_made
                continue

            duration_ms = round((time.monotonic() - t0) * 1000)
            data = resp.json()

            if isinstance(data, dict):
                if data.get("error"):
                    log.error(
                        "openmeteo.api_error", date=date_str, reason=data.get("reason")
                    )
                    continue
                # Single-location request returns a dict, not a list
                data = [data]

            log.info(
                "openmeteo.api_call",
                date=date_str,
                location_count=len(chunk),
                duration_ms=duration_ms,
            )
            api_calls_made += 1

            records = []
            for idx, row_data in enumerate(chunk.itertuples(index=False)):
                if idx >= len(data):
                    break
                weather = data[idx]
                daily = weather["daily"]
                records.append(
                    {
                        "requested_lat": float(row_data.centroid_lat),
                        "requested_lon": float(row_data.centroid_lon),
                        "snapped_lat": float(weather["latitude"]),
                        "snapped_lon": float(weather["longitude"]),
                        "elevation": weather.get("elevation"),
                        "weather_date": row_data.weather_date,
                        "temperature_2m_max": daily["temperature_2m_max"][0],
                        "temperature_2m_min": daily["temperature_2m_min"][0],
                        "precipitation_sum": daily["precipitation_sum"][0],
                        "wind_speed_10m_max": daily["wind_speed_10m_max"][0],
                        "wind_direction_10m_dominant": int(
                            daily["wind_direction_10m_dominant"][0]
                        ),
                        "wind_gusts_10m_max": daily["wind_gusts_10m_max"][0],
                        "source": "archive",
                    }
                )

            if records:
                with engine.begin() as conn:
                    conn.execute(_INSERT_SQL, records)
                rows_inserted += len(records)

    duration_s = round(time.monotonic() - wall_start, 2)
    log.info(
        "openmeteo.batch_done",
        api_calls_made=api_calls_made,
        rows_inserted=rows_inserted,
        duration_s=duration_s,
    )
    engine.dispose()
    return api_calls_made
