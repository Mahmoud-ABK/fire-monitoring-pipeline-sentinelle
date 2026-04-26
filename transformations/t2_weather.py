from datetime import UTC, datetime

import structlog
from sqlalchemy import text

from ingestion.openmeteo_batch import fetch_weather_for_incident
from utils.db import get_engine
from utils.logging_config import configure_logging

_INSERT_SQL = text("""
    INSERT INTO fire_incidents_weather (
        incident_id, weather_date,
        requested_lat, requested_lon,
        snapped_lat, snapped_lon,
        elevation,
        temperature_2m_max, temperature_2m_min,
        precipitation_sum, wind_speed_10m_max,
        wind_direction_10m_dominant, wind_gusts_10m_max,
        weather_source
    ) VALUES (
        :incident_id, :weather_date,
        :requested_lat, :requested_lon,
        :snapped_lat, :snapped_lon,
        :elevation,
        :temperature_2m_max, :temperature_2m_min,
        :precipitation_sum, :wind_speed_10m_max,
        :wind_direction_10m_dominant, :wind_gusts_10m_max,
        :weather_source
    )
    ON CONFLICT (incident_id) DO NOTHING
""")

_BATCH_SIZE = 100


def enrich_with_weather(incident: dict, weather: dict) -> dict:
    """Pure function. No I/O."""
    if isinstance(weather, dict) and weather.get("error"):
        raise ValueError(weather.get("reason", "unknown weather error"))
    return {
        "incident_id": incident["incident_id"],
        "weather_date": weather["weather_date"],
        "requested_lat": weather["requested_lat"],
        "requested_lon": weather["requested_lon"],
        "snapped_lat": weather["snapped_lat"],
        "snapped_lon": weather["snapped_lon"],
        "elevation": weather.get("elevation"),
        "temperature_2m_max": weather["temperature_2m_max"],
        "temperature_2m_min": weather["temperature_2m_min"],
        "precipitation_sum": weather["precipitation_sum"],
        "wind_speed_10m_max": weather["wind_speed_10m_max"],
        "wind_direction_10m_dominant": weather["wind_direction_10m_dominant"],
        "wind_gusts_10m_max": weather["wind_gusts_10m_max"],
        "weather_source": weather["source"],
    }


def run_t2_weather() -> int:
    """Entry point. Returns count enriched."""
    configure_logging()
    log = structlog.get_logger()
    engine = get_engine()

    start = datetime.now(tz=UTC)

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT incident_id, centroid_lat, centroid_lon, first_detected_at"
                " FROM fire_incidents WHERE weather_enriched = FALSE"
            )
        ).fetchall()
        incidents = [dict(r._mapping) for r in rows]

    log.info("t2_weather.start", incident_count=len(incidents))

    if not incidents:
        return 0

    enriched = 0
    skipped = 0
    batch: list[dict] = []
    batch_ids: list[int] = []

    for incident in incidents:
        incident_id = incident["incident_id"]
        fda = incident["first_detected_at"]
        if hasattr(fda, "astimezone"):
            weather_date = fda.astimezone(UTC).date().isoformat()
        else:
            weather_date = (
                datetime.fromisoformat(str(fda).replace("Z", "+00:00"))
                .astimezone(UTC)
                .date()
                .isoformat()
            )

        weather = fetch_weather_for_incident(
            float(incident["centroid_lat"]),
            float(incident["centroid_lon"]),
            weather_date,
        )

        if weather is None:
            log.warning(
                "t2_weather.skip", incident_id=incident_id, reason="no_cache_entry"
            )
            skipped += 1
            continue

        row = enrich_with_weather(incident, weather)
        batch.append(row)
        batch_ids.append(int(incident_id))
        log.debug("t2_weather.enriched", incident_id=incident_id)

        if len(batch) >= _BATCH_SIZE:
            with engine.begin() as conn:
                conn.execute(_INSERT_SQL, batch)
                conn.execute(
                    text(
                        "UPDATE fire_incidents SET weather_enriched = TRUE"
                        " WHERE incident_id = :id"
                    ),
                    [{"id": iid} for iid in batch_ids],
                )
            enriched += len(batch)
            batch = []
            batch_ids = []

    if batch:
        with engine.begin() as conn:
            conn.execute(_INSERT_SQL, batch)
            conn.execute(
                text(
                    "UPDATE fire_incidents SET weather_enriched = TRUE"
                    " WHERE incident_id = :id"
                ),
                [{"id": iid} for iid in batch_ids],
            )
        enriched += len(batch)

    duration = (datetime.now(tz=UTC) - start).total_seconds()
    log.info(
        "t2_weather.done",
        enriched=enriched,
        skipped=skipped,
        duration_s=round(duration, 2),
    )
    return enriched
