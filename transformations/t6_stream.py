import json
import os
from datetime import UTC, date, timedelta

import pandas as pd
import structlog
from confluent_kafka import Consumer, KafkaError, Producer
from sqlalchemy import text

from utils.db import get_engine
from utils.logging_config import configure_logging

# ── Pure functions (no DB/Kafka calls) ────────────────────────────────────────

def deduplicate_detections(
    messages: list[dict],
    seen: set,
) -> tuple[list[dict], set]:
    """
    Dedup key: (latitude, longitude, acq_datetime).
    Returns (new_messages, updated_seen).
    new_messages contains only messages whose key is not in seen.
    updated_seen includes all keys from this batch.
    """
    new_messages: list[dict] = []
    updated_seen = set(seen)
    for msg in messages:
        key = (msg["latitude"], msg["longitude"], msg["acq_datetime"])
        if key not in updated_seen:
            updated_seen.add(key)
            new_messages.append(msg)
    return new_messages, updated_seen


def update_incident_centroid(incident: dict, new_detection: dict) -> dict:
    """
    Incremental centroid and aggregate update.
    Returns a new dict; does not modify either argument.
    """
    updated = dict(incident)
    old_count = updated["detection_count"]

    updated["centroid_lat"] = (
        updated["centroid_lat"] * old_count + new_detection["latitude"]
    ) / (old_count + 1)
    updated["centroid_lon"] = (
        updated["centroid_lon"] * old_count + new_detection["longitude"]
    ) / (old_count + 1)
    updated["detection_count"] = old_count + 1

    new_frp = new_detection.get("frp")
    if new_frp is not None:
        current_max = updated.get("max_frp")
        updated["max_frp"] = new_frp if current_max is None else max(current_max, new_frp)

    new_dt = pd.to_datetime(new_detection["acq_datetime"], utc=True)
    current_last = updated.get("last_detected_at")
    if current_last is not None:
        if isinstance(current_last, str):
            current_last = pd.to_datetime(current_last, utc=True)
        elif hasattr(current_last, "tzinfo") and current_last.tzinfo is None:
            current_last = current_last.replace(tzinfo=UTC)
        updated["last_detected_at"] = max(current_last, new_dt)
    else:
        updated["last_detected_at"] = new_dt

    det_id = new_detection.get("id")
    if det_id is not None:
        ids = list(updated.get("source_detection_ids") or [])
        ids.append(det_id)
        updated["source_detection_ids"] = ids

    return updated


# ── Grid helpers (must match T1 exactly) ──────────────────────────────────────

def compute_grid(lat: float, lon: float) -> tuple[float, float]:
    grid_lat = round(round(lat / 0.1) * 0.1, 1)
    grid_lon = round(round(lon / 0.1) * 0.1, 1)
    return grid_lat, grid_lon


def compute_week_bucket(acq_datetime_str: str) -> date:
    dt = pd.to_datetime(acq_datetime_str, utc=True)
    d = dt.date()
    return d - timedelta(days=d.weekday())


# ── SQL statements ─────────────────────────────────────────────────────────────

_INSERT_DETECTION_SQL = text("""
    INSERT INTO raw_fire_detections (
        latitude, longitude, bright_ti4, bright_ti5,
        scan, track, acq_date, acq_time, acq_datetime,
        satellite, instrument, confidence, version,
        frp, daynight, type, dataset_id, region
    ) VALUES (
        :latitude, :longitude, :bright_ti4, :bright_ti5,
        :scan, :track, :acq_date, :acq_time, :acq_datetime,
        :satellite, :instrument, :confidence, :version,
        :frp, :daynight, :type, :dataset_id, :region
    )
    ON CONFLICT DO NOTHING
    RETURNING id
""")

_LOOKUP_INCIDENT_SQL = text("""
    SELECT incident_id, centroid_lat, centroid_lon, detection_count,
           max_frp, last_detected_at, source_detection_ids
    FROM fire_incidents
    WHERE centroid_lat BETWEEN :lat_min AND :lat_max
      AND centroid_lon BETWEEN :lon_min AND :lon_max
      AND last_detected_at >= NOW() - INTERVAL '7 days'
    ORDER BY last_detected_at DESC
    LIMIT 1
""")

_UPDATE_INCIDENT_SQL = text("""
    UPDATE fire_incidents SET
        centroid_lat         = :centroid_lat,
        centroid_lon         = :centroid_lon,
        last_detected_at     = GREATEST(last_detected_at, :last_detected_at),
        detection_count      = detection_count + 1,
        max_frp              = GREATEST(max_frp, :max_frp),
        source_detection_ids = source_detection_ids || ARRAY[:new_detection_id]::bigint[],
        updated_at           = NOW()
    WHERE incident_id = :incident_id
""")

_INSERT_INCIDENT_SQL = text("""
    INSERT INTO fire_incidents (
        grid_lat, grid_lon, week_bucket,
        centroid_lat, centroid_lon,
        first_detected_at, last_detected_at,
        detection_count, max_frp, max_brightness,
        region, source_dataset_ids, source_detection_ids,
        weather_enriched, exposure_scored,
        created_at, updated_at
    ) VALUES (
        :grid_lat, :grid_lon, :week_bucket,
        :centroid_lat, :centroid_lon,
        :acq_datetime, :acq_datetime,
        1, :max_frp, :max_brightness,
        :region, :source_dataset_ids, :source_detection_ids,
        FALSE, FALSE,
        NOW(), NOW()
    )
    ON CONFLICT (grid_lat, grid_lon, week_bucket) DO UPDATE SET
        centroid_lat         = (fire_incidents.centroid_lat * fire_incidents.detection_count
                                + EXCLUDED.centroid_lat) / (fire_incidents.detection_count + 1),
        centroid_lon         = (fire_incidents.centroid_lon * fire_incidents.detection_count
                                + EXCLUDED.centroid_lon) / (fire_incidents.detection_count + 1),
        last_detected_at     = GREATEST(fire_incidents.last_detected_at, EXCLUDED.last_detected_at),
        detection_count      = fire_incidents.detection_count + 1,
        max_frp              = GREATEST(fire_incidents.max_frp, EXCLUDED.max_frp),
        source_detection_ids = fire_incidents.source_detection_ids || EXCLUDED.source_detection_ids,
        updated_at           = NOW()
    RETURNING incident_id
""")


# ── Kafka helpers ──────────────────────────────────────────────────────────────

def _delivery_callback(err, msg) -> None:
    log = structlog.get_logger()
    if err:
        log.error(
            "kafka.delivery_failed",
            error=str(err),
            topic=msg.topic(),
            partition=msg.partition(),
        )
    else:
        log.debug(
            "kafka.delivered",
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
        )


def _make_producer() -> Producer:
    return Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 1000,
        "linger.ms": 100,
        "compression.type": "lz4",
    })


# ── Message processing ─────────────────────────────────────────────────────────

def process_message(msg, seen: set, consumer: Consumer, producer: Producer, engine) -> None:
    log = structlog.get_logger()

    log.debug("t6_stream.message_received", offset=msg.offset(), partition=msg.partition())

    detection = json.loads(msg.value().decode("utf-8"))

    # Apply T1-equivalent filters
    confidence = detection.get("confidence")
    det_type = detection.get("type")
    if confidence == "l":
        log.debug("t6_stream.filtered", reason="low_confidence", offset=msg.offset())
        consumer.commit(message=msg)
        return
    if det_type is not None and det_type != 0:
        log.debug("t6_stream.filtered", reason="non_vegetation_type", offset=msg.offset())
        consumer.commit(message=msg)
        return

    # In-memory dedup
    [detection], updated_seen = deduplicate_detections([detection], seen)  # type: ignore[assignment]
    if not [detection]:
        consumer.commit(message=msg)
        return
    seen.update(updated_seen - seen)

    lat = detection["latitude"]
    lon = detection["longitude"]
    acq_datetime_str = detection["acq_datetime"]
    acq_datetime = pd.to_datetime(acq_datetime_str, utc=True).to_pydatetime()
    acq_date = acq_datetime.date()

    with engine.begin() as conn:
        # Insert detection (ON CONFLICT DO NOTHING RETURNING id)
        row = conn.execute(
            _INSERT_DETECTION_SQL,
            {
                "latitude":    lat,
                "longitude":   lon,
                "bright_ti4":  detection.get("bright_ti4"),
                "bright_ti5":  detection.get("bright_ti5"),
                "scan":        detection["scan"],
                "track":       detection["track"],
                "acq_date":    acq_date,
                "acq_time":    detection["acq_time"],
                "acq_datetime": acq_datetime,
                "satellite":   detection["satellite"],
                "instrument":  detection["instrument"],
                "confidence":  confidence,
                "version":     detection.get("version"),
                "frp":         detection.get("frp"),
                "daynight":    detection.get("daynight"),
                "type":        det_type,
                "dataset_id":  detection["dataset_id"],
                "region":      detection["region"],
            },
        ).fetchone()

        if row is None:
            log.debug(
                "t6_stream.db_duplicate",
                lat=lat,
                lon=lon,
                acq_datetime=acq_datetime_str,
            )
            consumer.commit(message=msg)
            return

        detection_id = row.id
        log.debug("t6_stream.detection_inserted", detection_id=detection_id)

        detection["id"] = detection_id

        # Incident lookup: bounding box ±0.15° + 7-day recency
        existing = conn.execute(
            _LOOKUP_INCIDENT_SQL,
            {
                "lat_min": lat - 0.15,
                "lat_max": lat + 0.15,
                "lon_min": lon - 0.15,
                "lon_max": lon + 0.15,
            },
        ).fetchone()

        grid_lat, grid_lon = compute_grid(lat, lon)
        week_bucket = compute_week_bucket(acq_datetime_str)

        if existing is not None:
            existing_dict = dict(existing._mapping)
            updated = update_incident_centroid(existing_dict, detection)

            conn.execute(
                _UPDATE_INCIDENT_SQL,
                {
                    "centroid_lat":      updated["centroid_lat"],
                    "centroid_lon":      updated["centroid_lon"],
                    "last_detected_at":  updated["last_detected_at"],
                    "max_frp":           updated.get("max_frp"),
                    "new_detection_id":  detection_id,
                    "incident_id":       existing_dict["incident_id"],
                },
            )

            incident_id = existing_dict["incident_id"]
            centroid_lat = updated["centroid_lat"]
            centroid_lon = updated["centroid_lon"]
            detection_count = updated["detection_count"]
            max_frp = updated.get("max_frp")
            last_detected_at_iso = updated["last_detected_at"].isoformat()
            action = "updated"

            log.debug(
                "t6_stream.incident_updated",
                incident_id=incident_id,
                detection_count=detection_count,
            )

        else:
            result = conn.execute(
                _INSERT_INCIDENT_SQL,
                {
                    "grid_lat":           grid_lat,
                    "grid_lon":           grid_lon,
                    "week_bucket":        week_bucket,
                    "centroid_lat":       lat,
                    "centroid_lon":       lon,
                    "acq_datetime":       acq_datetime,
                    "max_frp":            detection.get("frp"),
                    "max_brightness":     detection.get("bright_ti4"),
                    "region":             detection["region"],
                    "source_dataset_ids": [detection["dataset_id"]],
                    "source_detection_ids": [detection_id],
                },
            ).fetchone()

            incident_id = result.incident_id
            centroid_lat = lat
            centroid_lon = lon
            detection_count = 1
            max_frp = detection.get("frp")
            last_detected_at_iso = acq_datetime.isoformat()
            action = "created"

            log.info(
                "t6_stream.incident_created",
                incident_id=incident_id,
                grid_lat=grid_lat,
                grid_lon=grid_lon,
            )

    # Publish to fire-incidents-updated
    payload = json.dumps({
        "incident_id":     incident_id,
        "action":          action,
        "centroid_lat":    centroid_lat,
        "centroid_lon":    centroid_lon,
        "detection_count": detection_count,
        "max_frp":         max_frp,
        "last_detected_at": last_detected_at_iso,
        "region":          detection["region"],
    }).encode("utf-8")

    producer.produce(
        topic="fire-incidents-updated",
        key=str(incident_id).encode("utf-8"),
        value=payload,
        callback=_delivery_callback,
    )

    consumer.commit(message=msg)


# ── Consumer entry point ───────────────────────────────────────────────────────

def run_t6_consumer() -> None:
    configure_logging()
    log = structlog.get_logger()

    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "group.id": "t6-stream-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    producer = _make_producer()
    engine = get_engine()
    seen: set[tuple] = set()

    consumer.subscribe(["firms-raw"])
    log.info("t6_stream.start")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                log.error("t6_stream.kafka_error", error=str(msg.error()))
                continue

            try:
                process_message(msg, seen, consumer, producer, engine)
            except Exception as e:
                log.error(
                    "t6_stream.message_failed",
                    error=str(e),
                    offset=msg.offset(),
                )
                consumer.commit(message=msg)

    finally:
        consumer.close()
        producer.flush(timeout=30)
        engine.dispose()


if __name__ == "__main__":
    run_t6_consumer()
