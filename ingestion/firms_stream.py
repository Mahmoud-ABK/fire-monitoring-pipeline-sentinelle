import io
import json
import os
import time
from datetime import UTC, datetime

import pandas as pd
import requests
import structlog
from confluent_kafka import Producer

from utils.logging_config import configure_logging
from utils.retry import retry

REGIONS = {
    "north_africa":       (  -5,  15,  37,  20),
    "southern_europe":    (  -5,  35,  45,  50),
    "sub_saharan_africa": ( -18, -35,  52,  15),
    "north_america_west": (-125,  25, -100,  55),
    "south_america":      ( -82, -35,  -34,  12),
    "southeast_asia":     (  95, -10, 141,  28),
    "australia":          ( 113, -44, 154, -10),
}

_FIRMS_BASE = "https://firms.modaps.eosdis.nasa.gov/api"
_DATASET = "VIIRS_SNPP_NRT"
_TOPIC = "firms-raw"
_DAY_RANGE = 2
_POLL_INTERVAL_SECONDS = 300


@retry()
def _fetch_csv(url: str) -> str:
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    return resp.text


def _firms_url(map_key: str, west, south, east, north) -> str:
    start_date = datetime.now(UTC).strftime("%Y-%m-%d")
    return (
        f"{_FIRMS_BASE}/area/csv/{map_key}/{_DATASET}"
        f"/{west},{south},{east},{north}/{_DAY_RANGE}/{start_date}"
    )


def _acq_datetime_iso(acq_date: str, acq_time) -> str:
    time_str = str(int(acq_time)).zfill(4)
    return pd.to_datetime(
        f"{acq_date} {time_str}",
        format="%Y-%m-%d %H%M",
        utc=True,
    ).isoformat()


def _delivery_callback(err, msg):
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


def fetch_firms_region(region_name: str, west, south, east, north) -> pd.DataFrame:
    log = structlog.get_logger()
    map_key = os.environ["FIRMS_MAP_KEY"]
    url = _firms_url(map_key, west, south, east, north)

    t0 = time.monotonic()
    csv_text = _fetch_csv(url)
    duration_ms = round((time.monotonic() - t0) * 1000)

    df = pd.read_csv(io.StringIO(csv_text))
    log.info(
        "firms_stream.region_fetch",
        region=region_name,
        row_count=len(df),
        duration_ms=duration_ms,
    )

    if len(df) == 0:
        log.info("firms_stream.region_empty", region=region_name)

    return df


def publish_new_detections(
    df: pd.DataFrame,
    region_name: str,
    seen: set,
    producer: Producer,
) -> int:
    if df.empty:
        return 0

    published = 0
    for row in df.itertuples(index=False):
        try:
            acq_datetime = _acq_datetime_iso(str(row.acq_date), row.acq_time)
        except Exception:
            continue

        key = (float(row.latitude), float(row.longitude), acq_datetime)
        if key in seen:
            continue
        seen.add(key)

        payload = {
            "latitude":    float(row.latitude),
            "longitude":   float(row.longitude),
            "bright_ti4":  float(row.bright_ti4) if pd.notna(row.bright_ti4) else None,
            "bright_ti5":  float(row.bright_ti5) if pd.notna(row.bright_ti5) else None,
            "scan":        float(row.scan),
            "track":       float(row.track),
            "acq_date":    str(row.acq_date),
            "acq_time":    int(row.acq_time),
            "acq_datetime": acq_datetime,
            "satellite":   str(row.satellite),
            "instrument":  str(row.instrument),
            "confidence":  str(row.confidence) if pd.notna(row.confidence) else None,
            "version":     str(row.version) if pd.notna(row.version) else None,
            "frp":         float(row.frp) if pd.notna(row.frp) else None,
            "daynight":    str(row.daynight) if pd.notna(row.daynight) else None,
            "type":        None,
            "dataset_id":  _DATASET,
            "region":      region_name,
        }

        producer.produce(
            topic=_TOPIC,
            key=region_name.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
            callback=_delivery_callback,
        )
        published += 1

    return published


def run_producer() -> None:
    configure_logging()
    log = structlog.get_logger()

    producer = Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 1000,
        "linger.ms": 100,
        "compression.type": "lz4",
    })

    seen: set[tuple] = set()

    log.info("firms_stream.start", regions=list(REGIONS.keys()))

    while True:
        cycle_start = time.time()
        total_published = 0

        for region_name, (west, south, east, north) in REGIONS.items():
            try:
                df = fetch_firms_region(region_name, west, south, east, north)
                published = publish_new_detections(df, region_name, seen, producer)
                total_published += published
            except Exception as e:
                log.error("firms_stream.region_failed", region=region_name, error=str(e))

        producer.flush(timeout=30)

        cycle_duration = time.time() - cycle_start
        log.info(
            "firms_stream.cycle_done",
            published=total_published,
            duration_s=round(cycle_duration, 1),
        )

        sleep_time = max(0, _POLL_INTERVAL_SECONDS - cycle_duration)
        time.sleep(sleep_time)


if __name__ == "__main__":
    run_producer()
