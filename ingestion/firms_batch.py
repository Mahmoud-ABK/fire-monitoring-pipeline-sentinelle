import io
import os
import time
from datetime import UTC, datetime, timedelta

import boto3
import botocore.config
import pandas as pd
import requests
import structlog
from botocore.exceptions import ClientError
from sqlalchemy import text

from utils.db import get_engine
from utils.logging_config import configure_logging
from utils.retry import retry

REGIONS = {
    "north_africa": (-5, 15, 37, 20),
    "southern_europe": (-5, 35, 45, 50),
    "sub_saharan_africa": (-18, -35, 52, 15),
    "north_america_west": (-125, 25, -100, 55),
    "south_america": (-82, -35, -34, 12),
    "southeast_asia": (95, -10, 141, 28),
    "australia": (113, -44, 154, -10),
}

_FIRMS_BASE = "https://firms.modaps.eosdis.nasa.gov/api"
_BUCKET = "firms-raw"

_INSERT_SQL = text("""
INSERT INTO raw_fire_detections (
    latitude, longitude, bright_ti4, bright_ti5, scan, track,
    acq_date, acq_time, acq_datetime, satellite, instrument,
    confidence, version, frp, daynight, type, dataset_id, region
) VALUES (
    :latitude, :longitude, :bright_ti4, :bright_ti5, :scan, :track,
    :acq_date, :acq_time, :acq_datetime, :satellite, :instrument,
    :confidence, :version, :frp, :daynight, :type, :dataset_id, :region
)
ON CONFLICT (latitude, longitude, acq_datetime)
WHERE acq_datetime IS NOT NULL
DO NOTHING
""")


def _s3_client():
    endpoint = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
    user = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
    password = os.environ.get("MINIO_SECRET_KEY", "minioadmin")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=user,
        aws_secret_access_key=password,
        config=botocore.config.Config(s3={"addressing_style": "path"}),
    )


def _ensure_bucket(s3, bucket: str) -> None:
    try:
        s3.create_bucket(Bucket=bucket)
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code not in ("BucketAlreadyExists", "BucketAlreadyOwnedByYou"):
            raise


@retry()
def _fetch_csv(url: str) -> str:
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    return resp.text


def _firms_url(
    map_key: str,
    dataset: str,
    bbox: tuple[float, float, float, float],
    day_range: int,
    start_date: str,
) -> str:
    w, s, e, n = bbox
    return f"{_FIRMS_BASE}/area/csv/{map_key}/{dataset}/{w},{s},{e},{n}/{day_range}/{start_date}"


def _acq_datetime(acq_date: str, acq_time) -> pd.Timestamp | None:
    try:
        time_str = str(int(acq_time)).zfill(4)
        return pd.to_datetime(
            f"{acq_date} {time_str}",
            format="%Y-%m-%d %H%M",
            utc=True,
        )
    except Exception:
        return None


def _opt_float(val) -> float | None:
    return float(val) if pd.notna(val) else None


def _opt_str(val) -> str | None:
    return str(val) if pd.notna(val) else None


def _opt_int(val) -> int | None:
    return int(val) if pd.notna(val) else None


def _build_rows(df: pd.DataFrame, dataset: str, region: str) -> list[dict]:
    rows = []
    for row in df.itertuples(index=False):
        type_val = getattr(row, "type", None)
        rows.append(
            {
                "latitude": float(row.latitude),
                "longitude": float(row.longitude),
                "bright_ti4": _opt_float(row.bright_ti4),
                "bright_ti5": _opt_float(row.bright_ti5),
                "scan": float(row.scan),
                "track": float(row.track),
                "acq_date": str(row.acq_date),
                "acq_time": int(row.acq_time),
                "acq_datetime": _acq_datetime(str(row.acq_date), row.acq_time),
                "satellite": str(row.satellite),
                "instrument": str(row.instrument),
                "confidence": _opt_str(row.confidence),
                "version": _opt_str(row.version),
                "frp": _opt_float(row.frp),
                "daynight": _opt_str(row.daynight),
                "type": _opt_int(type_val),
                "dataset_id": dataset,
                "region": region,
            }
        )
    return rows


def run_firms_batch(day_range: int = 2, start_date: str | None = None) -> int:
    """Pull NRT data for all regions. Returns total rows inserted.
    start_date: YYYY-MM-DD string. FIRMS treats this as the window START date
    (data returned spans [start_date, start_date + day_range - 1]).
    Defaults to (today - day_range) so the window ends yesterday with fully
    published NRT data.
    day_range: max 5. Hard API constraint."""
    configure_logging()
    log = structlog.get_logger()

    if not (1 <= day_range <= 5):
        raise ValueError(f"day_range must be between 1 and 5, got {day_range}")

    if start_date is None:
        start_date = (datetime.now(UTC) - timedelta(days=day_range - 1)).strftime("%Y-%m-%d")

    map_key = os.environ.get("FIRMS_MAP_KEY")
    if not map_key:
        raise ValueError("FIRMS_MAP_KEY environment variable not set")

    dataset = "VIIRS_SNPP_NRT"
    log.info("firms_batch.start", dataset=dataset, day_range=day_range, start_date=start_date)
    wall_start = time.monotonic()

    s3 = _s3_client()
    _ensure_bucket(s3, _BUCKET)

    engine = get_engine()
    total = 0

    for region, bbox in REGIONS.items():
        url = _firms_url(map_key, dataset, bbox, day_range, start_date)
        log.info("firms_batch.region_start", region=region)

        try:
            csv_text = _fetch_csv(url)
        except Exception as exc:
            log.error(
                "firms_batch.region_failed",
                region=region,
                exc_type=type(exc).__name__,
                start_date=start_date,
            )
            continue

        try:
            s3.put_object(
                Bucket=_BUCKET,
                Key=f"firms/{region}/{dataset}/{start_date}.csv",
                Body=csv_text.encode("utf-8"),
            )
        except Exception as exc:
            log.warning("firms_batch.minio_failed", region=region, exc_type=type(exc).__name__)

        df = pd.read_csv(io.StringIO(csv_text))
        if len(df) == 0:
            log.info("firms_batch.empty", region=region)
            continue

        if "type" not in df.columns:
            df["type"] = None

        rows = _build_rows(df, dataset, region)

        with engine.begin() as conn:
            conn.execute(_INSERT_SQL, rows)

        total += len(rows)
        log.info("firms_batch.region_done", region=region, rows=len(rows))

    elapsed = time.monotonic() - wall_start
    log.info("firms_batch.done", total_rows=total, elapsed_s=round(elapsed, 2))
    engine.dispose()
    return total


if __name__ == "__main__":
    run_firms_batch()
