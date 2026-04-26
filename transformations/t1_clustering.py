from datetime import UTC, date, datetime, timedelta
from typing import Any

import pandas as pd
import structlog
from sqlalchemy import text

from utils.db import get_engine
from utils.logging_config import configure_logging


def filter_detections(df: pd.DataFrame) -> pd.DataFrame:
    """Remove low-confidence and non-vegetation detections."""
    type_mask = df["type"].isna() | (df["type"] == 0)
    conf_mask = df["confidence"] != "l"
    return df[type_mask & conf_mask].reset_index(drop=True)


def cluster_detections(df: pd.DataFrame) -> pd.DataFrame:
    """Grid-bin filtered detections into fire incidents."""
    if df.empty:
        return pd.DataFrame()

    log = structlog.get_logger()
    df = df.copy()

    # Warn on rows with null acq_datetime (excluded from time aggregates)
    null_dt_mask = df["acq_datetime"].isna()
    for row_id in df.loc[null_dt_mask, "id"]:
        log.warning("t1_clustering.null_acq_datetime", row_id=int(row_id))

    # Grid bins
    df["grid_lat"] = (df["latitude"] / 0.1).round() * 0.1
    df["grid_lon"] = (df["longitude"] / 0.1).round() * 0.1

    # Week bucket: Monday of the ISO week of acq_date
    df["acq_date"] = pd.to_datetime(df["acq_date"]).dt.date
    df["week_bucket"] = df["acq_date"].apply(lambda d: d - timedelta(days=d.weekday()))

    rows: list[dict[str, Any]] = []

    for (grid_lat, grid_lon, week_bucket), group in df.groupby(
        ["grid_lat", "grid_lon", "week_bucket"], sort=False
    ):
        valid_dt = group["acq_datetime"].dropna()
        if valid_dt.empty:
            log.warning(
                "t1_clustering.no_valid_datetime",
                grid_lat=float(grid_lat),
                grid_lon=float(grid_lon),
            )
            continue

        first_detected_at = valid_dt.min()
        last_detected_at = valid_dt.max()

        frp_vals = group["frp"]
        all_frp_null = frp_vals.isna().all()

        if all_frp_null:
            # Region of earliest detection
            region = group.loc[valid_dt.idxmin(), "region"]
        else:
            region = group.loc[frp_vals.idxmax(), "region"]

        frp_mean = frp_vals.mean()
        frp_max = frp_vals.max()
        brightness_max = group["bright_ti4"].max()

        rows.append(
            {
                "grid_lat": round(float(grid_lat), 10),
                "grid_lon": round(float(grid_lon), 10),
                "week_bucket": week_bucket,
                "centroid_lat": float(group["latitude"].mean()),
                "centroid_lon": float(group["longitude"].mean()),
                "detection_count": len(group),
                "mean_frp": None if pd.isna(frp_mean) else float(frp_mean),
                "max_frp": None if pd.isna(frp_max) else float(frp_max),
                "max_brightness": None if pd.isna(brightness_max) else float(brightness_max),
                "first_detected_at": first_detected_at,
                "last_detected_at": last_detected_at,
                "source_detection_ids": [int(x) for x in group["id"].tolist()],
                "source_dataset_ids": [
                    str(x) for x in group["dataset_id"].dropna().unique().tolist()
                ],
                "region": region,
            }
        )

    return pd.DataFrame(rows)


_UPSERT_SQL = text("""
    INSERT INTO fire_incidents (
        grid_lat, grid_lon, week_bucket,
        centroid_lat, centroid_lon,
        detection_count, mean_frp, max_frp, max_brightness,
        first_detected_at, last_detected_at,
        source_detection_ids, source_dataset_ids,
        region
    ) VALUES (
        :grid_lat, :grid_lon, :week_bucket,
        :centroid_lat, :centroid_lon,
        :detection_count, :mean_frp, :max_frp, :max_brightness,
        :first_detected_at, :last_detected_at,
        :source_detection_ids, :source_dataset_ids,
        :region
    )
    ON CONFLICT (grid_lat, grid_lon, week_bucket) DO UPDATE SET
        centroid_lat         = EXCLUDED.centroid_lat,
        centroid_lon         = EXCLUDED.centroid_lon,
        detection_count      = EXCLUDED.detection_count,
        mean_frp             = EXCLUDED.mean_frp,
        max_frp              = EXCLUDED.max_frp,
        max_brightness       = EXCLUDED.max_brightness,
        first_detected_at    = EXCLUDED.first_detected_at,
        last_detected_at     = EXCLUDED.last_detected_at,
        source_detection_ids = EXCLUDED.source_detection_ids,
        source_dataset_ids   = EXCLUDED.source_dataset_ids,
        region               = EXCLUDED.region
""")


def run_t1_clustering() -> int:
    """Entry point: read raw_fire_detections, write fire_incidents. Returns row count upserted."""
    configure_logging()
    log = structlog.get_logger()
    engine = get_engine()

    start = datetime.now(tz=UTC)
    log.info("t1_clustering.start")

    cutoff = date.today() - timedelta(days=8)

    with engine.connect() as conn:
        df = pd.read_sql(
            text("SELECT * FROM raw_fire_detections WHERE acq_date >= :cutoff").bindparams(
                cutoff=cutoff
            ),
            conn,
        )

    log.info("t1_clustering.read", input_rows=len(df))

    if df.empty:
        log.info("t1_clustering.empty_input")
        return 0

    df_filtered = filter_detections(df)
    log.info("t1_clustering.filtered", post_filter_rows=len(df_filtered))

    if df_filtered.empty:
        log.info("t1_clustering.empty_after_filter")
        return 0

    incidents = cluster_detections(df_filtered)

    if incidents.empty:
        log.info("t1_clustering.empty_incidents")
        return 0

    count = 0
    with engine.begin() as conn:
        for _, row in incidents.iterrows():
            conn.execute(
                _UPSERT_SQL,
                {
                    "grid_lat": float(row["grid_lat"]),
                    "grid_lon": float(row["grid_lon"]),
                    "week_bucket": row["week_bucket"],
                    "centroid_lat": float(row["centroid_lat"]),
                    "centroid_lon": float(row["centroid_lon"]),
                    "detection_count": int(row["detection_count"]),
                    "mean_frp": row["mean_frp"],
                    "max_frp": row["max_frp"],
                    "max_brightness": row["max_brightness"],
                    "first_detected_at": row["first_detected_at"],
                    "last_detected_at": row["last_detected_at"],
                    "source_detection_ids": row["source_detection_ids"],
                    "source_dataset_ids": row["source_dataset_ids"],
                    "region": row["region"],
                },
            )
            count += 1

    duration = (datetime.now(tz=UTC) - start).total_seconds()
    log.info("t1_clustering.done", incident_count=count, duration_s=round(duration, 2))

    return count
