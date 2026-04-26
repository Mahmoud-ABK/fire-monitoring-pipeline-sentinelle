"""
Print row counts and sample rows for every pipeline table.

Usage (from project root):
    pixi run python dev/sample_db.py
"""

import sys

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import text

sys.path.insert(0, ".")
load_dotenv()
from utils.db import get_engine  # noqa: E402

_TABLES = [
    "raw_fire_detections",
    "raw_weather_readings",
    "geonames_cities",
    "fire_incidents",
    "fire_incidents_weather",
    "fire_population_exposure",
    "fire_population_exposure_cities",
]

_SAMPLE_SIZE = 3


def main() -> None:
    engine = get_engine()

    with engine.connect() as conn:
        for table in _TABLES:
            count = conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar()
            print(f"\n{'─' * 60}")
            print(f"  {table}  ({count:,} rows)")
            print(f"{'─' * 60}")

            if count == 0:
                print("  (empty)")
                continue

            df = pd.read_sql(
                text(f"SELECT * FROM {table} LIMIT {_SAMPLE_SIZE}"),
                conn,
            )
            # Transpose so wide tables don't wrap off screen
            print(df.T.to_string())

    engine.dispose()


if __name__ == "__main__":
    main()
