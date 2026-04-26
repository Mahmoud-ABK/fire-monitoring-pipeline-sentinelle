"""
Truncate all pipeline tables and reset their sequences.
Leaves the airflow metadata database untouched.

Usage (from project root):
    pixi run python dev/clean_db.py
"""

import sys

from dotenv import load_dotenv
from sqlalchemy import text

sys.path.insert(0, ".")
load_dotenv()
from utils.db import get_engine  # noqa: E402

# Order respects FK constraints: children before parents.
_TABLES = [
    "fire_population_exposure_cities",
    "fire_population_exposure",
    "fire_incidents_weather",
    "fire_incidents",
    "raw_fire_detections",
    "raw_weather_readings",
    "geonames_cities",
]


def main() -> None:
    answer = input(f"This will TRUNCATE {len(_TABLES)} tables and reset all sequences. Continue? [y/N] ")
    if answer.strip().lower() != "y":
        print("Aborted.")
        return

    engine = get_engine()
    table_list = ", ".join(_TABLES)

    with engine.begin() as conn:
        conn.execute(text(f"TRUNCATE TABLE {table_list} RESTART IDENTITY CASCADE"))

    print(f"Truncated: {', '.join(_TABLES)}")
    engine.dispose()


if __name__ == "__main__":
    main()
