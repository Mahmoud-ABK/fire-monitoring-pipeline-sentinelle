import io
import os
import tempfile
import time
import zipfile

import pandas as pd
import requests
import structlog

from utils.db import get_engine
from utils.logging_config import configure_logging
from utils.retry import retry

_URL = "https://download.geonames.org/export/dump/cities1000.zip"

_USECOLS = [0, 1, 2, 4, 5, 8, 10, 14, 17]
_COL_NAMES = [
    "geonameid",
    "name",
    "asciiname",
    "latitude",
    "longitude",
    "country_code",
    "admin1_code",
    "population",
    "timezone",
]

_CREATE_STAGING = """
CREATE TEMP TABLE geonames_staging (
    geonameid    INTEGER          NOT NULL,
    name         VARCHAR(200)     NOT NULL,
    asciiname    VARCHAR(200)     NOT NULL,
    latitude     DOUBLE PRECISION NOT NULL,
    longitude    DOUBLE PRECISION NOT NULL,
    country_code CHAR(2)          NOT NULL,
    admin1_code  VARCHAR(20),
    population   BIGINT           NOT NULL,
    timezone     VARCHAR(50)      NOT NULL
) ON COMMIT DROP
"""

_COPY_SQL = (
    "COPY geonames_staging "
    "(geonameid, name, asciiname, latitude, longitude, "
    "country_code, admin1_code, population, timezone) "
    "FROM STDIN"
)

_UPSERT_SQL = """
INSERT INTO geonames_cities
    (geonameid, name, asciiname, latitude, longitude,
     country_code, admin1_code, population, timezone)
SELECT geonameid, name, asciiname, latitude, longitude,
       country_code, admin1_code, population, timezone
FROM geonames_staging
ON CONFLICT (geonameid) DO UPDATE SET
    name         = EXCLUDED.name,
    asciiname    = EXCLUDED.asciiname,
    latitude     = EXCLUDED.latitude,
    longitude    = EXCLUDED.longitude,
    country_code = EXCLUDED.country_code,
    admin1_code  = EXCLUDED.admin1_code,
    population   = EXCLUDED.population,
    timezone     = EXCLUDED.timezone
"""


@retry()
def _download_zip(url: str, dest: str) -> None:
    resp = requests.get(url, timeout=120, stream=True)
    resp.raise_for_status()
    with open(dest, "wb") as fh:
        for chunk in resp.iter_content(chunk_size=1024 * 1024):
            fh.write(chunk)


def _build_copy_buffer(df: pd.DataFrame) -> io.StringIO:
    buf = io.StringIO()
    for row in df.itertuples(index=False):
        admin1 = "\\N" if pd.isna(row.admin1_code) else row.admin1_code
        buf.write(
            "\t".join(
                [
                    str(row.geonameid),
                    row.name,
                    row.asciiname,
                    str(row.latitude),
                    str(row.longitude),
                    row.country_code,
                    admin1,
                    str(row.population),
                    row.timezone,
                ]
            )
            + "\n"
        )
    buf.seek(0)
    return buf


def load_geonames() -> int:
    """Download, unzip, bulk load geonames_cities. Returns row count loaded."""
    configure_logging()
    log = structlog.get_logger()
    log.info("geonames.start", url=_URL)
    start = time.monotonic()

    with tempfile.TemporaryDirectory() as tmpdir:
        zip_path = os.path.join(tmpdir, "cities1000.zip")
        _download_zip(_URL, zip_path)

        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(tmpdir)

        tsv_path = os.path.join(tmpdir, "cities1000.txt")
        df = pd.read_csv(
            tsv_path,
            sep="\t",
            header=None,
            dtype=str,
            keep_default_na=False,
            usecols=_USECOLS,
        )

    df.columns = _COL_NAMES
    df["geonameid"] = df["geonameid"].astype(int)
    df["latitude"] = df["latitude"].astype(float)
    df["longitude"] = df["longitude"].astype(float)
    df["population"] = df["population"].astype(int)
    df["admin1_code"] = df["admin1_code"].replace("", None)

    buf = _build_copy_buffer(df)

    engine = get_engine()
    conn = engine.raw_connection()
    try:
        cur = conn.cursor()
        cur.execute(_CREATE_STAGING)
        cur.copy_expert(_COPY_SQL, buf)
        cur.execute(_UPSERT_SQL)
        row_count = cur.rowcount
        conn.commit()
    finally:
        conn.close()
        engine.dispose()

    elapsed = time.monotonic() - start
    log.info("geonames.done", rows=row_count, elapsed_s=round(elapsed, 2))
    return row_count


if __name__ == "__main__":
    load_geonames()
