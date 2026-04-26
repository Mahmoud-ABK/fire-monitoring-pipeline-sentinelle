from datetime import UTC, datetime

import pandas as pd
import structlog
from sqlalchemy import text

from utils.db import get_engine
from utils.logging_config import configure_logging

_CITIES_SQL = text("""
    SELECT
        geonameid, name, country_code, admin1_code, population,
        earth_distance(
            ll_to_earth(:lat, :lon),
            ll_to_earth(latitude, longitude)
        ) / 1000.0 AS distance_km
    FROM geonames_cities
    WHERE earth_box(ll_to_earth(:lat, :lon), :radius_m) @>
          ll_to_earth(latitude, longitude)
      AND earth_distance(
            ll_to_earth(:lat, :lon),
            ll_to_earth(latitude, longitude)
          ) <= :radius_m
    ORDER BY distance_km ASC
""")

_INSERT_EXPOSURE_SQL = text("""
    INSERT INTO fire_population_exposure (
        incident_id, radius_km,
        total_exposed_population, city_count,
        nearest_city_name, nearest_city_distance_km, nearest_city_population
    ) VALUES (
        :incident_id, :radius_km,
        :total_exposed_population, :city_count,
        :nearest_city_name, :nearest_city_distance_km, :nearest_city_population
    )
    ON CONFLICT (incident_id) DO UPDATE SET
        radius_km                  = EXCLUDED.radius_km,
        total_exposed_population   = EXCLUDED.total_exposed_population,
        city_count                 = EXCLUDED.city_count,
        nearest_city_name          = EXCLUDED.nearest_city_name,
        nearest_city_distance_km   = EXCLUDED.nearest_city_distance_km,
        nearest_city_population    = EXCLUDED.nearest_city_population,
        computed_at                = NOW()
""")

_INSERT_CITY_SQL = text("""
    INSERT INTO fire_population_exposure_cities (
        incident_id, geonameid, city_name,
        country_code, admin1_code, population, distance_km
    ) VALUES (
        :incident_id, :geonameid, :city_name,
        :country_code, :admin1_code, :population, :distance_km
    )
""")


def score_population_exposure(
    incident: dict,
    cities: pd.DataFrame,
    radius_m: int = 50_000,
) -> dict:
    """Pure function. No DB calls. Returns exposure summary dict."""
    radius_km = radius_m / 1000.0
    nearby = cities[cities["distance_km"] <= radius_km]

    if nearby.empty:
        return {
            "total_exposed_population": 0,
            "city_count": 0,
            "nearest_city_name": None,
            "nearest_city_distance_km": None,
            "nearest_city_population": None,
            "cities": [],
        }

    nearest = nearby.iloc[0]

    city_list = [
        {
            "geonameid": int(row["geonameid"]),
            "city_name": row["name"],
            "country_code": row["country_code"],
            "admin1_code": row["admin1_code"],
            "population": int(row["population"]),
            "distance_km": float(row["distance_km"]),
        }
        for _, row in nearby.iterrows()
    ]

    return {
        "total_exposed_population": int(nearby["population"].sum()),
        "city_count": len(nearby),
        "nearest_city_name": str(nearest["name"]),
        "nearest_city_distance_km": float(nearest["distance_km"]),
        "nearest_city_population": int(nearest["population"]),
        "cities": city_list,
    }


def run_t3_population() -> int:
    """Entry point. Returns count of incidents scored."""
    configure_logging()
    log = structlog.get_logger()
    engine = get_engine()

    start = datetime.now(tz=UTC)
    log.info("t3_population.start")

    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT * FROM fire_incidents WHERE exposure_scored = FALSE")
        ).fetchall()
        incidents = [dict(row._mapping) for row in rows]

    log.info("t3_population.count_to_process", count=len(incidents))

    if not incidents:
        return 0

    radius_m = 50_000
    count = 0

    for incident in incidents:
        incident_id = incident["incident_id"]
        lat = float(incident["centroid_lat"])
        lon = float(incident["centroid_lon"])

        with engine.connect() as conn:
            result = conn.execute(
                _CITIES_SQL,
                {"lat": lat, "lon": lon, "radius_m": radius_m},
            )
            cities_df = pd.DataFrame(result.fetchall(), columns=result.keys())

        exposure = score_population_exposure(incident, cities_df, radius_m)

        with engine.begin() as conn:
            conn.execute(
                _INSERT_EXPOSURE_SQL,
                {
                    "incident_id": incident_id,
                    "radius_km": radius_m / 1000.0,
                    "total_exposed_population": exposure["total_exposed_population"],
                    "city_count": exposure["city_count"],
                    "nearest_city_name": exposure["nearest_city_name"],
                    "nearest_city_distance_km": exposure["nearest_city_distance_km"],
                    "nearest_city_population": exposure["nearest_city_population"],
                },
            )

            conn.execute(
                text("DELETE FROM fire_population_exposure_cities WHERE incident_id = :id"),
                {"id": incident_id},
            )

            for city in exposure["cities"]:
                conn.execute(
                    _INSERT_CITY_SQL,
                    {
                        "incident_id": incident_id,
                        "geonameid": city["geonameid"],
                        "city_name": city["city_name"],
                        "country_code": city["country_code"],
                        "admin1_code": city["admin1_code"],
                        "population": city["population"],
                        "distance_km": city["distance_km"],
                    },
                )

            conn.execute(
                text("UPDATE fire_incidents SET exposure_scored = TRUE WHERE incident_id = :id"),
                {"id": incident_id},
            )

        count += 1

    duration = (datetime.now(tz=UTC) - start).total_seconds()
    log.info("t3_population.done", count=count, duration_s=round(duration, 2))

    return count
