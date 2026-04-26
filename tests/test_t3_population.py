import pandas as pd
import pytest

from transformations.t3_population import score_population_exposure

_INCIDENT = {"incident_id": 1, "centroid_lat": 36.7, "centroid_lon": -119.7}

_CITIES_BASE = pd.DataFrame(
    {
        "geonameid": [1001, 1002, 1003],
        "name": ["CityA", "CityB", "CityC"],
        "latitude": [36.7, 36.9, 37.5],
        "longitude": [-119.7, -119.7, -119.7],
        "population": [50_000, 10_000, 200_000],
        "country_code": ["US", "US", "US"],
        "admin1_code": ["CA", "CA", "CA"],
        "distance_km": [0.0, 22.0, 89.0],
    }
)


def test_population_scoring_basic():
    result = score_population_exposure(_INCIDENT, _CITIES_BASE)

    assert result["total_exposed_population"] == 60_000
    assert result["city_count"] == 2
    assert result["nearest_city_name"] == "CityA"
    assert result["nearest_city_distance_km"] == pytest.approx(0.0, abs=0.01)

    exposed_ids = {c["geonameid"] for c in result["cities"]}
    assert 1003 not in exposed_ids


def test_zero_population_city_included():
    cities = pd.concat(
        [
            _CITIES_BASE,
            pd.DataFrame(
                {
                    "geonameid": [1004],
                    "name": ["CityD"],
                    "latitude": [36.72],
                    "longitude": [-119.7],
                    "population": [0],
                    "country_code": ["US"],
                    "admin1_code": ["CA"],
                    "distance_km": [5.0],
                }
            ),
        ],
        ignore_index=True,
    )

    result = score_population_exposure(_INCIDENT, cities)

    assert result["total_exposed_population"] == 60_000
    assert result["city_count"] == 3


def test_no_cities_within_radius():
    cities = pd.DataFrame(
        {
            "geonameid": [2001, 2002],
            "name": ["FarA", "FarB"],
            "latitude": [40.0, 41.0],
            "longitude": [-120.0, -121.0],
            "population": [100_000, 200_000],
            "country_code": ["US", "US"],
            "admin1_code": ["CA", "CA"],
            "distance_km": [80.0, 120.0],
        }
    )
    result = score_population_exposure(_INCIDENT, cities)

    assert result["total_exposed_population"] == 0
    assert result["city_count"] == 0
    assert result["nearest_city_name"] is None
    assert result["cities"] == []


def test_empty_cities_dataframe():
    cols = [
        "geonameid",
        "name",
        "latitude",
        "longitude",
        "population",
        "country_code",
        "admin1_code",
        "distance_km",
    ]
    result = score_population_exposure(_INCIDENT, pd.DataFrame(columns=cols))

    assert result["total_exposed_population"] == 0
    assert result["city_count"] == 0
    assert result["nearest_city_name"] is None
    assert result["cities"] == []
