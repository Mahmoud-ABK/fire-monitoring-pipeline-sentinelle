import pandas as pd

# ── Check functions ────────────────────────────────────────────────────────────


def check_coordinate_range(df: pd.DataFrame) -> pd.DataFrame:
    """Returns rows that violate coordinate bounds."""
    return df[
        (df["latitude"] < -90)
        | (df["latitude"] > 90)
        | (df["longitude"] < -180)
        | (df["longitude"] > 180)
    ]


def check_frp_non_negative(df: pd.DataFrame) -> pd.DataFrame:
    """Returns rows with negative FRP."""
    return df[df["frp"].notna() & (df["frp"] < 0)]


def check_viirs_confidence(df: pd.DataFrame) -> pd.DataFrame:
    """Returns VIIRS rows with unexpected confidence encoding."""
    viirs = df[df["instrument"] == "VIIRS"]
    return viirs[~viirs["confidence"].isin(["l", "n", "h"]) & viirs["confidence"].notna()]


def check_temperature_ordering(df: pd.DataFrame) -> pd.DataFrame:
    """Returns rows where max temp < min temp."""
    both_present = df["temperature_2m_max"].notna() & df["temperature_2m_min"].notna()
    return df[both_present & (df["temperature_2m_max"] < df["temperature_2m_min"])]


def check_snapped_delta(df: pd.DataFrame) -> pd.DataFrame:
    """Returns rows where snapped coordinates deviate > 0.5 degrees from requested."""
    return df[
        (abs(df["snapped_lat"] - df["requested_lat"]) > 0.5)
        | (abs(df["snapped_lon"] - df["requested_lon"]) > 0.5)
    ]


def check_exposure_non_negative(df: pd.DataFrame) -> pd.DataFrame:
    """Returns rows with negative exposure totals."""
    return df[(df["total_exposed_population"] < 0) | (df["city_count"] < 0)]


def check_nearest_city_consistency(df: pd.DataFrame) -> pd.DataFrame:
    """Returns rows where nearest_city_name nullability conflicts with city_count."""
    return df[
        ((df["city_count"] > 0) & df["nearest_city_name"].isna())
        | ((df["city_count"] == 0) & df["nearest_city_name"].notna())
    ]


# ── Existing placeholder tests ─────────────────────────────────────────────────


def test_null_coordinates_detected():
    df = pd.DataFrame(
        {
            "incident_id": [1],
            "centroid_lat": [None],
            "centroid_lon": [-119.7],
        }
    )
    violations = df["centroid_lat"].isna()
    assert violations.sum() == 1


def test_frp_positive_check():
    df = pd.DataFrame(
        {
            "incident_id": [1, 2, 3],
            "max_frp": [12.5, -1.0, 0.0],
        }
    )
    violations = df["max_frp"] <= 0
    assert violations.sum() == 2


def test_exposure_non_negative_check():
    df = pd.DataFrame(
        {
            "incident_id": [1, 2],
            "total_exposed_population": [60_000, -1],
        }
    )
    violations = df["total_exposed_population"] < 0
    assert violations.sum() == 1


# ── New check-function tests ───────────────────────────────────────────────────


def test_dq_coordinate_range():
    df = pd.DataFrame(
        {
            "latitude": [36.7, 91.0, 36.7],
            "longitude": [-119.7, -119.7, 181.0],
        }
    )
    violations = check_coordinate_range(df)
    assert len(violations) == 2
    assert set(violations.index) == {1, 2}


def test_dq_frp_non_negative():
    df = pd.DataFrame(
        {
            "frp": [12.5, None, -1.0],
        }
    )
    violations = check_frp_non_negative(df)
    assert len(violations) == 1
    assert violations.index[0] == 2


def test_dq_confidence_encoding():
    df = pd.DataFrame(
        {
            "instrument": ["VIIRS", "VIIRS", "VIIRS"],
            "confidence": ["n", "50", None],
        }
    )
    violations = check_viirs_confidence(df)
    assert len(violations) == 1
    assert violations.index[0] == 1


def test_dq_temperature_ordering():
    df = pd.DataFrame(
        {
            "temperature_2m_max": [42.1, 20.0, None],
            "temperature_2m_min": [22.3, 25.0, 22.3],
        }
    )
    violations = check_temperature_ordering(df)
    assert len(violations) == 1
    assert violations.index[0] == 1


def test_dq_snapped_coordinate_delta():
    df = pd.DataFrame(
        {
            "requested_lat": [36.7, 36.7],
            "snapped_lat": [36.66, 37.5],
            "requested_lon": [-119.7, -119.7],
            "snapped_lon": [-119.72, -119.72],
        }
    )
    violations = check_snapped_delta(df)
    assert len(violations) == 1
    assert violations.index[0] == 1


def test_dq_exposure_non_negative():
    df = pd.DataFrame(
        {
            "total_exposed_population": [60_000, -1, 0],
            "city_count": [3, 0, -1],
        }
    )
    violations = check_exposure_non_negative(df)
    assert len(violations) == 2
    assert set(violations.index) == {1, 2}


def test_dq_nearest_city_null_consistency():
    df = pd.DataFrame(
        {
            "city_count": [3, 0, 3, 0],
            "nearest_city_name": ["Fresno", None, None, "Fresno"],
        }
    )
    violations = check_nearest_city_consistency(df)
    assert len(violations) == 2
    assert set(violations.index) == {2, 3}


# ── Cross-table consistency (synthetic joined fixtures) ────────────────────────


def test_dq_enriched_incident_has_weather_row():
    incidents = pd.DataFrame(
        {
            "incident_id": [1, 2, 3],
            "weather_enriched": [True, True, False],
        }
    )
    weather = pd.DataFrame({"incident_id": [1]})

    enriched_ids = set(incidents[incidents["weather_enriched"]]["incident_id"])
    weather_ids = set(weather["incident_id"])
    missing = enriched_ids - weather_ids

    assert len(missing) == 1
    assert 2 in missing


def test_dq_population_sum_consistency():
    exposure = pd.DataFrame(
        {
            "incident_id": [1, 2],
            "total_exposed_population": [60_000, 10_000],
        }
    )
    cities = pd.DataFrame(
        {
            "incident_id": [1, 1, 2],
            "population": [50_000, 10_000, 99_999],
        }
    )

    actual_sums = (
        cities.groupby("incident_id")["population"]
        .sum()
        .reset_index()
        .rename(columns={"population": "actual_sum"})
    )
    merged = exposure.merge(actual_sums, on="incident_id")
    violations = merged[merged["total_exposed_population"] != merged["actual_sum"]]

    assert len(violations) == 1
    assert violations.iloc[0]["incident_id"] == 2
