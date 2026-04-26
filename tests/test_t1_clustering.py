from datetime import UTC, date, datetime

import pandas as pd
import pytest

from transformations.t1_clustering import cluster_detections, filter_detections

_DT = datetime(2024, 7, 15, 2, 0, tzinfo=UTC)


def _row(**overrides):
    base = {
        "type": None,
        "confidence": "n",
        "latitude": 36.7,
        "longitude": -119.7,
        "acq_date": "2024-07-15",
        "acq_datetime": _DT,
        "frp": 12.5,
        "id": 1,
        "bright_ti4": 350.0,
        "dataset_id": "VIIRS_NRT",
        "region": "CA",
    }
    base.update(overrides)
    return base


def _df(*rows):
    return pd.DataFrame(rows)


def test_confidence_filter():
    df = _df(
        _row(confidence="l", id=1),
        _row(confidence="n", id=2),
    )
    result = filter_detections(df)
    assert len(result) == 1
    assert result.iloc[0]["confidence"] == "n"


def test_type_filter():
    df = _df(
        _row(type=0, id=1),
        _row(type=1, id=2),
        _row(type=2, id=3),
        _row(type=3, id=4),
    )
    result = filter_detections(df)
    assert len(result) == 1
    assert result.iloc[0]["type"] == 0


def test_type_null_passes():
    df = _df(_row(type=None))
    result = filter_detections(df)
    assert len(result) == 1


def test_mixed_filter():
    df = _df(
        _row(type=0, confidence="n", id=1),
        _row(type=0, confidence="l", id=2),
        _row(type=1, confidence="n", id=3),
    )
    result = filter_detections(df)
    assert len(result) == 1
    assert result.iloc[0]["type"] == 0
    assert result.iloc[0]["confidence"] == "n"


def test_clustering_basic():
    df = pd.DataFrame(
        [
            _row(
                latitude=36.71,
                longitude=-119.71,
                acq_date="2024-07-15",
                acq_datetime=datetime(2024, 7, 15, 2, tzinfo=UTC),
                frp=12.5,
                id=1,
            ),
            _row(
                latitude=36.72,
                longitude=-119.72,
                acq_date="2024-07-16",
                acq_datetime=datetime(2024, 7, 16, 2, tzinfo=UTC),
                frp=15.0,
                confidence="h",
                id=2,
            ),
            _row(
                latitude=36.73,
                longitude=-119.70,
                acq_date="2024-07-17",
                acq_datetime=datetime(2024, 7, 17, 2, tzinfo=UTC),
                frp=10.0,
                id=3,
            ),
        ]
    )

    filtered = filter_detections(df)
    result = cluster_detections(filtered)

    assert len(result) == 1
    row = result.iloc[0]
    assert row["detection_count"] == 3
    assert row["mean_frp"] == pytest.approx((12.5 + 15.0 + 10.0) / 3, abs=0.01)
    assert row["max_frp"] == pytest.approx(15.0, abs=0.01)
    assert row["week_bucket"] == date(2024, 7, 15)


def test_clustering_separate():
    df = pd.DataFrame(
        [
            _row(
                latitude=36.5,
                longitude=-119.5,
                id=1,
                acq_datetime=datetime(2024, 7, 15, 2, tzinfo=UTC),
            ),
            _row(
                latitude=37.0,
                longitude=-119.5,
                id=2,
                acq_datetime=datetime(2024, 7, 15, 3, tzinfo=UTC),
            ),
        ]
    )
    filtered = filter_detections(df)
    result = cluster_detections(filtered)
    assert len(result) == 2


def test_clustering_temporal_split():
    df = pd.DataFrame(
        [
            _row(
                latitude=36.71,
                longitude=-119.71,
                acq_date="2024-07-15",
                acq_datetime=datetime(2024, 7, 15, 2, tzinfo=UTC),
                id=1,
            ),
            _row(
                latitude=36.72,
                longitude=-119.72,
                acq_date="2024-07-25",
                acq_datetime=datetime(2024, 7, 25, 2, tzinfo=UTC),
                id=2,
            ),
        ]
    )
    filtered = filter_detections(df)
    result = cluster_detections(filtered)
    assert len(result) == 2


def test_empty_input():
    cols = [
        "type",
        "confidence",
        "latitude",
        "longitude",
        "acq_date",
        "acq_datetime",
        "frp",
        "id",
        "bright_ti4",
        "dataset_id",
        "region",
    ]
    df = pd.DataFrame(columns=cols)

    filtered = filter_detections(df)
    assert filtered.empty

    result = cluster_detections(filtered)
    assert result.empty
