from datetime import UTC, datetime

import pytest

from transformations.t6_stream import deduplicate_detections, update_incident_centroid

_DT1 = "2024-07-15T02:00:00+00:00"
_DT2 = "2024-07-16T04:00:00+00:00"


def _detection(**overrides):
    base = {
        "latitude":    36.7,
        "longitude":   -119.7,
        "acq_datetime": _DT1,
        "frp":         12.5,
        "id":          1,
    }
    base.update(overrides)
    return base


def _incident(**overrides):
    base = {
        "incident_id":     42,
        "centroid_lat":    36.7,
        "centroid_lon":    -119.7,
        "detection_count": 2,
        "max_frp":         10.0,
        "last_detected_at": datetime(2024, 7, 15, 2, 0, tzinfo=UTC),
        "source_detection_ids": [1, 2],
    }
    base.update(overrides)
    return base


# ── deduplicate_detections ─────────────────────────────────────────────────────

def test_dedup_new_messages_pass_through():
    msgs = [_detection(id=1), _detection(latitude=37.0, id=2)]
    result, updated_seen = deduplicate_detections(msgs, set())
    assert len(result) == 2
    assert len(updated_seen) == 2


def test_dedup_removes_already_seen():
    key = (36.7, -119.7, _DT1)
    msgs = [_detection(id=1)]
    result, updated_seen = deduplicate_detections(msgs, {key})
    assert result == []
    assert key in updated_seen


def test_dedup_within_batch():
    msgs = [_detection(id=1), _detection(id=2)]  # same lat/lon/acq_datetime
    result, updated_seen = deduplicate_detections(msgs, set())
    assert len(result) == 1
    assert len(updated_seen) == 1


def test_dedup_empty_input():
    result, updated_seen = deduplicate_detections([], {("a", "b", "c")})
    assert result == []
    assert ("a", "b", "c") in updated_seen


# ── update_incident_centroid ───────────────────────────────────────────────────

def test_centroid_update_formula():
    inc = _incident(centroid_lat=36.0, centroid_lon=-119.0, detection_count=2)
    det = _detection(latitude=37.0, longitude=-118.0, acq_datetime=_DT1, id=3)
    updated = update_incident_centroid(inc, det)

    expected_lat = (36.0 * 2 + 37.0) / 3
    expected_lon = (-119.0 * 2 + -118.0) / 3
    assert updated["centroid_lat"] == pytest.approx(expected_lat, abs=1e-9)
    assert updated["centroid_lon"] == pytest.approx(expected_lon, abs=1e-9)
    assert updated["detection_count"] == 3
    assert inc["detection_count"] == 2  # original not mutated


def test_centroid_update_max_frp():
    inc = _incident(max_frp=10.0)

    # new frp higher → should update
    updated_high = update_incident_centroid(inc, _detection(frp=20.0))
    assert updated_high["max_frp"] == pytest.approx(20.0)

    # new frp lower → should keep old
    updated_low = update_incident_centroid(inc, _detection(frp=5.0))
    assert updated_low["max_frp"] == pytest.approx(10.0)

    # new frp None → max_frp unchanged
    updated_none = update_incident_centroid(inc, _detection(frp=None))
    assert updated_none["max_frp"] == pytest.approx(10.0)
