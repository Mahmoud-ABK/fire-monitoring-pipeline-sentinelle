from __future__ import annotations

import os
import sys

import pandas as pd
import streamlit as st
from dotenv import load_dotenv
from sqlalchemy import text

load_dotenv()

# Streamlit adds dashboard/ to sys.path, which makes 'import utils' resolve to
# dashboard/utils.py (this file) instead of the project-level utils/ package.
# Remove dashboard/ and put the project root first before importing from utils/.
_DASH = os.path.dirname(os.path.abspath(__file__))
_ROOT = os.path.dirname(_DASH)
while _DASH in sys.path:
    sys.path.remove(_DASH)
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from utils.db import get_engine as _get_engine  # noqa: E402

# ── Color palette ──────────────────────────────────────────────────────────────
COLOR_PRIMARY = "#1A3D63"
COLOR_FIRE    = "#FF4500"
COLOR_DANGER  = "#B22222"
COLOR_AIR     = "#4682B4"
COLOR_TEXT    = "#2F4F4F"
COLOR_BG      = "#FFFFFF"

_REGIONS = [
    "north_africa",
    "southern_europe",
    "sub_saharan_africa",
    "north_america_west",
    "south_america",
    "southeast_asia",
    "australia",
]


# ── DB ─────────────────────────────────────────────────────────────────────────

@st.cache_resource
def get_db_engine():
    return _get_engine()


# ── Formatters ─────────────────────────────────────────────────────────────────

def frp_to_rgba(frp) -> list:
    """Map FRP value to RGBA list for pydeck ScatterplotLayer."""
    if frp is None or pd.isna(frp):
        return [255, 69, 0, 120]
    if frp <= 50:
        return [255, 69, 0, 180]
    elif frp <= 200:
        ratio = (frp - 50) / 150
        r = int(255 + (178 - 255) * ratio)
        g = int(69  + (34  - 69)  * ratio)
        b = int(0   + (34  - 0)   * ratio)
        return [r, g, b, 200]
    else:
        return [178, 34, 34, 220]


def fmt_frp(v) -> str:
    return f"{v:.1f} MW" if v is not None and not pd.isna(v) else "--"


def fmt_pop(v) -> str:
    return f"{int(v):,}" if v is not None and not pd.isna(v) else "--"


def fmt_km(v) -> str:
    return f"{v:.1f} km" if v is not None and not pd.isna(v) else "--"


def fmt_ts(v) -> str:
    if v is None:
        return "--"
    try:
        if pd.isna(v):
            return "--"
    except (TypeError, ValueError):
        pass
    return pd.Timestamp(v).strftime("%Y-%m-%d %H:%M UTC")


# ── Theme ──────────────────────────────────────────────────────────────────────

def inject_css() -> None:
    st.markdown("""
<style>
    [data-testid="stSidebar"] { background-color: #1A3D63; }
    [data-testid="stSidebar"] * { color: #FFFFFF !important; }
    .stButton button {
        background-color: #FF4500; color: white;
        border: none; border-radius: 4px;
    }
    [data-testid="stMetricLabel"] { color: #2F4F4F; }
    [data-testid="stMetricValue"] { color: #1A3D63; font-weight: 700; }
    h1, h2, h3 { color: #1A3D63; }
    thead tr th {
        background-color: #1A3D63 !important;
        color: white !important;
    }
</style>
""", unsafe_allow_html=True)


# ── Sidebar ────────────────────────────────────────────────────────────────────

@st.cache_data(ttl=120)
def _load_last_detection() -> str:
    engine = get_db_engine()
    with engine.connect() as conn:
        row = conn.execute(
            text("SELECT MAX(last_detected_at) AS latest FROM fire_incidents")
        ).fetchone()
    if row and row.latest:
        return pd.Timestamp(row.latest).strftime("%Y-%m-%d %H:%M UTC")
    return "--"


def render_sidebar() -> None:
    with st.sidebar:
        st.markdown(
            "<h2 style='color:white;margin-bottom:2px'>🔥 Sentinelle</h2>",
            unsafe_allow_html=True,
        )
        st.markdown(
            "<p style='color:#aac4e0;font-size:12px;margin-top:0'>"
            "Wildfire Intelligence Platform</p>",
            unsafe_allow_html=True,
        )
        st.divider()

        days = st.slider(
            "Lookback window (days)",
            min_value=1,
            max_value=30,
            value=st.session_state.get("days", 7),
        )
        st.session_state["days"] = days

        regions = st.multiselect(
            "Region filter",
            options=_REGIONS,
            default=st.session_state.get("regions", []),
            placeholder="All regions",
        )
        st.session_state["regions"] = regions

        min_frp = st.slider(
            "Min FRP (MW)",
            min_value=0.0,
            max_value=500.0,
            value=float(st.session_state.get("min_frp", 0.0)),
            step=10.0,
        )
        st.session_state["min_frp"] = min_frp

        st.divider()
        st.markdown(
            f"<p style='color:#aac4e0;font-size:12px;'>Last detection:<br>"
            f"<b style='color:white'>{_load_last_detection()}</b></p>",
            unsafe_allow_html=True,
        )
        st.divider()
        st.markdown(
            "<p style='color:#aac4e0;font-size:10px;'>"
            "Data: NASA FIRMS · Open-Meteo · GeoNames</p>",
            unsafe_allow_html=True,
        )


# ── Shared query ───────────────────────────────────────────────────────────────

@st.cache_data(ttl=1800)
def load_cities_at_risk(incident_id: int) -> pd.DataFrame:
    engine = get_db_engine()
    with engine.connect() as conn:
        result = conn.execute(
            text("""
                SELECT city_name, country_code, admin1_code, population, distance_km
                FROM fire_population_exposure_cities
                WHERE incident_id = :incident_id
                ORDER BY distance_km ASC
                LIMIT 20
            """),
            {"incident_id": incident_id},
        )
        return pd.DataFrame(result.fetchall(), columns=result.keys())
