import os
import sys

import pandas as pd
import pydeck as pdk
import streamlit as st
from sqlalchemy import text

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from dashboard.utils import (  # noqa: E402
    fmt_ts,
    frp_to_rgba,
    get_db_engine,
    inject_css,
    load_cities_at_risk,
    render_sidebar,
)

st.set_page_config(page_title="Fire Map — Sentinelle", page_icon="🔥", layout="wide")
inject_css()
render_sidebar()

days    = st.session_state.get("days", 7)
regions = st.session_state.get("regions", [])
min_frp = st.session_state.get("min_frp", 0.0)

_REGION_PARAM = regions if regions else None


# ── Queries ────────────────────────────────────────────────────────────────────

@st.cache_data(ttl=300)
def load_summary_metrics(days, regions, min_frp):
    engine = get_db_engine()
    with engine.connect() as conn:
        row = conn.execute(
            text("""
                SELECT
                    COUNT(DISTINCT fi.incident_id)                              AS active_fires,
                    ROUND(COALESCE(SUM(fi.max_frp), 0)::numeric, 0)            AS total_frp_mw,
                    COUNT(DISTINCT fpe.incident_id)
                        FILTER (WHERE fpe.total_exposed_population > 0)        AS fires_near_population
                FROM fire_incidents fi
                LEFT JOIN fire_population_exposure fpe ON fi.incident_id = fpe.incident_id
                WHERE fi.last_detected_at >= NOW() - (:days * INTERVAL '1 day')
                  AND (:regions IS NULL OR fi.region = ANY(:regions))
            """),
            {"days": days, "regions": regions if regions else None},
        ).fetchone()
    return row


@st.cache_data(ttl=300)
def load_fire_map_data(days, regions, min_frp):
    engine = get_db_engine()
    with engine.connect() as conn:
        result = conn.execute(
            text("""
                SELECT
                    fi.incident_id,
                    fi.centroid_lat,
                    fi.centroid_lon,
                    fi.first_detected_at,
                    fi.last_detected_at,
                    fi.detection_count,
                    fi.mean_frp,
                    fi.max_frp,
                    fi.region,
                    fpe.total_exposed_population,
                    fpe.nearest_city_name,
                    fpe.nearest_city_distance_km
                FROM fire_incidents fi
                LEFT JOIN fire_population_exposure fpe ON fi.incident_id = fpe.incident_id
                WHERE fi.last_detected_at >= NOW() - (:days * INTERVAL '1 day')
                  AND (:regions IS NULL OR fi.region = ANY(:regions))
                  AND (fi.max_frp >= :min_frp OR fi.max_frp IS NULL)
                ORDER BY fi.max_frp DESC NULLS LAST
            """),
            {"days": days, "regions": regions if regions else None, "min_frp": min_frp},
        )
        return pd.DataFrame(result.fetchall(), columns=result.keys())


@st.cache_data(ttl=1800)
def load_fire_weather(incident_id):
    engine = get_db_engine()
    with engine.connect() as conn:
        result = conn.execute(
            text("""
                SELECT
                    fiw.weather_date,
                    fiw.temperature_2m_max,
                    fiw.temperature_2m_min,
                    fiw.precipitation_sum,
                    fiw.wind_speed_10m_max,
                    fiw.wind_direction_10m_dominant,
                    fiw.wind_gusts_10m_max,
                    fiw.snapped_lat,
                    fiw.snapped_lon,
                    fiw.elevation
                FROM fire_incidents_weather fiw
                WHERE fiw.incident_id = :incident_id
            """),
            {"incident_id": incident_id},
        )
        return pd.DataFrame(result.fetchall(), columns=result.keys())


@st.cache_data(ttl=120)
def get_latest_update():
    engine = get_db_engine()
    with engine.connect() as conn:
        row = conn.execute(
            text("""
                SELECT MAX(updated_at) AS latest_update
                FROM fire_incidents
                WHERE last_detected_at >= NOW() - INTERVAL '1 day'
            """)
        ).fetchone()
    return fmt_ts(row.latest_update) if row and row.latest_update else "--"


# ── Page ───────────────────────────────────────────────────────────────────────

st.title("Fire Map")

try:
    metrics = load_summary_metrics(days, _REGION_PARAM, min_frp)
    c1, c2, c3 = st.columns(3)
    c1.metric("Active Incidents",  f"{metrics.active_fires:,}")
    c2.metric("Total FRP",         f"{int(metrics.total_frp_mw):,} MW")
    c3.metric("Near Population",   f"{metrics.fires_near_population:,}")
except Exception as e:
    st.error(f"Database error: {e}")
    st.stop()

try:
    df = load_fire_map_data(days, _REGION_PARAM, min_frp)
except Exception as e:
    st.error(f"Database error: {e}")
    st.stop()

if df.empty:
    st.info("No fire incidents detected for the selected filters.")
    st.stop()

df["color"]  = df["max_frp"].apply(frp_to_rgba)
df["radius"] = (df["detection_count"].fillna(1) * 5000).clip(lower=8000, upper=80000)
df["nearest_city_name"] = df["nearest_city_name"].fillna("—")
df["total_exposed_population"] = df["total_exposed_population"].fillna(0).astype(int)
df["last_detected_at"] = df["last_detected_at"].apply(fmt_ts)

layer = pdk.Layer(
    "ScatterplotLayer",
    data=df,
    get_position=["centroid_lon", "centroid_lat"],
    get_color="color",
    get_radius="radius",
    pickable=True,
    opacity=0.8,
    stroked=True,
    get_line_color=[26, 61, 99],
    line_width_min_pixels=1,
)

tooltip = {
    "html": """
        <div style='background:#1A3D63;color:white;padding:10px;
                    border-radius:6px;font-family:monospace;'>
            <b style='color:#FF4500;font-size:14px;'>{nearest_city_name}</b><br/>
            <b>Region:</b> {region}<br/>
            <b>FRP:</b> {max_frp} MW<br/>
            <b>Detections:</b> {detection_count}<br/>
            <b>Exposed:</b> {total_exposed_population}<br/>
            <b>Last seen:</b> {last_detected_at}
        </div>
    """,
}

st.pydeck_chart(pdk.Deck(
    layers=[layer],
    initial_view_state=pdk.ViewState(
        latitude=df["centroid_lat"].mean(),
        longitude=df["centroid_lon"].mean(),
        zoom=2,
        pitch=0,
    ),
    tooltip=tooltip,
    map_style="https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
))

# ── Incident detail ────────────────────────────────────────────────────────────

st.subheader("Incident Detail")

options = [
    f"#{row['incident_id']} — {row['region']} — {row['nearest_city_name']}"
    for _, row in df.iterrows()
]
selected_label = st.selectbox("Select incident", options=options, index=0)
selected_idx   = options.index(selected_label)
incident_id    = int(df.iloc[selected_idx]["incident_id"])
incident_row   = df.iloc[selected_idx]

col_a, col_b = st.columns(2)
with col_a:
    st.markdown("**Weather**")
    try:
        wdf = load_fire_weather(incident_id)
    except Exception as e:
        st.error(f"Database error: {e}")
        wdf = pd.DataFrame()

    if wdf.empty:
        st.info("Weather data pending for this incident.")
    else:
        w = wdf.iloc[0]
        w1, w2 = st.columns(2)
        w1.metric("Max Temp",      f"{w['temperature_2m_max']:.1f} °C")
        w1.metric("Min Temp",      f"{w['temperature_2m_min']:.1f} °C")
        w1.metric("Precipitation", f"{w['precipitation_sum']:.1f} mm")
        w2.metric("Wind Speed",    f"{w['wind_speed_10m_max']:.1f} km/h")
        w2.metric("Wind Gusts",    f"{w['wind_gusts_10m_max']:.1f} km/h")
        w2.metric("Wind Dir",      f"{int(w['wind_direction_10m_dominant'])}°")
        if w["elevation"] is not None:
            st.caption(f"ERA5 grid point: {w['snapped_lat']:.3f}, {w['snapped_lon']:.3f} · elevation {w['elevation']:.0f} m")

with col_b:
    st.markdown("**Cities at Risk (≤ 50 km)**")
    try:
        cdf = load_cities_at_risk(incident_id)
    except Exception as e:
        st.error(f"Database error: {e}")
        cdf = pd.DataFrame()

    if cdf.empty:
        st.info("No cities within 50 km of this incident.")
    else:
        display = cdf.copy()
        display["population"] = display["population"].apply(lambda v: f"{int(v):,}")
        display["distance_km"] = display["distance_km"].apply(lambda v: f"{v:.1f} km")
        st.dataframe(display, use_container_width=True, hide_index=True)

# ── Footer ─────────────────────────────────────────────────────────────────────

st.divider()
fc1, fc2 = st.columns([4, 1])
fc1.caption(f"Last map update: {get_latest_update()}")
if fc2.button("Refresh"):
    st.cache_data.clear()
    st.rerun()
