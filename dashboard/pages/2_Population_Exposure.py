import os
import sys

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import text

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from dashboard.utils import (  # noqa: E402
    COLOR_BG,
    COLOR_DANGER,
    COLOR_FIRE,
    COLOR_PRIMARY,
    COLOR_TEXT,
    fmt_frp,
    fmt_km,
    fmt_pop,
    get_db_engine,
    inject_css,
    load_cities_at_risk,
    render_sidebar,
)

st.set_page_config(page_title="Population Exposure — Sentinelle", page_icon="🔥", layout="wide")
inject_css()
render_sidebar()

days    = st.session_state.get("days", 7)
regions = st.session_state.get("regions", [])

_REGION_PARAM = regions if regions else None


# ── Queries ────────────────────────────────────────────────────────────────────

@st.cache_data(ttl=900)
def load_exposure_summary(days, regions):
    engine = get_db_engine()
    with engine.connect() as conn:
        row = conn.execute(
            text("""
                SELECT
                    COUNT(*)                              AS fires_scored,
                    COALESCE(SUM(total_exposed_population), 0) AS total_exposure,
                    MAX(total_exposed_population)         AS max_single_fire_exposure
                FROM fire_population_exposure fpe
                INNER JOIN fire_incidents fi ON fpe.incident_id = fi.incident_id
                WHERE fi.last_detected_at >= NOW() - (:days * INTERVAL '1 day')
                  AND (:regions IS NULL OR fi.region = ANY(:regions))
            """),
            {"days": days, "regions": regions if regions else None},
        ).fetchone()
    return row


@st.cache_data(ttl=900)
def load_most_at_risk_city(days, regions):
    engine = get_db_engine()
    with engine.connect() as conn:
        row = conn.execute(
            text("""
                SELECT
                    city_name,
                    COUNT(*)         AS fire_count,
                    MAX(population)  AS population
                FROM fire_population_exposure_cities fpec
                INNER JOIN fire_incidents fi ON fpec.incident_id = fi.incident_id
                WHERE fi.last_detected_at >= NOW() - (:days * INTERVAL '1 day')
                  AND (:regions IS NULL OR fi.region = ANY(:regions))
                GROUP BY city_name
                ORDER BY fire_count DESC
                LIMIT 1
            """),
            {"days": days, "regions": regions if regions else None},
        ).fetchone()
    return row


@st.cache_data(ttl=900)
def load_top10_exposure(days, regions):
    engine = get_db_engine()
    with engine.connect() as conn:
        result = conn.execute(
            text("""
                SELECT
                    fi.incident_id,
                    fi.region,
                    fi.first_detected_at::date   AS first_date,
                    fpe.total_exposed_population,
                    fpe.nearest_city_name
                FROM fire_incidents fi
                INNER JOIN fire_population_exposure fpe ON fi.incident_id = fpe.incident_id
                WHERE fi.last_detected_at >= NOW() - (:days * INTERVAL '1 day')
                  AND fpe.total_exposed_population > 0
                  AND (:regions IS NULL OR fi.region = ANY(:regions))
                ORDER BY fpe.total_exposed_population DESC
                LIMIT 10
            """),
            {"days": days, "regions": regions if regions else None},
        )
        return pd.DataFrame(result.fetchall(), columns=result.keys())


@st.cache_data(ttl=900)
def load_exposure_table(days, regions, min_population):
    engine = get_db_engine()
    with engine.connect() as conn:
        result = conn.execute(
            text("""
                SELECT
                    fi.incident_id,
                    fi.region,
                    fi.first_detected_at::date       AS first_date,
                    fi.last_detected_at::date        AS last_date,
                    fi.detection_count,
                    fi.max_frp,
                    fpe.total_exposed_population,
                    fpe.city_count,
                    fpe.nearest_city_name,
                    fpe.nearest_city_distance_km,
                    fpe.radius_km
                FROM fire_incidents fi
                INNER JOIN fire_population_exposure fpe ON fi.incident_id = fpe.incident_id
                WHERE fi.last_detected_at >= NOW() - (:days * INTERVAL '1 day')
                  AND fpe.total_exposed_population >= :min_population
                  AND (:regions IS NULL OR fi.region = ANY(:regions))
                ORDER BY fpe.total_exposed_population DESC
                LIMIT 100
            """),
            {
                "days": days,
                "regions": regions if regions else None,
                "min_population": min_population,
            },
        )
        return pd.DataFrame(result.fetchall(), columns=result.keys())


# ── Page ───────────────────────────────────────────────────────────────────────

st.title("Population Exposure")

# Local filter
min_pop = st.sidebar.slider("Min exposed population", 0, 100_000, 0, 1_000)

# Summary metrics
try:
    summary  = load_exposure_summary(days, _REGION_PARAM)
    top_city = load_most_at_risk_city(days, _REGION_PARAM)
except Exception as e:
    st.error(f"Database error: {e}")
    st.stop()

c1, c2, c3, c4 = st.columns(4)
c1.metric("Fires Scored",         f"{summary.fires_scored:,}")
c2.metric("Total Exposed",        fmt_pop(summary.total_exposure))
c3.metric("Largest Single Fire",  fmt_pop(summary.max_single_fire_exposure))
if top_city:
    c4.metric("Most Exposed City", top_city.city_name, f"{top_city.fire_count} fires nearby")
else:
    c4.metric("Most Exposed City", "—")

# Bar chart — top 10
try:
    top10 = load_top10_exposure(days, _REGION_PARAM)
except Exception as e:
    st.error(f"Database error: {e}")
    st.stop()

if not top10.empty:
    top10["nearest_city_name"] = top10["nearest_city_name"].fillna("Unknown")
    fig = px.bar(
        top10,
        x="total_exposed_population",
        y="nearest_city_name",
        orientation="h",
        color="total_exposed_population",
        color_continuous_scale=[COLOR_FIRE, COLOR_DANGER],
        title="Top 10 Fires by Population Exposure",
        labels={
            "total_exposed_population": "Exposed Population",
            "nearest_city_name": "Nearest City",
        },
    )
    fig.update_layout(
        plot_bgcolor=COLOR_BG,
        paper_bgcolor=COLOR_BG,
        font_color=COLOR_TEXT,
        title_font_color=COLOR_PRIMARY,
        yaxis={"autorange": "reversed"},
        coloraxis_showscale=False,
    )
    st.plotly_chart(fig, use_container_width=True)

# Ranked table
st.subheader("Ranked Incidents")

try:
    table_df = load_exposure_table(days, _REGION_PARAM, min_pop)
except Exception as e:
    st.error(f"Database error: {e}")
    st.stop()

if table_df.empty:
    st.info("No fire incidents detected for the selected filters.")
    st.stop()

display_df = table_df.copy()
display_df["max_frp"]                  = display_df["max_frp"].apply(fmt_frp)
display_df["total_exposed_population"] = display_df["total_exposed_population"].apply(fmt_pop)
display_df["nearest_city_distance_km"] = display_df["nearest_city_distance_km"].apply(fmt_km)

selection = st.dataframe(
    display_df,
    use_container_width=True,
    hide_index=True,
    on_select="rerun",
    selection_mode="single-row",
)

selected_rows = selection.selection.get("rows", [])
if selected_rows:
    selected_incident_id = int(table_df.iloc[selected_rows[0]]["incident_id"])
    st.subheader(f"Cities at Risk — Incident #{selected_incident_id}")
    try:
        cdf = load_cities_at_risk(selected_incident_id)
    except Exception as e:
        st.error(f"Database error: {e}")
        cdf = pd.DataFrame()

    if cdf.empty:
        st.info("No cities within 50 km of this incident.")
    else:
        city_display = cdf.copy()
        city_display["population"]  = city_display["population"].apply(fmt_pop)
        city_display["distance_km"] = city_display["distance_km"].apply(fmt_km)
        st.dataframe(city_display, use_container_width=True, hide_index=True)
