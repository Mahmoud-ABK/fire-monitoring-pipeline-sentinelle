import os
import sys
from datetime import UTC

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
    fmt_ts,
    get_db_engine,
    inject_css,
    render_sidebar,
)

st.set_page_config(page_title="Fire Trends — Sentinelle", page_icon="🔥", layout="wide")
inject_css()
render_sidebar()

days    = st.session_state.get("days", 7)
regions = st.session_state.get("regions", [])

_REGION_PARAM = regions if regions else None


# ── Queries ────────────────────────────────────────────────────────────────────

@st.cache_data(ttl=120)
def load_freshness():
    engine = get_db_engine()
    result = {}
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT MAX(ingested_at) AS ts
            FROM raw_fire_detections
            WHERE dataset_id LIKE '%NRT%'
        """)).fetchone()
        result["last_batch_ingest"] = row.ts if row else None

        row = conn.execute(text("""
            SELECT MAX(updated_at) AS ts FROM fire_incidents
        """)).fetchone()
        result["last_cluster_update"] = row.ts if row else None

        row = conn.execute(text("""
            SELECT MAX(ingested_at) AS ts
            FROM raw_fire_detections
            WHERE ingested_at >= NOW() - INTERVAL '2 hours'
        """)).fetchone()
        result["last_stream_ingest"] = row.ts if row else None

    return result


@st.cache_data(ttl=3600)
def load_trends(days, regions):
    engine = get_db_engine()
    with engine.connect() as conn:
        result = conn.execute(
            text("""
                SELECT
                    DATE(first_detected_at AT TIME ZONE 'UTC') AS detection_date,
                    COUNT(*)                                    AS incident_count,
                    COALESCE(SUM(max_frp), 0)                  AS total_frp_mw,
                    AVG(max_frp)                               AS avg_frp_mw
                FROM fire_incidents
                WHERE first_detected_at >= NOW() - (:days * INTERVAL '1 day')
                  AND (:regions IS NULL OR region = ANY(:regions))
                GROUP BY detection_date
                ORDER BY detection_date ASC
            """),
            {"days": days, "regions": regions if regions else None},
        )
        return pd.DataFrame(result.fetchall(), columns=result.keys())


@st.cache_data(ttl=3600)
def load_raw_detections_trend(days, regions):
    engine = get_db_engine()
    with engine.connect() as conn:
        result = conn.execute(
            text("""
                SELECT
                    acq_date                        AS detection_date,
                    COUNT(*)                        AS detection_count,
                    COALESCE(SUM(frp), 0)           AS total_frp_mw
                FROM raw_fire_detections
                WHERE acq_date >= CURRENT_DATE - :days
                  AND (confidence IS NULL OR confidence != 'l')
                  AND (type IS NULL OR type = 0)
                  AND (:regions IS NULL OR region = ANY(:regions))
                GROUP BY acq_date
                ORDER BY acq_date ASC
            """),
            {"days": days, "regions": regions if regions else None},
        )
        return pd.DataFrame(result.fetchall(), columns=result.keys())


@st.cache_data(ttl=3600)
def load_regional_breakdown(days, regions):
    engine = get_db_engine()
    with engine.connect() as conn:
        result = conn.execute(
            text("""
                SELECT
                    DATE(first_detected_at AT TIME ZONE 'UTC') AS detection_date,
                    region,
                    COUNT(*)                                    AS incident_count
                FROM fire_incidents
                WHERE first_detected_at >= NOW() - (:days * INTERVAL '1 day')
                  AND region IS NOT NULL
                  AND (:regions IS NULL OR region = ANY(:regions))
                GROUP BY detection_date, region
                ORDER BY detection_date ASC, incident_count DESC
            """),
            {"days": days, "regions": regions if regions else None},
        )
        return pd.DataFrame(result.fetchall(), columns=result.keys())


# ── Page ───────────────────────────────────────────────────────────────────────

st.title("Fire Trends")

# Data freshness indicator
try:
    freshness = load_freshness()
except Exception as e:
    st.error(f"Database error: {e}")
    st.stop()

last_batch = freshness["last_batch_ingest"]
if last_batch:
    age_hours = (pd.Timestamp.now(tz=UTC) - pd.Timestamp(last_batch)).total_seconds() / 3600
    if age_hours > 26:
        st.warning(f"Batch pipeline has not run in over 26 hours. Last ingest: {fmt_ts(last_batch)}")
    else:
        st.success(f"Pipeline healthy — last batch ingest {fmt_ts(last_batch)}")
else:
    st.warning("No batch ingestion data found.")

with st.expander("Pipeline timestamps"):
    st.caption(f"Last batch ingest:    {fmt_ts(freshness['last_batch_ingest'])}")
    st.caption(f"Last cluster update:  {fmt_ts(freshness['last_cluster_update'])}")
    st.caption(f"Last stream ingest:   {fmt_ts(freshness['last_stream_ingest']) or 'None in last 2 hours'}")

# Trends data
try:
    trends_df = load_trends(days, _REGION_PARAM)
    raw_df    = load_raw_detections_trend(days, _REGION_PARAM)
    region_df = load_regional_breakdown(days, _REGION_PARAM)
except Exception as e:
    st.error(f"Database error: {e}")
    st.stop()

if trends_df.empty:
    st.info("No fire incidents detected for the selected filters.")
    st.stop()

# Two line charts side by side
left, right = st.columns(2)

with left:
    fig = px.line(
        trends_df,
        x="detection_date",
        y="incident_count",
        title="Daily Incident Count",
        labels={"detection_date": "Date", "incident_count": "Incidents"},
        color_discrete_sequence=[COLOR_FIRE],
    )
    fig.update_layout(
        plot_bgcolor=COLOR_BG,
        paper_bgcolor=COLOR_BG,
        font_color=COLOR_TEXT,
        title_font_color=COLOR_PRIMARY,
    )
    st.plotly_chart(fig, use_container_width=True)

with right:
    fig2 = px.area(
        trends_df,
        x="detection_date",
        y="total_frp_mw",
        title="Daily Total FRP (MW)",
        labels={"detection_date": "Date", "total_frp_mw": "FRP (MW)"},
        color_discrete_sequence=[COLOR_DANGER],
    )
    fig2.update_layout(
        plot_bgcolor=COLOR_BG,
        paper_bgcolor=COLOR_BG,
        font_color=COLOR_TEXT,
        title_font_color=COLOR_PRIMARY,
    )
    st.plotly_chart(fig2, use_container_width=True)

# Regional stacked bar
if not region_df.empty:
    fig3 = px.bar(
        region_df,
        x="detection_date",
        y="incident_count",
        color="region",
        title="Incidents by Region",
        labels={"detection_date": "Date", "incident_count": "Incidents", "region": "Region"},
        barmode="stack",
    )
    fig3.update_layout(
        plot_bgcolor=COLOR_BG,
        paper_bgcolor=COLOR_BG,
        font_color=COLOR_TEXT,
        title_font_color=COLOR_PRIMARY,
    )
    st.plotly_chart(fig3, use_container_width=True)

# Regional totals summary table
st.subheader("Regional Totals")
regional_totals = (
    region_df.groupby("region")["incident_count"]
    .sum()
    .reset_index()
    .rename(columns={"incident_count": "total_incidents"})
    .sort_values("total_incidents", ascending=False)
)
st.dataframe(regional_totals, use_container_width=True, hide_index=True)

# Raw detections reference
if not raw_df.empty:
    with st.expander("Raw detection counts (VIIRS NRT, filtered)"):
        fig4 = px.bar(
            raw_df,
            x="detection_date",
            y="detection_count",
            title="Daily Raw Detections",
            labels={"detection_date": "Date", "detection_count": "Detections"},
            color_discrete_sequence=[COLOR_FIRE],
        )
        fig4.update_layout(
            plot_bgcolor=COLOR_BG,
            paper_bgcolor=COLOR_BG,
            font_color=COLOR_TEXT,
            title_font_color=COLOR_PRIMARY,
        )
        st.plotly_chart(fig4, use_container_width=True)
