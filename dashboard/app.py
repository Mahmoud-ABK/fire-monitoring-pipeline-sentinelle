import os
import sys

import streamlit as st

st.set_page_config(
    page_title="Sentinelle",
    page_icon="🔥",
    layout="wide",
    initial_sidebar_state="expanded",
)

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dashboard.utils import inject_css, render_sidebar  # noqa: E402

inject_css()
render_sidebar()

st.title("🔥 Sentinelle — Wildfire Intelligence Platform")
st.markdown(
    "Real-time wildfire monitoring powered by NASA FIRMS, Open-Meteo, and GeoNames."
)
st.info("Select a page from the sidebar to explore Fire Map, Population Exposure, or Fire Trends.", icon="👈")
