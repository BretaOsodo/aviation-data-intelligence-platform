import os
import time
from datetime import datetime
from typing import Any, Optional

import pandas as pd
import requests
import streamlit as st

API_BASE_URL = os.getenv("FLIGHTS_API_URL", "http://localhost:8000")

st.set_page_config(
    page_title="Live Airport Flights Monitor",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_data(ttl=10)
def fetch_health(base_url: str) -> dict[str, Any]:
    resp = requests.get(f"{base_url}/health", timeout=5)
    resp.raise_for_status()
    return resp.json()


@st.cache_data(ttl=10)
def fetch_flights(
    base_url: str,
    status: Optional[str] = None,
    dep_iata: Optional[str] = None,
    arr_iata: Optional[str] = None,
    airline_iata: Optional[str] = None,
    limit: int = 1000,
) -> list[dict[str, Any]]:
    params: dict[str, Any] = {"limit": limit}
    if status and status != "All":
        params["status"] = status.lower()
    if dep_iata and dep_iata != "All":
        params["dep_iata"] = dep_iata.strip().upper()
    if arr_iata and arr_iata != "All":
        params["arr_iata"] = arr_iata.strip().upper()
    if airline_iata and airline_iata != "All":
        params["airline_iata"] = airline_iata.strip().upper()

    resp = requests.get(f"{base_url}/flights", params=params, timeout=10)
    resp.raise_for_status()
    return resp.json()


@st.cache_data(ttl=10)
def fetch_flight_by_iata(
    base_url: str, flight_iata: str, flight_date: Optional[str] = None
) -> list[dict[str, Any]]:
    params = {}
    if flight_date:
        params["flight_date"] = flight_date
    resp = requests.get(
        f"{base_url}/flights/{flight_iata.strip().upper()}", params=params, timeout=10
    )
    if resp.status_code == 404:
        return []
    resp.raise_for_status()
    return resp.json()


def format_flights_dataframe(records: list[dict[str, Any]]) -> pd.DataFrame:
    if not records:
        return pd.DataFrame()

    df = pd.DataFrame(records)

    time_cols = [
        "dep_scheduled",
        "dep_estimated",
        "dep_actual",
        "arr_scheduled",
        "arr_estimated",
        "arr_actual",
        "ingested_at",
    ]
    for col in time_cols:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce", utc=True)

    dep_best = df["dep_actual"].fillna(df["dep_estimated"])
    df["dep_delay_min"] = ((dep_best - df["dep_scheduled"]).dt.total_seconds() / 60).round(0)

    return df


def reset_filters() -> None:
    st.session_state["flight_lookup"] = ""
    st.session_state["status_filter"] = "All"
    st.session_state["dep_filter"] = "All"
    st.session_state["arr_filter"] = "All"
    st.session_state["airline_filter"] = "All"


# --- Sidebar Controls ---
st.sidebar.title("Flight Filters")

api_url = st.sidebar.text_input("Flights API URL", value=API_BASE_URL)

try:
    health_data = fetch_health(api_url)
    st.sidebar.success(
        f"API Online · {health_data.get('indexed_flights', 0)} flights in Redis"
    )
except Exception as exc:
    st.sidebar.error(f"API Unreachable: {exc}")
    st.stop()

st.sidebar.divider()

# Fetch unfiltered pool first so dropdown options reflect real data in Redis
try:
    all_raw_flights = fetch_flights(api_url, limit=1000)
except requests.RequestException as exc:
    st.error(f"Failed to fetch flights from API: {exc}")
    st.stop()

all_df = format_flights_dataframe(all_raw_flights)

status_options = ["All"]
dep_options = ["All"]
arr_options = ["All"]
airline_options = ["All"]

if not all_df.empty:
    status_options += sorted(
        all_df["flight_status"].dropna().str.capitalize().unique().tolist()
    )
    dep_options += sorted(
        all_df["dep_iata"].dropna().str.upper().unique().tolist()
    )
    arr_options += sorted(
        all_df["arr_iata"].dropna().str.upper().unique().tolist()
    )
    airline_options += sorted(
        all_df["airline_iata"].dropna().str.upper().unique().tolist()
    )

flight_lookup = st.sidebar.text_input(
    "Quick Lookup (Flight IATA)",
    placeholder="e.g., KQ100",
    key="flight_lookup",
)

status_filter = st.sidebar.selectbox(
    "Flight Status",
    options=status_options,
    key="status_filter",
)
dep_filter = st.sidebar.selectbox(
    "Departure Airport (IATA)",
    options=dep_options,
    key="dep_filter",
)
arr_filter = st.sidebar.selectbox(
    "Arrival Airport (IATA)",
    options=arr_options,
    key="arr_filter",
)
airline_filter = st.sidebar.selectbox(
    "Airline (IATA)",
    options=airline_options,
    key="airline_filter",
)
row_limit = st.sidebar.slider("Max Flights", min_value=25, max_value=1000, value=250, step=25)

st.sidebar.button("Reset All Filters", on_click=reset_filters, use_container_width=True)

st.sidebar.divider()
auto_refresh = st.sidebar.checkbox("Auto-refresh every 15s", value=False)
if st.sidebar.button("Refresh Now", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

# --- Main Header ---
st.title("✈️ Real-Time Airport Flights Dashboard")
st.caption(f"Last updated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

# --- Apply Filters ---
if flight_lookup.strip():
    try:
        raw_flights = fetch_flight_by_iata(api_url, flight_lookup)
        st.info(f"Showing specific lookup results for **{flight_lookup.strip().upper()}**")
    except requests.RequestException as exc:
        st.error(f"Lookup failed: {exc}")
        st.stop()
    df = format_flights_dataframe(raw_flights)
else:
    df = all_df.copy()
    if not df.empty:
        if status_filter != "All":
            df = df[df["flight_status"].str.lower() == status_filter.lower()]
        if dep_filter != "All":
            df = df[df["dep_iata"].str.upper() == dep_filter]
        if arr_filter != "All":
            df = df[df["arr_iata"].str.upper() == arr_filter]
        if airline_filter != "All":
            df = df[df["airline_iata"].str.upper() == airline_filter]
        df = df.head(row_limit)

if df.empty:
    st.warning("No flights match the current filters. Click **Reset All Filters** in the sidebar to view all flights.")
    if auto_refresh:
        time.sleep(15)
        st.rerun()
    st.stop()

# --- KPI Metrics Row ---
total_flights = len(df)
active_count = int((df["flight_status"].str.lower() == "active").sum())
scheduled_count = int((df["flight_status"].str.lower() == "scheduled").sum())
landed_count = int((df["flight_status"].str.lower() == "landed").sum())
delayed_count = int((df["dep_delay_min"] >= 15).sum())

col1, col2, col3, col4, col5 = st.columns(5)
col1.metric("Displayed Flights", f"{total_flights:,}")
col2.metric("Active (In Air)", f"{active_count:,}")
col3.metric("Scheduled", f"{scheduled_count:,}")
col4.metric("Landed", f"{landed_count:,}")
col5.metric("Delayed (15m+)", f"{delayed_count:,}")

st.divider()

# --- Charts Section ---
chart_col1, chart_col2 = st.columns(2)

with chart_col1:
    st.subheader("Flights by Status")
    status_counts = (
        df["flight_status"]
        .fillna("unknown")
        .str.capitalize()
        .value_counts()
        .rename_axis("Status")
        .reset_index(name="Flights")
    )
    st.bar_chart(status_counts.set_index("Status"))

with chart_col2:
    st.subheader("Top Airlines in View")
    airline_counts = (
        df["airline_name"]
        .fillna("Unknown")
        .value_counts()
        .head(10)
        .rename_axis("Airline")
        .reset_index(name="Flights")
    )
    st.bar_chart(airline_counts.set_index("Airline"))

st.divider()

# --- Live Flight Board Table ---
st.subheader("Live Flight Schedule & Status Board")

display_df = pd.DataFrame({
    "Date": df["flight_date"],
    "Flight": df["flight_iata"],
    "Airline": df["airline_name"],
    "Status": df["flight_status"].str.upper(),
    "Origin": df["dep_iata"] + " (" + df["dep_airport"].fillna("") + ")",
    "Destination": df["arr_iata"] + " (" + df["arr_airport"].fillna("") + ")",
    "Sched. Dep (UTC)": df["dep_scheduled"].dt.strftime("%H:%M"),
    "Est./Act. Dep (UTC)": df["dep_actual"].fillna(df["dep_estimated"]).dt.strftime("%H:%M").fillna("—"),
    "Delay (min)": df["dep_delay_min"],
    "Sched. Arr (UTC)": df["arr_scheduled"].dt.strftime("%H:%M").fillna("—"),
    "Est./Act. Arr (UTC)": df["arr_actual"].fillna(df["arr_estimated"]).dt.strftime("%H:%M").fillna("—"),
})

st.dataframe(
    display_df,
    use_container_width=True,
    hide_index=True,
    column_config={
        "Delay (min)": st.column_config.NumberColumn(
            "Delay (min)",
            format="%d min",
        ),
    },
)

if auto_refresh:
    time.sleep(15)
    st.rerun()