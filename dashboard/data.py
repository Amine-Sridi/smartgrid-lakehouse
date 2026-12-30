"""Accès à la couche de service : lectures Cassandra par clé de partition uniquement, et fusion Lambda."""
from __future__ import annotations

import os
import time
from datetime import date, datetime, timedelta

import pandas as pd
import streamlit as st
from cassandra.cluster import Cluster
from cassandra.query import dict_factory

HOLIDAYS = {(1, 1), (3, 20), (4, 9), (5, 1), (7, 25)}


@st.cache_resource
def session():
    for attempt in range(30):
        try:
            s = Cluster([os.getenv("CASSANDRA_HOST", "cassandra")], connect_timeout=10).connect("smartgrid")
            s.row_factory = dict_factory
            return s
        except Exception:
            if attempt == 29:
                raise
            time.sleep(2)


def query(cql: str, *args) -> pd.DataFrame:
    return pd.DataFrame(list(session().execute(cql, args)))


def day_type(d: date) -> str:
    return "ferie" if d.weekday() == 6 or (d.month, d.day) in HOLIDAYS else "samedi" if d.weekday() == 5 else "ouvre"


@st.cache_data(ttl=30)
def buildings() -> pd.DataFrame:
    return query("SELECT * FROM bv_buildings")


@st.cache_data(ttl=10)
def horizon() -> date | None:
    r = query("SELECT value FROM batch_meta WHERE key = 'batch_horizon'")
    return None if r.empty else date.fromisoformat(r.value[0])


def meter_state() -> pd.DataFrame:
    return query("SELECT building_id, meter_id, usage, event_time, kwh, voltage FROM rt_meter_state")


def slots(d: date) -> pd.DataFrame:
    return query("SELECT slot_start, building_id, kwh, load_kw, readings FROM rt_slots WHERE day = %s", d)


def anomalies(d: date) -> pd.DataFrame:
    return query("SELECT event_time, meter_id, building_id, usage, kind, severity, kwh, expected_kwh, score FROM rt_anomalies WHERE day = %s", d)


@st.cache_data(ttl=60)
def profile(kind: str) -> pd.DataFrame:
    return query("SELECT hour, building_id, expected_kw FROM bv_profile WHERE day_type = %s", kind)


@st.cache_data(ttl=60)
def forecast(d: date) -> pd.DataFrame:
    return query("SELECT hour_start, building_id, forecast_kwh FROM bv_forecast WHERE day = %s", d)


@st.cache_data(ttl=60)
def monthly(month: str) -> pd.DataFrame:
    return query("SELECT * FROM bv_monthly WHERE month = %s", month)


@st.cache_data(ttl=60)
def batch_daily(month: str) -> pd.DataFrame:
    return query("SELECT day, building_id, kwh, peak_kw, completeness FROM bv_daily WHERE month = %s", month)


def merged_daily(first: date, last: date) -> pd.DataFrame:
    """Fusion Lambda : vue batch jusqu'à l'horizon, vue temps réel au-delà. Aucun jour n'est compté deux fois."""
    h, parts = horizon(), []
    m = first.replace(day=1)
    while h and m <= min(last, h):
        d = batch_daily(f"{m:%Y-%m}")
        if not d.empty:
            d = d.assign(day=pd.to_datetime(d["day"].astype(str)).dt.date)
            parts.append(d[(d.day >= first) & (d.day <= min(last, h))].groupby("day", as_index=False).kwh.sum().assign(couche="Batch"))
        m = (m + timedelta(days=32)).replace(day=1)
    d = max(first, h + timedelta(days=1)) if h else first
    while d <= last:
        r = slots(d)
        if not r.empty:
            parts.append(pd.DataFrame([dict(day=d, kwh=r.kwh.sum(), couche="Temps réel")]))
        d += timedelta(days=1)
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=["day", "kwh", "couche"])


@st.cache_data(ttl=20)
def quality() -> pd.DataFrame:
    r = query("SELECT run_at, check_name, value, status FROM bv_quality WHERE bucket = 'all' LIMIT 7")
    return r if r.empty else r[r.run_at == r.run_at.max()]


def clock() -> datetime | None:
    """Heure simulée : dernière mesure reçue, tous compteurs confondus."""
    r = meter_state()
    return None if r.empty else r.event_time.max().to_pydatetime()
