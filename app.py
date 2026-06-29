import time
import requests
import streamlit as st
from datetime import datetime

API_URL = "http://127.0.0.1:8001"
REFRESH_INTERVAL = 3  # seconds

st.set_page_config(
    page_title="AI Pipeline Dashboard",
    page_icon="🚀",
    layout="wide"
)

st.title("🚀 Real-Time Streaming AI Analytics Dashboard")
st.caption("Live pipeline metrics with LLM-generated insights")

# ── HELPER ────────────────────────────────────────────────

def fetch(endpoint: str) -> dict:
    try:
        r = requests.get(f"{API_URL}{endpoint}", timeout=3)
        return r.json()
    except Exception:
        return {}

def health_colour(health: str) -> str:
    return {"healthy": "🟢", "degraded": "🟡", "critical": "🔴"}.get(health, "⚪")

# ── LAYOUT ────────────────────────────────────────────────

# Top metrics row
col1, col2, col3, col4 = st.columns(4)

# Alerts section
st.divider()
alert_col, history_col = st.columns([1, 1])

# Auto-refresh placeholder
placeholder = st.empty()

# ── MAIN LOOP ─────────────────────────────────────────────

while True:
    summary = fetch("/summary")
    history = fetch("/metrics/history")

    if not summary or summary.get("total_events", 0) == 0:
        with placeholder.container():
            st.info("⏳ Waiting for pipeline events... Make sure producer.py is running!")
        time.sleep(REFRESH_INTERVAL)
        continue

    # ── TOP METRICS ───────────────────────────────────────
    latest = summary.get("latest_metrics", {}) or {}
    status_counts = summary.get("status_counts", {})
    event_counts = summary.get("event_counts", {})

    with col1:
        st.metric(
            label="Total Events",
            value=summary.get("total_events", 0)
        )

    with col2:
        success_rate = latest.get("success_rate", 0)
        st.metric(
            label="Success Rate",
            value=f"{success_rate}%",
            delta=f"{success_rate - 100:.1f}%" if success_rate < 100 else "100%"
        )

    with col3:
        st.metric(
            label="Failed Events",
            value=status_counts.get("failed", 0),
        )

    with col4:
        st.metric(
            label="Warnings",
            value=status_counts.get("warning", 0),
        )

    # ── LATEST AI ALERT ───────────────────────────────────
    with alert_col:
        st.subheader("🤖 Latest AI Insight")
        latest_alert = summary.get("latest_alert")
        if latest_alert:
            health = latest_alert.get("health", "unknown")
            icon = health_colour(health)
            st.markdown(f"### {icon} Pipeline Health: `{health.upper()}`")
            st.markdown(f"**Summary:** {latest_alert.get('summary', 'N/A')}")
            st.markdown(f"**Critical Issue:** {latest_alert.get('issue', 'none')}")
            st.markdown(f"**Recommended Action:** {latest_alert.get('action', 'none')}")
            st.caption(f"Last analysed: {latest_alert.get('timestamp', 'N/A')}")
        else:
            st.info("Waiting for first LLM analysis...")

    # ── RECENT ALERTS HISTORY ─────────────────────────────
    with history_col:
        st.subheader("📋 Recent Alerts")
        recent = summary.get("recent_alerts", [])
        if recent:
            for alert in recent:
                health = alert.get("health", "unknown")
                icon = health_colour(health)
                ts = alert.get("timestamp", "")[:19].replace("T", " ")
                with st.expander(f"{icon} {ts} — {health.upper()}"):
                    st.write(f"**Summary:** {alert.get('summary', 'N/A')}")
                    st.write(f"**Issue:** {alert.get('issue', 'none')}")
                    st.write(f"**Action:** {alert.get('action', 'none')}")
        else:
            st.info("No alerts yet...")

    # ── EVENT BREAKDOWN ───────────────────────────────────
    st.divider()
    st.subheader("📊 Event Breakdown")

    breakdown_cols = st.columns(3)
    pipeline_types = ["spark_job", "kafka_consumer", "airflow_task"]
    icons = {"spark_job": "⚡", "kafka_consumer": "📨", "airflow_task": "🌊"}

    for i, ptype in enumerate(pipeline_types):
        with breakdown_cols[i]:
            count = event_counts.get(ptype, 0)
            st.metric(
                label=f"{icons[ptype]} {ptype.replace('_', ' ').title()}",
                value=count
            )

    # ── SUCCESS RATE CHART ────────────────────────────────
    st.divider()
    st.subheader("📈 Success Rate Over Time")

    history_data = history.get("history", [])
    if len(history_data) > 1:
        import pandas as pd
        df = pd.DataFrame(history_data)
        df["timestamp"] = pd.to_datetime(df["timestamp"])
        df = df.set_index("timestamp")
        st.line_chart(df[["success_rate"]])
    else:
        st.info("Collecting data for chart...")

    # ── FOOTER ────────────────────────────────────────────
    st.caption(f"Last updated: {summary.get('last_updated', 'N/A')} · Refreshing every {REFRESH_INTERVAL}s")

    time.sleep(REFRESH_INTERVAL)
    st.rerun()