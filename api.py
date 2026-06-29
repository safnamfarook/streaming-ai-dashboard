import threading
from fastapi import FastAPI
from pydantic import BaseModel
import uvicorn
from consumer import run_consumer, store

# ── FASTAPI APP ───────────────────────────────────────────
api = FastAPI(
    title="Real-Time Streaming AI Analytics Dashboard",
    description="Live pipeline metrics and LLM-generated insights",
    version="1.0.0"
)

# ── START CONSUMER IN BACKGROUND THREAD ──────────────────
consumer_thread = threading.Thread(target=run_consumer, daemon=True)
consumer_thread.start()

# ── ENDPOINTS ─────────────────────────────────────────────

@api.get("/health")
async def health():
    return {
        "status": "healthy",
        "total_events": store["total_events"],
        "last_updated": store["last_updated"]
    }

@api.get("/metrics/latest")
async def latest_metrics():
    """Latest metric snapshot"""
    if not store["metrics"]:
        return {"status": "waiting for data", "metrics": None}
    return {
        "status": "ok",
        "metrics": store["metrics"][-1],
        "total_events": store["total_events"]
    }

@api.get("/metrics/history")
async def metrics_history():
    """Full metrics history for charting"""
    return {
        "status": "ok",
        "count": len(store["metrics"]),
        "history": store["metrics"]
    }

@api.get("/alerts")
async def get_alerts():
    """Latest LLM-generated alerts"""
    return {
        "status": "ok",
        "count": len(store["alerts"]),
        "alerts": store["alerts"][:10]  # return latest 10
    }

@api.get("/alerts/latest")
async def latest_alert():
    """Most recent LLM alert only"""
    if not store["alerts"]:
        return {"status": "waiting for data", "alert": None}
    return {
        "status": "ok",
        "alert": store["alerts"][0]
    }

@api.get("/summary")
async def summary():
    """Full dashboard summary in one call"""
    latest_metrics = store["metrics"][-1] if store["metrics"] else None
    latest_alert = store["alerts"][0] if store["alerts"] else None
    return {
        "total_events": store["total_events"],
        "last_updated": store["last_updated"],
        "event_counts": dict(store["event_counts"]),
        "status_counts": dict(store["status_counts"]),
        "latest_metrics": latest_metrics,
        "latest_alert": latest_alert,
        "recent_alerts": store["alerts"][:5]
    }

if __name__ == "__main__":
    print("Starting Real-Time Streaming AI Analytics Dashboard API...")
    print("Docs: http://127.0.0.1:8000/docs")
    uvicorn.run(api, host="0.0.0.0", port=8001)