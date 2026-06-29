# Real-Time Streaming AI Analytics Dashboard

A real-time data pipeline monitoring system that combines Kafka event streaming with LLM-generated insights, displayed on a live Streamlit dashboard.

## What It Does

- Kafka producer generates synthetic pipeline events (Spark, Airflow, Kafka consumer) in real time
- Python consumer reads events, batches them, and sends each batch to an LLM for analysis
- LLM generates structured health assessments: overall health, critical issues, recommended actions
- FastAPI exposes live metrics and alerts via REST endpoints
- Streamlit dashboard polls the API every 3 seconds and displays live metrics, AI insights, and alert history

## Architecture

Kafka Producer (synthetic pipeline events)
↓
Kafka Topic: pipeline_events
↓
Python Consumer → batches events → Groq LLM → structured insights
↓
FastAPI (port 8001) — stores metrics + alerts in memory
↓
Streamlit Dashboard (port 8501) — polls every 3s → live UI

## Tech Stack

| Component | Technology |
|-----------|------------|
| Event streaming | Kafka (Confluent) |
| LLM | Groq — llama-3.3-70b-versatile |
| API layer | FastAPI + Uvicorn |
| Dashboard | Streamlit |
| Observability | LangFuse v3 |
| Containerisation | Docker + Docker Compose |

## Project Structure

Real-Time Streaming AI Analytics Dashboard/
├── config.py          # Kafka settings, LLM config, dashboard params
├── producer.py        # Synthetic event generator → Kafka topic
├── consumer.py        # Kafka consumer → LLM analyser → in-memory store
├── api.py             # FastAPI wrapper + background consumer thread
├── app.py             # Streamlit dashboard
├── Dockerfile
├── docker-compose.yml # Kafka + Zookeeper + API + Streamlit
├── requirements.txt
├── .env               # API keys (not committed)
└── .env.example

## Quickstart

### Run with Docker (recommended)

```bash
# Add your API keys
cp .env.example .env

# Start everything — Kafka + dashboard + Streamlit
docker-compose up --build
```

- Dashboard API: `http://localhost:8001/docs`
- Streamlit UI: `http://localhost:8501`

### Run locally

```bash
# Terminal 1 — start Kafka
docker-compose up zookeeper kafka

# Terminal 2 — start API + consumer
python api.py

# Terminal 3 — start producer
python producer.py

# Terminal 4 — start Streamlit
streamlit run app.py
```

## API Endpoints

| Endpoint | Description |
|----------|-------------|
| `GET /health` | Service health + total events |
| `GET /summary` | Full dashboard snapshot in one call |
| `GET /metrics/latest` | Latest metric snapshot |
| `GET /metrics/history` | Full metrics history for charting |
| `GET /alerts` | Latest LLM-generated alerts |
| `GET /alerts/latest` | Most recent alert only |

## Environment Variables

GROQ_API_KEY=your_groq_api_key
LANGFUSE_PUBLIC_KEY=your_langfuse_public_key
LANGFUSE_SECRET_KEY=your_langfuse_secret_key
LANGFUSE_HOST=https://cloud.langfuse.com

## Key Design Decisions

- **Batch LLM calls** — consumer batches 5 events before calling LLM; calling per-event would be 5x the cost and latency
- **In-memory store** — shared dict between consumer thread and FastAPI; no database needed for a real-time dashboard
- **Daemon thread** — consumer runs as `daemon=True` background thread inside FastAPI; dies cleanly when API shuts down
- **Weighted event generation** — failures are ~20% of events, not 50%; realistic distribution for a healthy pipeline
- **Structured LLM prompt** — forces HEALTH/SUMMARY/ISSUE/ACTION format; parsed line by line for robustness
- **`/summary` single endpoint** — dashboard makes one API call per refresh instead of four; reduces latency