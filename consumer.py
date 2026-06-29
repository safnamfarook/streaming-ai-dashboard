import json
import time
from datetime import datetime
from collections import defaultdict
from kafka import KafkaConsumer
from langchain_groq import ChatGroq
from langfuse import Langfuse
from config import (
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, KAFKA_GROUP_ID,
    KAFKA_AUTO_OFFSET_RESET, LLM_MODEL, LLM_TEMPERATURE,
    BATCH_SIZE, CONSUMER_TIMEOUT, MAX_ALERTS, MAX_METRICS_HISTORY
)

llm = ChatGroq(model=LLM_MODEL, temperature=LLM_TEMPERATURE)
langfuse = Langfuse()

# ── IN-MEMORY STORE ───────────────────────────────────────
store = {
    "alerts": [],
    "metrics": [],
    "event_counts": defaultdict(int),
    "status_counts": defaultdict(int),
    "last_updated": None,
    "total_events": 0,
}

def analyse_batch(events: list) -> str:
    summary = "\n".join([
        f"- [{e['timestamp']}] {e['type']} | {e['status']} | "
        f"error: {e.get('error') or 'none'} | "
        f"pipeline: {e.get('pipeline_id', 'unknown')}"
        for e in events
    ])

    response = llm.invoke(
        f"""You are a real-time data pipeline monitoring assistant.
Analyse this batch of pipeline events and respond in this exact format:

HEALTH: <one word: healthy/degraded/critical>
SUMMARY: <one sentence overall assessment>
ISSUE: <most critical issue or 'none'>
ACTION: <one specific recommended action>

Events:
{summary}"""
    )
    return response.content

def parse_llm_response(response: str) -> dict:
    result = {
        "health": "unknown",
        "summary": response,
        "issue": "none",
        "action": "none",
        "timestamp": datetime.now().isoformat()
    }
    for line in response.strip().split("\n"):
        if ":" in line:
            key, _, value = line.partition(":")
            key = key.strip().lower()
            value = value.strip()
            if key in result:
                result[key] = value
    return result

def update_metrics(events: list):
    for event in events:
        store["event_counts"][event["type"]] += 1
        store["status_counts"][event["status"]] += 1
        store["total_events"] += 1

    total = store["total_events"]
    failed = store["status_counts"]["failed"]
    success_rate = round((1 - failed / total) * 100, 1) if total > 0 else 100

    metric_point = {
        "timestamp": datetime.now().isoformat(),
        "total_events": total,
        "success_rate": success_rate,
        "failed_count": failed,
        "warning_count": store["status_counts"]["warning"],
        "event_counts": dict(store["event_counts"]),
    }

    store["metrics"].append(metric_point)
    if len(store["metrics"]) > MAX_METRICS_HISTORY:
        store["metrics"].pop(0)

    store["last_updated"] = datetime.now().isoformat()

def run_consumer():
    print(f"[Consumer] Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset=KAFKA_AUTO_OFFSET_RESET,
        enable_auto_commit=True,
        group_id=KAFKA_GROUP_ID,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=CONSUMER_TIMEOUT
    )

    print(f"[Consumer] Connected. Listening to topic '{KAFKA_TOPIC}'...")
    print(f"[Consumer] Batch size: {BATCH_SIZE} events per LLM call")
    print("[Consumer] Press Ctrl+C to stop\n")

    batch = []

    while True:
        try:
            for message in consumer:
                event = message.value
                batch.append(event)
                status_icon = "✅" if event["status"] == "success" else "⚠️" if event["status"] == "warning" else "❌"
                print(f"  {status_icon} Received: {event['type']} | {event['status']} | offset: {message.offset}")

                if len(batch) >= BATCH_SIZE:
                    print(f"\n[LLM] Analysing batch of {len(batch)} events...")
                    llm_response = analyse_batch(batch)
                    parsed = parse_llm_response(llm_response)

                    print(f"  HEALTH: {parsed['health']}")
                    print(f"  SUMMARY: {parsed['summary']}")
                    print(f"  ISSUE: {parsed['issue']}")
                    print(f"  ACTION: {parsed['action']}\n")

                    store["alerts"].insert(0, parsed)
                    if len(store["alerts"]) > MAX_ALERTS:
                        store["alerts"].pop()

                    update_metrics(batch)
                    batch = []

        except StopIteration:
            if batch:
                print(f"\n[LLM] Analysing partial batch of {len(batch)} events...")
                llm_response = analyse_batch(batch)
                parsed = parse_llm_response(llm_response)
                store["alerts"].insert(0, parsed)
                update_metrics(batch)
                batch = []
            time.sleep(1)

if __name__ == "__main__":
    run_consumer()