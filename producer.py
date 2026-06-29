import json
import time
import random
import signal
import sys
from datetime import datetime
from kafka import KafkaProducer
from config import KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, PRODUCE_INTERVAL

# ── SYNTHETIC EVENT TEMPLATES ─────────────────────────────
EVENTS = [
    # Spark events
    {"type": "spark_job", "status": "success", "duration_ms": 1200, "records_processed": 50000, "error": None},
    {"type": "spark_job", "status": "success", "duration_ms": 3400, "records_processed": 120000, "error": None},
    {"type": "spark_job", "status": "failed", "duration_ms": 800, "records_processed": 0, "error": "OutOfMemoryError: GC overhead limit exceeded"},
    {"type": "spark_job", "status": "warning", "duration_ms": 45000, "records_processed": 1000, "error": "Slow job: exceeded SLA threshold"},

    # Kafka consumer events
    {"type": "kafka_consumer", "status": "success", "lag": 120, "messages_processed": 5000, "error": None},
    {"type": "kafka_consumer", "status": "warning", "lag": 85000, "messages_processed": 100, "error": "High consumer lag detected"},
    {"type": "kafka_consumer", "status": "failed", "lag": 0, "messages_processed": 0, "error": "CommitFailedException: group rebalance"},

    # Airflow events
    {"type": "airflow_task", "status": "success", "dag": "etl_pipeline", "duration_ms": 2100, "error": None},
    {"type": "airflow_task", "status": "success", "dag": "ml_training", "duration_ms": 8900, "error": None},
    {"type": "airflow_task", "status": "failed", "dag": "etl_pipeline", "duration_ms": 300, "error": "FileNotFoundError: /data/input.csv"},
    {"type": "airflow_task", "status": "failed", "dag": "ml_training", "duration_ms": 120, "error": "ConnectionError: database unreachable"},
]

# Weighted so failures are less common (~20%)
WEIGHTS = [5, 5, 1, 2, 5, 2, 1, 5, 5, 1, 1]

def generate_event() -> dict:
    template = random.choices(EVENTS, weights=WEIGHTS, k=1)[0].copy()
    template["timestamp"] = datetime.now().isoformat()
    template["pipeline_id"] = f"pipeline_{random.randint(1, 5)}"
    template["host"] = f"worker-{random.randint(1, 3)}"
    return template

def run_producer():
    print(f"[Producer] Connecting to Kafka at {KAFKA_BOOTSTRAP_SERVERS}...")
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    print(f"[Producer] Connected. Sending events to topic '{KAFKA_TOPIC}'...")
    print("[Producer] Press Ctrl+C to stop\n")

    # Graceful shutdown
    def shutdown(sig, frame):
        print("\n[Producer] Shutting down...")
        producer.flush()
        producer.close()
        sys.exit(0)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    count = 0
    while True:
        event = generate_event()
        producer.send(KAFKA_TOPIC, value=event)
        count += 1
        status_icon = "✅" if event["status"] == "success" else "⚠️" if event["status"] == "warning" else "❌"
        print(f"  {status_icon} [{count}] {event['type']} | {event['status']} | pipeline: {event['pipeline_id']}")
        time.sleep(PRODUCE_INTERVAL)

if __name__ == "__main__":
    run_producer()