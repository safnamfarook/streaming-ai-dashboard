import os
from dotenv import load_dotenv

load_dotenv()

# ── API KEYS ──────────────────────────────────────────────
GROQ_API_KEY = os.getenv("GROQ_API_KEY")
LANGFUSE_PUBLIC_KEY = os.getenv("LANGFUSE_PUBLIC_KEY")
LANGFUSE_SECRET_KEY = os.getenv("LANGFUSE_SECRET_KEY")
LANGFUSE_HOST = os.getenv("LANGFUSE_HOST", "https://cloud.langfuse.com")

# ── LLM ───────────────────────────────────────────────────
LLM_MODEL = "llama-3.3-70b-versatile"
LLM_TEMPERATURE = 0

# ── KAFKA ─────────────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "pipeline_events"
KAFKA_GROUP_ID = "ai-analytics-dashboard"
KAFKA_AUTO_OFFSET_RESET = "latest"  # only process new events

# ── STREAMING ─────────────────────────────────────────────
BATCH_SIZE = 5           # events per LLM analysis call
PRODUCE_INTERVAL = 1.0   # seconds between produced events
CONSUMER_TIMEOUT = 2000  # ms to wait for messages before looping

# ── DASHBOARD ─────────────────────────────────────────────
MAX_ALERTS = 50          # max alerts to keep in memory
MAX_METRICS_HISTORY = 100  # max metric points to keep