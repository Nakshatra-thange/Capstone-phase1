"""
StreamGuard - Shared configuration.

Every backend script imports its settings from here. Each value can be
overridden with an environment variable (or a .env file loaded by the
launcher) so nothing needs to be edited in source for another machine.
See .env.example in the project root.
"""
import os


def _int(name, default):
    return int(os.environ.get(name, default))


def _float(name, default):
    return float(os.environ.get(name, default))


# ---- Kafka / Redpanda ----
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "raw-events")

# ---- Postgres / TimescaleDB ----
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = _int("POSTGRES_PORT", 5439)
POSTGRES_DB = os.environ.get("POSTGRES_DB", "streamguard")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "streamguard")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "streamguard")  # local dev default

# ---- Redis (provisioned in Docker; not used by the scoring path yet) ----
REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT = _int("REDIS_PORT", 6379)

# ---- WebSocket server (consumer -> dashboard) ----
# Bound to loopback by default; set WEBSOCKET_HOST=0.0.0.0 to expose on the LAN.
WEBSOCKET_HOST = os.environ.get("WEBSOCKET_HOST", "127.0.0.1")
WEBSOCKET_PORT = _int("WEBSOCKET_PORT", 8080)

# ---- MIDAS scoring ----
TICK_LENGTH_SECONDS = _int("TICK_LENGTH_SECONDS", 10)
CMS_WIDTH = _int("CMS_WIDTH", 2000)
CMS_DEPTH = _int("CMS_DEPTH", 5)
# Operational threshold (alert when score >= threshold). Not the paper's
# chi-square guarantee; see docs/EVALUATION.md for how it behaves.
ANOMALY_THRESHOLD = _float("ANOMALY_THRESHOLD", 3.0)
