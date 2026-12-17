r"""Check the Kafka broker before running the pipeline.

    .\.venv\Scripts\python.exe scripts\check_kafka.py

It opens the port, then asks the broker for its metadata and prints how many topics
it already has. Exit code 0 means the pipeline can publish.
"""
from __future__ import annotations

import socket
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pipeline.config import load_settings  # noqa: E402
from pipeline.sources.oracle_source import dsn_parts  # noqa: E402


def port_open(host: str, port: int, timeout: float = 0.6) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def main() -> int:
    settings = load_settings()
    host, port = dsn_parts(settings.kafka_bootstrap)
    print("bootstrap : %s" % settings.kafka_bootstrap, flush=True)
    print("topic     : %s-<run id>" % settings.kafka_topic_prefix, flush=True)
    if not port_open(host, port):
        print("port      : nothing is listening on %s:%d" % (host, port), flush=True)
        print("", flush=True)
        print("Start the broker first (Docker Desktop has to be running):", flush=True)
        print("  cd docker\\kafka", flush=True)
        print("  docker compose up -d", flush=True)
        print("  docker compose logs -f kafka    # wait for: Kafka Server started", flush=True)
        return 1
    print("port      : %s:%d answers" % (host, port), flush=True)
    try:
        from confluent_kafka.admin import AdminClient
    except ImportError:
        print("driver    : confluent-kafka is not installed", flush=True)
        print("  .\\.venv\\Scripts\\python.exe -m pip install -r requirements.txt", flush=True)
        return 1
    try:
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
        metadata = admin.list_topics(timeout=10)
    except Exception as exc:
        print("metadata  : failed (%s: %s)" % (type(exc).__name__, str(exc)[:160]), flush=True)
        return 1
    topics = sorted(name for name in metadata.topics if not name.startswith("__"))
    print("brokers   : %d" % len(metadata.brokers), flush=True)
    print("topics    : %d" % len(topics), flush=True)
    for name in topics[:5]:
        print("            %s" % name, flush=True)
    print("", flush=True)
    print("ready: the pipeline can publish", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
