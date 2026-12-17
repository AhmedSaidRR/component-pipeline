"""One test that talks to a real Kafka broker.

It is skipped when nothing is listening on the bootstrap address, the same way the
Spark test is skipped without Java and the Oracle test without a database.

    cd docker/kafka ; docker compose up -d     # then run pytest again
"""
import os
import socket
import uuid

import pytest

pytest.importorskip("confluent_kafka", reason="confluent-kafka is not installed")

from pipeline.kafka_io import KafkaConsumerStage, KafkaProducerStage  # noqa: E402

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
HOST, _, PORT = BOOTSTRAP.partition(":")
PORT = int(PORT or 9092)


def _port_open() -> bool:
    try:
        with socket.create_connection((HOST or "127.0.0.1", PORT), timeout=0.6):
            return True
    except OSError:
        return False


pytestmark = pytest.mark.skipif(
    not _port_open(),
    reason="no Kafka listening on %s (start it with: cd docker/kafka and docker compose up -d)"
           % BOOTSTRAP,
)

RECORDS = [
    {"part_number": "PN-%d" % index, "manufacturer": "TI", "category": "Op-Amp",
     "lifecycle": "Active", "price_usd": 1.0 + index, "_source": "api"}
    for index in range(3)
]


def test_publish_and_read_back():
    suffix = uuid.uuid4().hex[:8]
    topic = "component-pipeline-selftest-%s" % suffix

    producer = KafkaProducerStage(bootstrap=BOOTSTRAP, topic=topic, flush_timeout=30)
    assert producer.execute([dict(record) for record in RECORDS]) == RECORDS
    assert producer.published == 3

    consumer = KafkaConsumerStage(bootstrap=BOOTSTRAP, topic=topic,
                                  group_id="component-pipeline-selftest-%s" % suffix,
                                  idle_timeout=3.0, max_messages=3, max_seconds=60)
    assert consumer.execute(None) == RECORDS
