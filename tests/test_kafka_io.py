"""Tests for the Kafka stages.

Every test here runs offline: the stages take a client_factory, and the fakes in
tests/fake_kafka.py stand in for a real broker.
"""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from fake_kafka import (FakeConsumer, FakeMessage, FakeProducer,  # noqa: E402
                        consumer_factory, message_from_record, producer_factory)
from fake_oracle import recorded_connection  # noqa: E402
from mock_api import build_page_rows, build_records  # noqa: E402

from pipeline.base import BaseStage, StageError  # noqa: E402
from pipeline.config import ROOT, build_stages, load_pipeline_config  # noqa: E402
from pipeline.kafka_io import KafkaConsumerStage, KafkaProducerStage  # noqa: E402
from pipeline.runner import run_pipeline  # noqa: E402
from pipeline.sources.oracle_source import OracleSource  # noqa: E402
from pipeline.spark_clean import _java_major_version  # noqa: E402

HAS_JAVA_17 = (_java_major_version() or 0) >= 17

RECORDS = [
    {"part_number": "PN-1000", "manufacturer": "TI", "category": "Op-Amp",
     "lifecycle": "Active", "price_usd": 1.5, "_source": "api"},
    {"Part No.": "sr-5001", "Mfr": "NXP", "Type": "MOSFET",
     "Status": "EOL", "Price (USD)": "$2.00", "_source": "scrape"},
]

ENV = {
    "API_URL": "http://test/components",
    "SCRAPE_URL": "http://test/components.html",
    "API_TIMEOUT_SECONDS": "5",
    "API_RETRIES": "2",
    "RAW_DIR": "data/raw",
    "PROCESSED_DIR": "data/processed",
    "ORACLE_USER": "pipeline",
    "ORACLE_PASSWORD": "Supplier#2026",
    "ORACLE_DSN": "127.0.0.1:1521/FREEPDB1",
    "KAFKA_BOOTSTRAP": "127.0.0.1:9092",
    "KAFKA_TOPIC_PREFIX": "components-raw",
    "KAFKA_GROUP_ID": "component-pipeline",
    "PIPELINE_RUN_ID": "20261217T031500Z",
}


# -- the producer ------------------------------------------------------------

def test_the_producer_publishes_one_json_message_per_record():
    producer = FakeProducer()
    stage = KafkaProducerStage(topic="components-raw-test",
                               client_factory=producer_factory(producer))
    stage.execute(RECORDS)

    assert len(producer.messages) == 2
    assert producer.topics == ["components-raw-test", "components-raw-test"]
    first = json.loads(producer.messages[0].value())
    assert first == RECORDS[0]
    assert producer.messages[0].key() == b"PN-1000"
    assert stage.summary() == "published 2 messages to components-raw-test at 127.0.0.1:9092"


def test_the_producer_passes_the_records_on_unchanged():
    producer = FakeProducer()
    stage = KafkaProducerStage(client_factory=producer_factory(producer))
    assert stage.execute(RECORDS) == RECORDS


def test_the_producer_says_how_to_install_the_driver(monkeypatch):
    monkeypatch.setitem(sys.modules, "confluent_kafka", None)
    with pytest.raises(StageError, match="pip install"):
        KafkaProducerStage().execute(RECORDS)


def test_a_delivery_error_stops_the_stage():
    producer = FakeProducer(delivery_error="broker went away")
    stage = KafkaProducerStage(client_factory=producer_factory(producer))
    with pytest.raises(StageError, match="delivery errors"):
        stage.execute(RECORDS)


def test_a_broker_that_cannot_be_reached_says_how_to_start_it():
    producer = FakeProducer(fail_on_create=RuntimeError("Connection refused"))
    stage = KafkaProducerStage(client_factory=producer_factory(producer))
    with pytest.raises(StageError, match="docker compose up -d"):
        stage.execute(RECORDS)


# -- the consumer ------------------------------------------------------------

def test_the_consumer_reads_until_the_topic_goes_quiet():
    consumer = FakeConsumer([message_from_record(record) for record in RECORDS])
    stage = KafkaConsumerStage(topic="t", client_factory=consumer_factory(consumer),
                               idle_timeout=0.05, max_seconds=5)
    records = stage.execute(None)

    assert records == RECORDS
    assert consumer.subscribed == ["t"]
    assert consumer.committed == 1
    assert consumer.closed is True
    assert stage.summary() == "read 2 messages from t"


def test_the_consumer_stops_at_max_messages():
    messages = [message_from_record({"part_number": "PN-%d" % index}) for index in range(5)]
    stage = KafkaConsumerStage(client_factory=consumer_factory(FakeConsumer(messages)),
                               max_messages=3, idle_timeout=0.05, max_seconds=5)
    assert len(stage.execute(None)) == 3


def test_the_consumer_skips_messages_it_cannot_read():
    messages = [
        message_from_record({"part_number": "PN-1"}),
        FakeMessage(value=b"not json"),
        FakeMessage(value=b"[1, 2, 3]"),
        FakeMessage(value=b"{}", error="offset out of range"),
        message_from_record({"part_number": "PN-2"}),
    ]
    stage = KafkaConsumerStage(client_factory=consumer_factory(FakeConsumer(messages)),
                               idle_timeout=0.05, max_seconds=5)
    records = stage.execute(None)

    assert records == [{"part_number": "PN-1"}, {"part_number": "PN-2"}]
    assert stage.skipped == 3
    assert "(3 skipped)" in stage.summary()


def test_an_empty_topic_is_an_error_not_an_empty_layer():
    stage = KafkaConsumerStage(client_factory=consumer_factory(FakeConsumer([])),
                               max_seconds=0.05, idle_timeout=0.01)
    with pytest.raises(StageError, match="no messages arrived"):
        stage.execute(None)


# -- the two together --------------------------------------------------------

def test_a_round_trip_gives_back_the_same_records():
    producer = FakeProducer()
    KafkaProducerStage(client_factory=producer_factory(producer)).execute(RECORDS)

    consumer = FakeConsumer(source=lambda: producer.messages)
    records = KafkaConsumerStage(client_factory=consumer_factory(consumer),
                                 idle_timeout=0.05, max_seconds=5).execute(None)
    assert records == RECORDS


# -- the pipeline ------------------------------------------------------------

def test_the_kafka_config_wires_one_topic_for_both_stages():
    config = load_pipeline_config(ROOT / "config" / "pipeline_kafka.json", env=ENV)
    stages = build_stages(config["stages"])

    assert [stage.name for stage in stages] == [
        "jsonl_writer", "kafka_producer", "kafka_consumer", "spark_clean", "jsonl_writer"]
    producer, consumer = stages[1], stages[2]
    assert producer.topic == consumer.topic == "components-raw-20261217T031500Z"
    assert consumer.group_id == "component-pipeline-20261217T031500Z"
    assert producer.bootstrap == "127.0.0.1:9092"


class RawRows(BaseStage):
    """A source that hands over rows we already have, so the test needs no servers."""

    name = "raw_rows"

    def __init__(self, rows):
        super().__init__()
        self.rows = rows

    def run(self, data):
        return list(self.rows)


def all_three_sources():
    api = [dict(record, _source="api") for record in build_records()]
    scrape = [dict(row, _source="scrape") for row in build_page_rows()]
    oracle = OracleSource(connect=recorded_connection()).execute(None)
    return api + scrape + oracle


@pytest.mark.skipif(not HAS_JAVA_17, reason="needs Java 17 or newer for a real Spark session")
def test_the_kafka_pipeline_produces_the_same_clean_numbers(tmp_path):
    """The broker in the middle must not change a single row."""
    pytest.importorskip("pyspark")
    env = dict(ENV, RAW_DIR=str(tmp_path / "raw"), PROCESSED_DIR=str(tmp_path / "processed"))
    config = load_pipeline_config(ROOT / "config" / "pipeline_kafka.json", env=env)
    stages = build_stages(config["stages"])
    producer, consumer = stages[1], stages[2]
    broker = FakeProducer()
    producer.client_factory = producer_factory(broker)
    consumer.client_factory = consumer_factory(FakeConsumer(source=lambda: broker.messages))
    consumer.idle_timeout = 0.05

    rows = all_three_sources()
    result = run_pipeline([RawRows(rows)], stages)

    spark = stages[3]
    assert spark.report == {
        "rows_in": 400,
        "duplicates_removed": 65,
        "price_imputed": 30,
        "lifecycle_unknown": 22,
        "rows_out": 335,
        "by_source": {"api": 199, "oracle": 76, "scrape": 60},
    }
    written = [json.loads(line) for line in Path(result).read_text(encoding="utf-8").splitlines()]
    assert len(written) == 335
    assert len(broker.messages) == 400
