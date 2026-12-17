"""Stage: put the raw records on a Kafka topic, and the stage that reads them back.

Why a broker between the sources and the processing layer: the sources stop caring
who reads them and how fast, and the cleaning stage can be restarted, re-run, or run
twice on the same messages. That decoupling is the point of Kafka being in the middle.

Two practical notes for Windows:

* confluent-kafka ships librdkafka inside its wheel, so there is nothing to compile
  and no separate install. A plain pip install is enough.
* every run publishes to its own topic name (the config puts a run id in it), so a
  second run never reads the first run's messages and the row counts stay exact.
"""
from __future__ import annotations

import json
import time
from typing import Any, Callable, Optional

from .base import BaseStage, StageError

DEFAULT_BOOTSTRAP = "127.0.0.1:9092"


def _missing_driver(exc: Exception) -> StageError:
    return StageError(
        "confluent-kafka is not installed (%s). Run: "
        ".\\.venv\\Scripts\\python.exe -m pip install -r requirements.txt" % exc
    )


class KafkaProducerStage(BaseStage):
    """Publish every record as one JSON message, then pass the records on unchanged."""

    name = "kafka_producer"

    def __init__(
        self,
        bootstrap: str = DEFAULT_BOOTSTRAP,
        topic: str = "components-raw",
        client_factory: Optional[Callable[..., Any]] = None,
        flush_timeout: float = 60.0,
        key_field: str = "part_number",
    ) -> None:
        super().__init__()
        self.bootstrap = bootstrap
        self.topic = topic
        self.client_factory = client_factory
        self.flush_timeout = float(flush_timeout)
        self.key_field = key_field
        self.published = 0

    def _default_factory(self):
        try:
            from confluent_kafka import Producer
        except ImportError as exc:
            raise _missing_driver(exc) from exc
        return Producer

    def run(self, records: list) -> list:
        if not isinstance(records, list):
            raise ValueError("KafkaProducerStage expects a list of records, got %r"
                             % type(records).__name__)
        factory = self.client_factory or self._default_factory()
        try:
            producer = factory({"bootstrap.servers": self.bootstrap,
                                "client.id": "component-pipeline",
                                "message.timeout.ms": int(self.flush_timeout * 1000)})
        except StageError:
            raise
        except Exception as exc:
            raise StageError(
                "could not create a Kafka producer for %s (%s: %s). Is the broker "
                "running? From the project folder:  cd docker\\kafka  then  "
                "docker compose up -d" % (self.bootstrap, type(exc).__name__, str(exc)[:160])
            ) from exc

        errors: list = []

        def on_delivery(error, message) -> None:
            if error is not None:
                errors.append(error)

        try:
            for record in records:
                key = record.get(self.key_field) if isinstance(record, dict) else None
                producer.produce(
                    self.topic,
                    key=str(key).encode("utf-8") if key is not None else None,
                    value=json.dumps(record, ensure_ascii=False).encode("utf-8"),
                    on_delivery=on_delivery,
                )
                producer.poll(0)
            undelivered = producer.flush(self.flush_timeout)
        except StageError:
            raise
        except Exception as exc:
            raise StageError(
                "publishing to %s failed (%s: %s). Is the broker up, and is the topic "
                "%s writable?" % (self.bootstrap, type(exc).__name__, str(exc)[:160], self.topic)
            ) from exc

        if undelivered:
            raise StageError(
                "%d messages were still queued after %.0fs on topic %s at %s. Is the "
                "broker running? From the project folder:  cd docker\\kafka  then  "
                "docker compose up -d" % (undelivered, self.flush_timeout, self.topic,
                                          self.bootstrap))
        if errors:
            raise StageError(
                "Kafka reported %d delivery errors on topic %s at %s, first: %s. Is the "
                "broker running? From the project folder:  cd docker\\kafka  then  "
                "docker compose up -d" % (len(errors), self.topic, self.bootstrap, errors[0]))
        self.published = len(records)
        self.log.info("published %d messages to %s", self.published, self.topic)
        return records

    def summary(self):
        return "published %d messages to %s at %s" % (self.published, self.topic, self.bootstrap)


class KafkaConsumerStage(BaseStage):
    """Read the messages back and return them as records.

    It stops when it has `max_messages`, or when the topic has been quiet for
    `idle_timeout` seconds after the last message. Both limits exist so a run cannot
    hang: an empty topic ends in an error instead of an empty clean layer.
    """

    name = "kafka_consumer"

    def __init__(
        self,
        bootstrap: str = DEFAULT_BOOTSTRAP,
        topic: str = "components-raw",
        group_id: str = "component-pipeline",
        client_factory: Optional[Callable[..., Any]] = None,
        idle_timeout: float = 5.0,
        max_messages: Optional[int] = None,
        max_seconds: float = 120.0,
        poll_timeout: float = 0.5,
    ) -> None:
        super().__init__()
        self.bootstrap = bootstrap
        self.topic = topic
        self.group_id = group_id
        self.client_factory = client_factory
        self.idle_timeout = float(idle_timeout)
        self.max_messages = int(max_messages) if max_messages else None
        self.max_seconds = float(max_seconds)
        self.poll_timeout = float(poll_timeout)
        self.records_read = 0
        self.skipped = 0

    def _default_factory(self):
        try:
            from confluent_kafka import Consumer
        except ImportError as exc:
            raise _missing_driver(exc) from exc
        return Consumer

    def _message_record(self, message) -> Optional[dict]:
        error = message.error()
        if error:
            self.log.warning("skipped one message: %s", error)
            return None
        try:
            record = json.loads(message.value())
        except (TypeError, ValueError):
            self.log.warning("skipped one message: not JSON")
            return None
        return record if isinstance(record, dict) else None

    def run(self, data: None = None) -> list:
        factory = self.client_factory or self._default_factory()
        try:
            consumer = factory({"bootstrap.servers": self.bootstrap,
                                "group.id": self.group_id,
                                "auto.offset.reset": "earliest",
                                "enable.auto.commit": False})
            consumer.subscribe([self.topic])
        except StageError:
            raise
        except Exception as exc:
            raise StageError(
                "could not create a Kafka consumer for %s (%s: %s). Is the broker "
                "running? From the project folder:  cd docker\\kafka  then  "
                "docker compose up -d" % (self.bootstrap, type(exc).__name__, str(exc)[:160])
            ) from exc

        records: list = []
        started = time.monotonic()
        last_message = started
        try:
            while True:
                if self.max_messages and len(records) >= self.max_messages:
                    break
                if time.monotonic() - started > self.max_seconds:
                    break
                message = consumer.poll(self.poll_timeout)
                if message is None:
                    quiet = time.monotonic() - last_message
                    if records and quiet >= self.idle_timeout:
                        break
                    continue
                record = self._message_record(message)
                if record is None:
                    self.skipped += 1
                    continue
                records.append(record)
                last_message = time.monotonic()
            consumer.commit(asynchronous=False)
        except StageError:
            raise
        except Exception as exc:
            raise StageError("reading from topic %s failed (%s: %s)"
                             % (self.topic, type(exc).__name__, str(exc)[:160])) from exc
        finally:
            consumer.close()

        if not records:
            raise StageError(
                "no messages arrived on topic %s within %.0fs (group %s). Did the "
                "producer run in this same run, and does the topic name match?"
                % (self.topic, self.max_seconds, self.group_id))
        self.records_read = len(records)
        self.log.info("read %d messages from %s (%d skipped)",
                      self.records_read, self.topic, self.skipped)
        return records

    def summary(self):
        note = "read %d messages from %s" % (self.records_read, self.topic)
        if self.skipped:
            note += " (%d skipped)" % self.skipped
        return note
