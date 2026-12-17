"""Fakes for the Kafka stages: no broker, no network, no waiting.

KafkaProducerStage and KafkaConsumerStage both take a `client_factory`, so a test
hands them these objects and runs the real stage code. The fakes keep the API
surface the stages use: produce/poll/flush for the producer, subscribe/poll/commit/
close for the consumer, and value()/key()/error() on a message.
"""
from __future__ import annotations

import json
import time


class FakeMessage:
    def __init__(self, value=b"", key=None, error=None, topic="test-topic"):
        self._value = value
        self._key = key
        self._error = error
        self._topic = topic

    def value(self):
        return self._value

    def key(self):
        return self._key

    def error(self):
        return self._error

    def topic(self):
        return self._topic


class FakeProducer:
    """Keeps every produced message, and reports delivery the way librdkafka does."""

    def __init__(self, delivery_error=None, undelivered=0, fail_on_create=None):
        self.messages = []
        self.topics = []
        self.delivery_error = delivery_error
        self.undelivered = undelivered
        self.fail_on_create = fail_on_create
        self.flushed = 0

    def produce(self, topic, value=None, key=None, on_delivery=None):
        self.topics.append(topic)
        message = FakeMessage(value=value, key=key, topic=topic)
        self.messages.append(message)
        if on_delivery is not None:
            on_delivery(self.delivery_error, message)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        self.flushed += 1
        return self.undelivered


class FakeConsumer:
    """Replays a list of messages, then keeps returning None like an idle topic."""

    def __init__(self, messages=(), source=None, fail_on_create=None):
        self.source = source
        self.messages = list(messages)
        self.position = 0
        self.subscribed = []
        self.committed = 0
        self.closed = False
        self.fail_on_create = fail_on_create

    def subscribe(self, topics):
        self.subscribed = list(topics)
        if self.source is not None:
            self.messages = list(self.source())
        self.position = 0

    def poll(self, timeout=0.0):
        time.sleep(min(float(timeout or 0), 0.002))
        if self.position < len(self.messages):
            message = self.messages[self.position]
            self.position += 1
            return message
        return None

    def commit(self, asynchronous=False):
        self.committed += 1

    def close(self):
        self.closed = True


def producer_factory(producer):
    def factory(config):
        if producer.fail_on_create is not None:
            raise producer.fail_on_create
        producer.config = dict(config)
        return producer

    return factory


def consumer_factory(consumer):
    def factory(config):
        if consumer.fail_on_create is not None:
            raise consumer.fail_on_create
        consumer.config = dict(config)
        return consumer

    return factory


def message_from_record(record):
    """A message that carries a record the way the producer would have sent it."""
    return FakeMessage(value=json.dumps(record, ensure_ascii=False).encode("utf-8"),
                       key=str(record.get("part_number", "")).encode("utf-8"))
