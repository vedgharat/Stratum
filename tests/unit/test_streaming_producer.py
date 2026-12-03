import json
from types import SimpleNamespace

import pytest
from kafka.errors import KafkaError

from ingestion.streaming import producer


class Broker:
    def __init__(self, error=None):
        self.error = error
        self.attempts = []
        self.acknowledged = []
        self.closed = False

    def connect(self, **config):
        self.config = config
        return self

    def send(self, topic, *, key, value):
        wire_message = (
            topic,
            self.config["key_serializer"](key),
            self.config["value_serializer"](value),
        )
        self.attempts.append(wire_message)

        def acknowledge(*, timeout):
            if self.error:
                raise self.error
            self.acknowledged.append(wire_message)

        return SimpleNamespace(get=acknowledge)

    def flush(self, *, timeout):
        # Kafka's flush waits for completion, which can include failed sends.
        pass

    def close(self, **_):
        self.closed = True


def test_producer_reports_asynchronous_delivery_failure(monkeypatch):
    broker = Broker(KafkaError("broker rejected record"))
    monkeypatch.setattr(producer, "KafkaProducer", broker.connect)

    with pytest.raises(KafkaError, match="broker rejected record"):
        producer.produce_taxi_events("localhost:9092", "trips", count=1, rate_per_sec=0)

    assert len(broker.attempts) == 1
    assert broker.closed


def test_producer_replays_same_seed_as_identical_wire_messages(monkeypatch):
    broker = Broker()
    monkeypatch.setattr(producer, "KafkaProducer", broker.connect)
    kwargs = dict(
        count=3,
        rate_per_sec=0,
        duplicate_rate=0,
        malformed_rate=0,
        late_rate=0,
        schema_drift_rate=1,
    )

    assert producer.produce_taxi_events("localhost:9092", "trips", **kwargs) == {
        "sent": 3,
        "malformed_injected": 0,
    }
    producer.produce_taxi_events("localhost:9092", "trips", **kwargs)

    assert broker.acknowledged == broker.attempts
    assert broker.attempts[:3] == broker.attempts[3:]
    topic, key, value = broker.acknowledged[0]
    envelope = json.loads(value)
    assert topic == "trips"
    assert key == envelope["event_id"].encode()
    assert envelope["schema_version"] == "1.1.0"
    assert envelope["event_ts"] == envelope["payload"]["tpep_pickup_datetime"]


def test_producer_injects_unparseable_json_with_a_kafka_key(monkeypatch):
    broker = Broker()
    monkeypatch.setattr(producer, "KafkaProducer", broker.connect)

    assert producer.produce_taxi_events(
        "localhost:9092", "trips", count=1, rate_per_sec=0, malformed_rate=1
    ) == {"sent": 1, "malformed_injected": 1}

    _, key, value = broker.acknowledged[0]
    assert key
    with pytest.raises(json.JSONDecodeError):
        json.loads(value)
