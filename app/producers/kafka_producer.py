import json
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError

from app.config import settings


def get_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
        retries=3,
    )


def send_event(event_type: str, payload: dict, key: str | None = None) -> dict:
    producer = get_producer()
    message = {
        "event_type": event_type,
        "payload": payload,
        "sent_at": time.time(),
    }
    try:
        future = producer.send(settings.kafka_topic, value=message, key=key or event_type)
        record = future.get(timeout=10)
        producer.flush()
        return {
            "topic": record.topic,
            "partition": record.partition,
            "offset": record.offset,
            "sent_at": message["sent_at"],
        }
    except KafkaError as exc:
        raise RuntimeError(f"Kafka send failed: {exc}") from exc
    finally:
        producer.close()
