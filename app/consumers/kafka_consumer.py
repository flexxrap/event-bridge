import json
import logging
import threading
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer
from kafka.errors import KafkaError

from app.config import settings

_logger = logging.getLogger("kafka_consumer")


def _save_event(event_type: str, payload: dict) -> None:
    import asyncio

    from sqlalchemy import text

    from app.config import settings as s
    from app.database import async_session

    async def _insert():
        async with async_session() as session:
            await session.execute(
                text(
                    "INSERT INTO events (source, event_type, payload, processed_at) "
                    "VALUES (:source, :event_type, :payload, :processed_at)"
                ),
                {
                    "source": "kafka",
                    "event_type": event_type,
                    "payload": json.dumps(payload),
                    "processed_at": datetime.now(timezone.utc),
                },
            )
            await session.commit()

    asyncio.run(_insert())


def _run_consumer() -> None:
    while True:
        try:
            consumer = KafkaConsumer(
                settings.kafka_topic,
                bootstrap_servers=settings.kafka_bootstrap_servers,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                group_id="event-bridge-group",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )
            _logger.info("Kafka consumer started")
            for message in consumer:
                try:
                    data = message.value
                    _save_event(data.get("event_type", "unknown"), data.get("payload", {}))
                    _logger.info("Kafka event saved: offset=%s", message.offset)
                except Exception as exc:
                    _logger.error("Failed to save Kafka event: %s", exc)
        except KafkaError as exc:
            _logger.error("Kafka consumer error: %s — retrying in 5s", exc)
            time.sleep(5)


def start_kafka_consumer() -> None:
    thread = threading.Thread(target=_run_consumer, daemon=True)
    thread.start()
