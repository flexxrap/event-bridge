import json
import logging
import threading
import time
from datetime import datetime, timezone

import pika
from pika.exceptions import AMQPError

from app.config import settings

_logger = logging.getLogger("rabbitmq_consumer")


def _save_event(event_type: str, payload: dict) -> None:
    import asyncio

    from sqlalchemy import text

    from app.database import async_session

    async def _insert():
        async with async_session() as session:
            await session.execute(
                text(
                    "INSERT INTO events (source, event_type, payload, processed_at) "
                    "VALUES (:source, :event_type, :payload, :processed_at)"
                ),
                {
                    "source": "rabbitmq",
                    "event_type": event_type,
                    "payload": json.dumps(payload),
                    "processed_at": datetime.now(timezone.utc),
                },
            )
            await session.commit()

    asyncio.run(_insert())


def _on_message(channel, method, properties, body: bytes) -> None:
    try:
        data = json.loads(body.decode("utf-8"))
        _save_event(data.get("event_type", "unknown"), data.get("payload", {}))
        channel.basic_ack(delivery_tag=method.delivery_tag)
        _logger.info("RabbitMQ event saved: tag=%s", method.delivery_tag)
    except Exception as exc:
        _logger.error("Failed to save RabbitMQ event: %s", exc)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


def _run_consumer() -> None:
    while True:
        try:
            credentials = pika.PlainCredentials(settings.rabbitmq_user, settings.rabbitmq_password)
            params = pika.ConnectionParameters(
                host=settings.rabbitmq_host,
                port=settings.rabbitmq_port,
                credentials=credentials,
                connection_attempts=3,
                retry_delay=2,
            )
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.exchange_declare(
                exchange=settings.rabbitmq_exchange,
                exchange_type="direct",
                durable=True,
            )
            channel.queue_declare(queue=settings.rabbitmq_queue, durable=True)
            channel.queue_bind(
                queue=settings.rabbitmq_queue,
                exchange=settings.rabbitmq_exchange,
                routing_key=settings.rabbitmq_routing_key,
            )
            channel.basic_qos(prefetch_count=1)
            channel.basic_consume(queue=settings.rabbitmq_queue, on_message_callback=_on_message)
            _logger.info("RabbitMQ consumer started")
            channel.start_consuming()
        except AMQPError as exc:
            _logger.error("RabbitMQ consumer error: %s — retrying in 5s", exc)
            time.sleep(5)


def start_rabbitmq_consumer() -> None:
    thread = threading.Thread(target=_run_consumer, daemon=True)
    thread.start()
