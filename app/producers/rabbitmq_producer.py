import json
import time

import pika
from pika.exceptions import AMQPError

from app.config import settings


def _get_connection() -> pika.BlockingConnection:
    credentials = pika.PlainCredentials(settings.rabbitmq_user, settings.rabbitmq_password)
    params = pika.ConnectionParameters(
        host=settings.rabbitmq_host,
        port=settings.rabbitmq_port,
        credentials=credentials,
        connection_attempts=3,
        retry_delay=2,
    )
    return pika.BlockingConnection(params)


def send_event(event_type: str, payload: dict) -> dict:
    message = {
        "event_type": event_type,
        "payload": payload,
        "sent_at": time.time(),
    }
    try:
        connection = _get_connection()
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
        channel.basic_publish(
            exchange=settings.rabbitmq_exchange,
            routing_key=settings.rabbitmq_routing_key,
            body=json.dumps(message).encode("utf-8"),
            properties=pika.BasicProperties(
                delivery_mode=2,
                content_type="application/json",
            ),
        )
        connection.close()
        return {
            "exchange": settings.rabbitmq_exchange,
            "routing_key": settings.rabbitmq_routing_key,
            "queue": settings.rabbitmq_queue,
            "sent_at": message["sent_at"],
        }
    except AMQPError as exc:
        raise RuntimeError(f"RabbitMQ send failed: {exc}") from exc
