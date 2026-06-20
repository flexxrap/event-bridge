from unittest.mock import MagicMock, patch

import pytest


def test_send_event_returns_metadata():
    mock_channel = MagicMock()
    mock_connection = MagicMock()
    mock_connection.channel.return_value = mock_channel

    with patch("app.producers.rabbitmq_producer._get_connection", return_value=mock_connection):
        from app.producers.rabbitmq_producer import send_event

        result = send_event("test_event", {"key": "value"})

    assert result["exchange"] == "events"
    assert result["routing_key"] == "event"
    assert result["queue"] == "events_queue"
    assert "sent_at" in result
    mock_channel.basic_publish.assert_called_once()


def test_send_event_raises_on_amqp_error():
    from pika.exceptions import AMQPError

    with patch(
        "app.producers.rabbitmq_producer._get_connection",
        side_effect=AMQPError("connection refused"),
    ):
        from app.producers.rabbitmq_producer import send_event

        with pytest.raises(RuntimeError, match="RabbitMQ send failed"):
            send_event("test_event", {})


def test_on_message_acks_on_success():
    from app.consumers.rabbitmq_consumer import _on_message

    mock_channel = MagicMock()
    mock_method = MagicMock()
    mock_method.delivery_tag = 1

    body = b'{"event_type": "test", "payload": {"x": 1}}'

    with patch("app.consumers.rabbitmq_consumer._save_event") as mock_save:
        _on_message(mock_channel, mock_method, None, body)

    mock_save.assert_called_once_with("test", {"x": 1})
    mock_channel.basic_ack.assert_called_once_with(delivery_tag=1)


def test_on_message_nacks_on_failure():
    from app.consumers.rabbitmq_consumer import _on_message

    mock_channel = MagicMock()
    mock_method = MagicMock()
    mock_method.delivery_tag = 2

    body = b'{"event_type": "test", "payload": {}}'

    with patch("app.consumers.rabbitmq_consumer._save_event", side_effect=Exception("db error")):
        _on_message(mock_channel, mock_method, None, body)

    mock_channel.basic_nack.assert_called_once_with(delivery_tag=2, requeue=False)
