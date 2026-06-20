import time
from unittest.mock import MagicMock, patch

import pytest


def test_send_event_returns_metadata():
    mock_record = MagicMock()
    mock_record.topic = "events"
    mock_record.partition = 0
    mock_record.offset = 42

    mock_future = MagicMock()
    mock_future.get.return_value = mock_record

    mock_producer = MagicMock()
    mock_producer.send.return_value = mock_future

    with patch("app.producers.kafka_producer.get_producer", return_value=mock_producer):
        from app.producers.kafka_producer import send_event

        result = send_event("test_event", {"key": "value"}, key="test")

    assert result["topic"] == "events"
    assert result["partition"] == 0
    assert result["offset"] == 42
    assert "sent_at" in result


def test_send_event_raises_on_kafka_error():
    from kafka.errors import KafkaError

    mock_producer = MagicMock()
    mock_producer.send.side_effect = KafkaError("connection refused")

    with patch("app.producers.kafka_producer.get_producer", return_value=mock_producer):
        from app.producers.kafka_producer import send_event

        with pytest.raises(RuntimeError, match="Kafka send failed"):
            send_event("test_event", {})
