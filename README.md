# event-bridge

Демонстрация event-driven pipeline с Kafka и RabbitMQ. События отправляются через REST API, доставляются консьюмерами и сохраняются в PostgreSQL. Эндпоинт `/api/events/compare` измеряет latency обоих брокеров в одном запросе.

## Архитектура

```mermaid
flowchart LR
    Client -->|POST /api/kafka/send| KP[Kafka Producer]
    Client -->|POST /api/rabbitmq/send| RP[RabbitMQ Producer]
    Client -->|POST /api/events/compare| KP & RP

    KP -->|topic: events| Kafka
    RP -->|exchange: events\nrouting_key: event| RabbitMQ

    Kafka -->|consumer thread| KC[Kafka Consumer]
    RabbitMQ -->|consumer thread| RC[RabbitMQ Consumer]

    KC -->|INSERT source=kafka| PG[(PostgreSQL)]
    RC -->|INSERT source=rabbitmq| PG

    Client -->|GET /api/kafka/events| PG
    Client -->|GET /api/rabbitmq/events| PG
```

## Стек

| Компонент   | Технология                        |
|-------------|-----------------------------------|
| API         | FastAPI + Python 3.11             |
| Kafka       | confluentinc/cp-kafka:7.6.0       |
| RabbitMQ    | rabbitmq:3.13-management          |
| База данных | PostgreSQL 16 + SQLAlchemy 2      |
| Миграции    | Alembic                           |
| Линтер      | ruff                              |
| Тесты       | pytest                            |
| Контейнеры  | Docker Compose                    |

## Структура

```
event-bridge/
├── app/
│   ├── api/
│   │   ├── kafka.py         # POST /api/kafka/send, GET /api/kafka/events
│   │   ├── rabbitmq.py      # POST /api/rabbitmq/send, GET /api/rabbitmq/events
│   │   └── events.py        # POST /api/events/compare
│   ├── consumers/
│   │   ├── kafka_consumer.py    # daemon thread, auto-restart on error
│   │   └── rabbitmq_consumer.py # daemon thread, manual ack/nack
│   ├── producers/
│   │   ├── kafka_producer.py    # send with key, acks=all
│   │   └── rabbitmq_producer.py # direct exchange, durable queue
│   ├── models/
│   │   └── event.py         # SQLAlchemy модель Event
│   ├── config.py
│   ├── database.py
│   └── main.py
├── migrations/
│   └── versions/
│       └── 0001_create_events_table.py
├── tests/
│   ├── test_kafka.py
│   └── test_rabbitmq.py
├── .github/workflows/ci.yml
├── docker-compose.yml
├── .env.example
└── README.md
```

## Запуск

```bash
git clone <repo-url>
cd event-bridge

cp .env.example .env

docker-compose up --build
```

После старта применить миграции:

```bash
docker-compose exec app alembic upgrade head
```

Сервисы:

| Сервис        | URL                         |
|---------------|-----------------------------|
| API + Swagger | http://localhost:8000/docs  |
| RabbitMQ UI   | http://localhost:15672       |
| PostgreSQL    | localhost:5432               |
| Kafka         | localhost:29092              |

## API — примеры curl

### Отправить событие в Kafka

```bash
curl -X POST http://localhost:8000/api/kafka/send \
  -H "Content-Type: application/json" \
  -d '{"event_type": "user.registered", "payload": {"user_id": 42}}'
```

### Отправить событие в RabbitMQ

```bash
curl -X POST http://localhost:8000/api/rabbitmq/send \
  -H "Content-Type: application/json" \
  -d '{"event_type": "order.created", "payload": {"order_id": 7}}'
```

### Сравнить latency

```bash
curl -X POST http://localhost:8000/api/events/compare \
  -H "Content-Type: application/json" \
  -d '{"event_type": "benchmark", "payload": {"test": true}}'
```

Ответ:

```json
{
  "kafka":    {"status": "ok", "latency_ms": 12.4, "topic": "events", "partition": 0, "offset": 5},
  "rabbitmq": {"status": "ok", "latency_ms": 4.1,  "exchange": "events", "routing_key": "event"},
  "summary":  {"faster": "rabbitmq", "diff_ms": 8.3}
}
```

### Получить последние события из Kafka

```bash
curl http://localhost:8000/api/kafka/events?limit=10
```

### Получить последние события из RabbitMQ

```bash
curl http://localhost:8000/api/rabbitmq/events?limit=10
```

## Kafka vs RabbitMQ — когда что использовать

| Критерий              | Kafka                                      | RabbitMQ                                  |
|-----------------------|--------------------------------------------|-------------------------------------------|
| Модель доставки       | Pull (консьюмер тянет сам)                 | Push (брокер пушит консьюмеру)            |
| Хранение сообщений    | Персистентный лог, retention по времени    | Сообщение удаляется после ack             |
| Пропускная способность| Миллионы сообщений в секунду               | Десятки тысяч в секунду                   |
| Latency               | Выше (батчинг, репликация)                 | Ниже (прямая доставка)                    |
| Повторная обработка   | Да — перемотка offset                      | Нет (только dead-letter queue)            |
| Маршрутизация         | По топику и партиции                       | Flexible: direct, fanout, topic, headers  |
| Порядок сообщений     | В рамках партиции                          | В рамках очереди (FIFO)                   |
| Когда выбирать        | Event sourcing, аналитика, аудит, стриминг | Task queues, RPC, сложная маршрутизация   |

## CI

GitHub Actions запускается на каждый push/PR в `main`:
- `ruff check` — линтинг
- `pytest tests/` — юнит-тесты

## Переменные окружения

Все переменные описаны в `.env.example`. Для локального запуска скопируй в `.env` — значения по умолчанию работают с docker-compose.
