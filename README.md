# event-bridge

Демонстрация event-driven pipeline с Kafka и RabbitMQ. События генерируются через REST API, доставляются консьюмерами и сохраняются в PostgreSQL. Финальный эндпоинт сравнивает latency между двумя брокерами.

## Стек

| Компонент   | Технология                        |
|-------------|-----------------------------------|
| API         | FastAPI + Python 3.11             |
| Kafka       | confluentinc/cp-kafka:7.6.0       |
| RabbitMQ    | rabbitmq:3.13-management          |
| База данных | PostgreSQL 16 + SQLAlchemy 2      |
| Миграции    | Alembic                           |
| Контейнеры  | Docker Compose                    |

## Структура

```
event-bridge/
├── app/
│   ├── api/            # FastAPI роутеры
│   ├── consumers/      # Kafka и RabbitMQ консьюмеры
│   ├── producers/      # Kafka и RabbitMQ продюсеры
│   ├── models/         # SQLAlchemy модели
│   ├── config.py
│   ├── database.py
│   └── main.py
├── migrations/         # Alembic миграции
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

Сервисы после запуска:

| Сервис            | URL                          |
|-------------------|------------------------------|
| API + Swagger     | http://localhost:8000/docs   |
| RabbitMQ UI       | http://localhost:15672        |
| PostgreSQL        | localhost:5432                |
| Kafka             | localhost:29092               |

## Миграции

```bash
# применить миграции (запускается автоматически при старте app)
docker-compose exec app alembic upgrade head
```

## Переменные окружения

Все переменные описаны в `.env.example`. Для локального запуска скопируй в `.env` — значения по умолчанию работают с docker-compose.
