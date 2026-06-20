import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api import kafka as kafka_router
from app.consumers.kafka_consumer import start_kafka_consumer

logging.basicConfig(level=logging.INFO)


@asynccontextmanager
async def lifespan(app: FastAPI):
    start_kafka_consumer()
    yield


app = FastAPI(title="Event Bridge", version="1.0.0", lifespan=lifespan)

app.include_router(kafka_router.router)


@app.get("/api/health")
async def health():
    return {"status": "ok"}
