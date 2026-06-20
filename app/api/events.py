import time

from fastapi import APIRouter
from pydantic import BaseModel

from app.producers import kafka_producer, rabbitmq_producer

router = APIRouter(prefix="/api/events", tags=["events"])


class CompareRequest(BaseModel):
    event_type: str = "benchmark"
    payload: dict = {"test": True}


@router.post("/compare")
async def compare_latency(body: CompareRequest):
    results = {}

    t0 = time.perf_counter()
    try:
        kafka_result = kafka_producer.send_event(body.event_type, body.payload)
        results["kafka"] = {
            "status": "ok",
            "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
            "topic": kafka_result["topic"],
            "partition": kafka_result["partition"],
            "offset": kafka_result["offset"],
        }
    except RuntimeError as exc:
        results["kafka"] = {"status": "error", "detail": str(exc)}

    t0 = time.perf_counter()
    try:
        rmq_result = rabbitmq_producer.send_event(body.event_type, body.payload)
        results["rabbitmq"] = {
            "status": "ok",
            "latency_ms": round((time.perf_counter() - t0) * 1000, 2),
            "exchange": rmq_result["exchange"],
            "routing_key": rmq_result["routing_key"],
        }
    except RuntimeError as exc:
        results["rabbitmq"] = {"status": "error", "detail": str(exc)}

    if results.get("kafka", {}).get("status") == "ok" and results.get("rabbitmq", {}).get("status") == "ok":
        kafka_ms = results["kafka"]["latency_ms"]
        rmq_ms = results["rabbitmq"]["latency_ms"]
        faster = "kafka" if kafka_ms < rmq_ms else "rabbitmq"
        diff = round(abs(kafka_ms - rmq_ms), 2)
        results["summary"] = {"faster": faster, "diff_ms": diff}

    return results
