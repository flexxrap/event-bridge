from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
from sqlalchemy import select, text

from app.database import async_session
from app.models.event import Event
from app.producers import kafka_producer

router = APIRouter(prefix="/api/kafka", tags=["kafka"])


class SendRequest(BaseModel):
    event_type: str
    payload: dict
    key: str | None = None


@router.post("/send")
async def send_kafka_event(body: SendRequest):
    try:
        result = kafka_producer.send_event(body.event_type, body.payload, body.key)
        return {"status": "sent", **result}
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc))


@router.get("/events")
async def get_kafka_events(limit: int = 20):
    async with async_session() as session:
        rows = await session.execute(
            select(Event)
            .where(Event.source == "kafka")
            .order_by(Event.created_at.desc())
            .limit(limit)
        )
        events = rows.scalars().all()
    return [
        {
            "id": e.id,
            "event_type": e.event_type,
            "payload": e.payload,
            "created_at": e.created_at,
            "processed_at": e.processed_at,
        }
        for e in events
    ]
