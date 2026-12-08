import asyncio
import json
import os
import logging
from contextlib import asynccontextmanager
from datetime import date, datetime
from typing import Optional

import redis.asyncio as redis
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ValidationError

REDIS_HOST = os.getenv("REDIS_HOST", "redis")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_PASSWORD = os.getenv("REDIS_PASSWORD")
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

# Must match the keys written by clickhouse_flights_loader.py
REDIS_INDEX_KEY = "flights:index"
REDIS_CHANNEL = "flights:updates"

logger = logging.getLogger("flights-api")


class FlightRecord(BaseModel):
    flight_date: date
    flight_status: Optional[str] = None
    flight_number: Optional[str] = None
    flight_iata: str
    flight_icao: Optional[str] = None
    airline_name: Optional[str] = None
    airline_iata: Optional[str] = None
    airline_icao: Optional[str] = None

    dep_airport: Optional[str] = None
    dep_timezone: Optional[str] = None
    dep_iata: Optional[str] = None
    dep_icao: Optional[str] = None
    dep_scheduled: datetime
    dep_estimated: Optional[datetime] = None
    dep_actual: Optional[datetime] = None

    arr_airport: Optional[str] = None
    arr_timezone: Optional[str] = None
    arr_iata: Optional[str] = None
    arr_icao: Optional[str] = None
    arr_scheduled: Optional[datetime] = None
    arr_estimated: Optional[datetime] = None
    arr_actual: Optional[datetime] = None

    kafka_partition: Optional[int] = None
    kafka_offset: Optional[int] = None
    ingested_at: Optional[datetime] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.redis = redis.Redis(
        host=REDIS_HOST,
        port=REDIS_PORT,
        password=REDIS_PASSWORD,
        db=REDIS_DB,
        decode_responses=True,
    )
    yield
    await app.state.redis.aclose()


app = FastAPI(
    title="Airport Flights API",
    description="Live flight statuses and real-time batch notifications served from Redis.",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


def get_redis(request: Request) -> redis.Redis:
    return request.app.state.redis


def _parse_flight(row: dict) -> Optional[FlightRecord]:
    try:
        return FlightRecord.model_validate(row)
    except ValidationError:
        logger.exception("Skipping malformed flight record: %s", row)
        return None


async def _fetch_flights_by_keys(r: redis.Redis, keys: list[str]) -> list[FlightRecord]:
    if not keys:
        return []

    async with r.pipeline(transaction=False) as pipe:
        for key in keys:
            pipe.hgetall(key)
        rows = await pipe.execute()

    flights = [_parse_flight(row) for row in rows if row]
    return [f for f in flights if f is not None]


@app.get("/health")
async def health(r: redis.Redis = Depends(get_redis)):
    try:
        await r.ping()
        total_indexed = await r.zcard(REDIS_INDEX_KEY)
    except redis.RedisError as exc:
        raise HTTPException(status_code=503, detail=f"Redis unavailable: {exc}")
    return {"status": "ok", "indexed_flights": total_indexed}


@app.get("/flights", response_model=list[FlightRecord])
async def list_flights(
    status: Optional[str] = Query(None, description="Filter by flight_status (e.g., active, scheduled, landed)"),
    dep_iata: Optional[str] = Query(None, description="Filter by departure airport IATA code"),
    arr_iata: Optional[str] = Query(None, description="Filter by arrival airport IATA code"),
    airline_iata: Optional[str] = Query(None, description="Filter by airline IATA code"),
    limit: int = Query(100, ge=1, le=1000),
    r: redis.Redis = Depends(get_redis),
):
    """Return flights sorted by scheduled departure time (newest/upcoming first)."""
    # Fetch candidate keys from the sorted set (descending by dep_scheduled epoch)
    keys = await r.zrevrange(REDIS_INDEX_KEY, 0, -1)
    flights = await _fetch_flights_by_keys(r, keys)

    # Apply optional dashboard filters
    if status:
        flights = [f for f in flights if (f.flight_status or "").lower() == status.lower()]
    if dep_iata:
        flights = [f for f in flights if (f.dep_iata or "").upper() == dep_iata.upper()]
    if arr_iata:
        flights = [f for f in flights if (f.arr_iata or "").upper() == arr_iata.upper()]
    if airline_iata:
        flights = [f for f in flights if (f.airline_iata or "").upper() == airline_iata.upper()]

    return flights[:limit]


@app.get("/flights/{flight_iata}", response_model=list[FlightRecord])
async def get_flight_by_iata(
    flight_iata: str,
    flight_date: Optional[date] = Query(None, description="Optional YYYY-MM-DD filter"),
    r: redis.Redis = Depends(get_redis),
):
    """Look up all cached legs/dates for a specific flight IATA code (e.g., KQ100)."""
    target_iata = flight_iata.upper()
    date_part = flight_date.isoformat() if flight_date else "*"
    pattern = f"flight:{date_part}:{target_iata}:*"

    keys = [key async for key in r.scan_iter(match=pattern, count=200)]
    flights = await _fetch_flights_by_keys(r, keys)

    if not flights:
        raise HTTPException(
            status_code=404,
            detail=f"No flights found for {target_iata}",
        )

    return sorted(flights, key=lambda f: f.dep_scheduled, reverse=True)


@app.get("/flights/stream/updates")
async def stream_flight_updates(request: Request, r: redis.Redis = Depends(get_redis)):
    """
    Server-Sent Events (SSE) endpoint subscribed to `flights:updates`.
    Notifies the frontend immediately whenever PySpark commits a new micro-batch.
    """
    async def event_generator():
        pubsub = r.pubsub()
        await pubsub.subscribe(REDIS_CHANNEL)
        try:
            while True:
                if await request.is_disconnected():
                    break
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message and message["type"] == "message":
                    payload = json.dumps({"batch_id": message["data"]})
                    yield f"event: batch_update\ndata: {payload}\n\n"
                else:
                    # Keep-alive comment so proxies/browsers don't drop idle SSE connections
                    yield ": keep-alive\n\n"
                await asyncio.sleep(0.5)
        finally:
            await pubsub.unsubscribe(REDIS_CHANNEL)
            await pubsub.aclose()

    return StreamingResponse(event_generator(), media_type="text/event-stream")