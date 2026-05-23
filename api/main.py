import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import List

import redis.asyncio as redis
import requests
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse

MEILI_HOST = os.getenv("MEILI_HOST", "http://meilisearch:7700").rstrip("/")
MEILI_MASTER_KEY = os.getenv("MEILI_MASTER_KEY", "masterKey123")
MEILI_INDEX = os.getenv("MEILI_INDEX", "products")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")

STATIC_DIR = Path(__file__).parent / "static"

subscribers: List[asyncio.Queue] = []
redis_client: redis.Redis | None = None
redis_listener_task: asyncio.Task | None = None


def meili_headers() -> dict:
    return {
        "Authorization": f"Bearer {MEILI_MASTER_KEY}",
        "Content-Type": "application/json",
    }


async def redis_listener() -> None:
    assert redis_client is not None
    pubsub = redis_client.pubsub()
    await pubsub.subscribe("cdc_events")

    while True:
        msg = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
        if not msg:
            await asyncio.sleep(0.1)
            continue

        data = msg.get("data")
        if isinstance(data, bytes):
            text = data.decode("utf-8")
        else:
            text = str(data)

        for q in list(subscribers):
            await q.put(text)


@asynccontextmanager
async def lifespan(_: FastAPI):
    global redis_client, redis_listener_task
    redis_client = redis.from_url(REDIS_URL)
    redis_listener_task = asyncio.create_task(redis_listener())
    yield
    if redis_listener_task:
        redis_listener_task.cancel()
    if redis_client:
        await redis_client.close()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "timestamp": datetime.now(timezone.utc).isoformat()}


@app.get("/")
def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/api/search")
def search(
    q: str = Query(default=""),
    category: str = Query(default=""),
    in_stock: str = Query(default=""),
):
    filters = []
    if category:
        filters.append(f'category = "{category}"')
    if in_stock.lower() in ("true", "false"):
        filters.append(f"in_stock = {in_stock.lower()}")

    payload = {
        "q": q,
        "limit": 25,
    }
    if filters:
        payload["filter"] = " AND ".join(filters)

    resp = requests.post(
        f"{MEILI_HOST}/indexes/{MEILI_INDEX}/search",
        headers=meili_headers(),
        data=json.dumps(payload),
        timeout=10,
    )
    resp.raise_for_status()
    body = resp.json()

    return JSONResponse(
        {
            "hits": body.get("hits", []),
            "estimatedTotalHits": body.get("estimatedTotalHits", 0),
        }
    )


@app.get("/api/cdc-stream")
async def cdc_stream():
    queue: asyncio.Queue = asyncio.Queue()
    subscribers.append(queue)

    async def event_generator():
        try:
            while True:
                try:
                    msg = await asyncio.wait_for(queue.get(), timeout=15)
                    yield f"event: cdc_event\ndata: {msg}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            if queue in subscribers:
                subscribers.remove(queue)

    headers = {
        "Cache-Control": "no-cache",
        "Connection": "keep-alive",
        "Content-Type": "text/event-stream",
    }
    return StreamingResponse(event_generator(), headers=headers, media_type="text/event-stream")
