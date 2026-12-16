from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field
from pathlib import Path
from contextlib import asynccontextmanager, suppress
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from aiokafka.errors import KafkaError
from fastapi.responses import FileResponse
from redis.asyncio import Redis
from fastapi.staticfiles import StaticFiles

import asyncio

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "hedwig-messages"
REDIS_URL = "redis://localhost:6379"
REDIS_HISTORY_KEY = "hedwig:messages"
HISTORY_LIMIT = 50

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with (
        AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS
        ) as producer,
        AIOKafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id="hedwig-delivery",
            auto_offset_reset="earliest",
            enable_auto_commit=False
        ) as consumer,
        Redis.from_url(
            REDIS_URL,
            decode_responses=True
        ) as redis
    ):
        await redis.ping()

        app.state.producer = producer
        app.state.redis = redis

        consumer_task = asyncio.create_task(
            consume_messages(consumer, redis)
        )

        try:
            yield
        finally:
            consumer_task.cancel()

            with suppress(asyncio.CancelledError):
                await consumer_task

app = FastAPI(lifespan=lifespan)

app.mount(
    "/static",
    StaticFiles(directory=Path(__file__).with_name("static")),
    name="static"
)

@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}

class MessageInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    sender: str = Field(min_length=1, max_length=40)
    text: str = Field(min_length=1, max_length=500)


class Message(MessageInput):
    id: str


@app.post("/messages", status_code=202)
async def create_message(body: MessageInput, request: Request) -> Message:
    message = Message(
        id=str(uuid4()),
        sender=body.sender,
        text=body.text
    )

    try:
        await request.app.state.producer.send_and_wait(
            KAFKA_TOPIC,
            message.model_dump_json().encode("utf-8")
        )
    except KafkaError as error:
        raise HTTPException(
            status_code=503,
            detail="Could not publish message to Kafka"
        ) from error

    return message

@app.get("/messages")
async def list_messages(request: Request) -> list[Message]:
    records = await request.app.state.redis.lrange(
        REDIS_HISTORY_KEY, 0, -1
    )

    return [
        Message.model_validate_json(record)
        for record in records
    ]
@app.get("/")
def home() -> FileResponse:
    return FileResponse(Path(__file__).with_name("index.html"))

connections: set[WebSocket] = set()

async def broadcast_message(message: Message):
    for connection in tuple(connections):
        try:
            await connection.send_json(message.model_dump())
        except (WebSocketDisconnect, RuntimeError):
            connections.discard(connection)

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    connections.add(websocket)

    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        connections.discard(websocket)
        
async def consume_messages(
    consumer: AIOKafkaConsumer,
    redis: Redis
):
    async for record in consumer:
        message = Message.model_validate_json(record.value)
        payload = message.model_dump_json()

        async with redis.pipeline(transaction=True) as pipe:
            pipe.lrem(REDIS_HISTORY_KEY, 0, payload)
            pipe.rpush(REDIS_HISTORY_KEY, payload)
            pipe.ltrim(REDIS_HISTORY_KEY, -HISTORY_LIMIT, -1)
            await pipe.execute()

        await broadcast_message(message)
        await consumer.commit()

        print(f"Consumed message {message.id} at offset {record.offset}")