from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pathlib import Path
from contextlib import asynccontextmanager
from aiokafka import AIOKafkaProducer, AIOKafkaConsumer
from aiokafka.errors import KafkaError
from aiokafka.structs import TopicPartition
from fastapi.responses import FileResponse
from redis.asyncio import Redis
from redis.exceptions import RedisError
from fastapi.staticfiles import StaticFiles

import asyncio
import logging
import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "hedwig-messages")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "hedwig-delivery")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
REDIS_HISTORY_KEY = os.getenv("REDIS_HISTORY_KEY", "hedwig:messages")
HISTORY_LIMIT = 50
logger = logging.getLogger("uvicorn.error")

@asynccontextmanager
async def lifespan(app: FastAPI):
    async with (
        AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS
        ) as producer,
        AIOKafkaConsumer(
            KAFKA_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=KAFKA_GROUP_ID,
            auto_offset_reset="earliest",
            enable_auto_commit=False
        ) as consumer,
        Redis.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2
        ) as redis
    ):
        await redis.ping()

        app.state.producer = producer
        app.state.redis = redis
        app.state.consumer_error = None

        consumer_task = asyncio.create_task(
            consume_messages(consumer, redis, app.state)
        )
        app.state.consumer_task = consumer_task
        consumer_task.add_done_callback(log_consumer_failure)

        try:
            yield
        finally:
            consumer_task.cancel()

            # A failed task has already been logged by its done callback.
            await asyncio.gather(consumer_task, return_exceptions=True)


def log_consumer_failure(task: asyncio.Task):
    if not task.cancelled() and task.exception() is not None:
        error = task.exception()
        logger.error("Message consumer stopped", exc_info=(type(error), error, error.__traceback__))

app = FastAPI(lifespan=lifespan)

app.mount(
    "/static",
    StaticFiles(directory=Path(__file__).with_name("static")),
    name="static"
)

@app.get("/health")
async def health(request: Request) -> dict[str, str]:
    state = request.app.state
    if state.consumer_task.done() or state.consumer_error:
        raise HTTPException(status_code=503, detail="Message consumer is not healthy")

    try:
        await asyncio.wait_for(state.redis.ping(), timeout=3)
    except (RedisError, TimeoutError) as error:
        raise HTTPException(status_code=503, detail="Redis is unavailable") from error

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
    try:
        records = await request.app.state.redis.lrange(
            REDIS_HISTORY_KEY, 0, -1
        )
    except RedisError as error:
        raise HTTPException(status_code=503, detail="Redis is unavailable") from error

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
        except (WebSocketDisconnect, RuntimeError, OSError):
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
    redis: Redis,
    state
):
    async for record in consumer:
        # Commit this record's next offset, not unrelated partitions.
        offsets = {TopicPartition(record.topic, record.partition): record.offset + 1}
        try:
            message = Message.model_validate_json(record.value)
        except ValidationError:
            logger.warning("Skipping invalid Kafka record at %s:%s", record.partition, record.offset)
            await consumer.commit(offsets)
            continue

        payload = message.model_dump_json()

        # Retry the same record if Redis is temporarily unavailable. Advancing
        # the Kafka offset before storage succeeds could lose the message.
        while True:
            try:
                async with redis.pipeline(transaction=True) as pipe:
                    pipe.lrem(REDIS_HISTORY_KEY, 0, payload)
                    pipe.rpush(REDIS_HISTORY_KEY, payload)
                    pipe.ltrim(REDIS_HISTORY_KEY, -HISTORY_LIMIT, -1)
                    await pipe.execute()
                state.consumer_error = None
                break
            except RedisError:
                if state.consumer_error is None:
                    logger.warning("Redis write failed; retrying Kafka offset %s", record.offset)
                state.consumer_error = "Redis write failed"
                await asyncio.sleep(1)

        await broadcast_message(message)
        await consumer.commit(offsets)

        print(f"Consumed message {message.id} at offset {record.offset}")
