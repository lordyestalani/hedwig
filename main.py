from uuid import uuid4

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field
from pathlib import Path
from contextlib import asynccontextmanager

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError
from fastapi.responses import FileResponse

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "hedwig-messages"


@asynccontextmanager
async def lifespan(app: FastAPI):
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS
    )

    try:
        await producer.start()
        app.state.producer = producer
        yield
    finally:
        await producer.stop()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}

class MessageInput(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    sender: str = Field(min_length=1, max_length=40)
    text: str = Field(min_length=1, max_length=500)


class Message(MessageInput):
    id: str


messages: list[Message] = []


@app.post("/messages", status_code=201)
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

    messages.append(message)
    await broadcast_message(message)

    return message

@app.get("/messages")
async def list_messages() -> list[Message]:
    return messages[-50:]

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