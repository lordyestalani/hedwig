from uuid import uuid4

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from pydantic import BaseModel, ConfigDict, Field
from pathlib import Path

from fastapi.responses import FileResponse

app = FastAPI()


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
async def create_message(body: MessageInput) -> Message:
    message = Message(
        id=str(uuid4()),
        sender=body.sender,
        text=body.text
    )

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