# Hedwig

![Python][tech-python] ![FastAPI][tech-fastapi] ![Apache Kafka][tech-apache-kafka] ![Redis][tech-redis] ![WebSockets][tech-websockets] ![Docker Compose][tech-docker-compose] ![Pydantic][tech-pydantic] ![Uvicorn][tech-uvicorn] ![HTML][tech-html] ![CSS][tech-css] ![JavaScript][tech-javascript] ![Aseprite][tech-aseprite]

A small, event-driven messaging web app inspired by the idea of messenger owls delivering letters.

Hedwig is a hands-on learning project about what happens between sending a message and receiving it in another browser. It uses REST APIs, Kafka, Redis, and WebSockets to explore asynchronous messaging, real-time delivery, and message history in one simple chat room.

![Hedwig chat room and animated message journey](docs/images/hedwig.png)

## How it works

Open Hedwig in two browser tabs, enter different nicknames, and send a message. Both tabs receive it without refreshing. Refresh or open a new tab to retrieve recent messages from Redis.

The message journey on the right uses two animated pixel-art owls to explain the architecture.

```mermaid
flowchart LR
    A["Sender browser"] -->|"POST /messages"| API["FastAPI / Producer"]
    API -->|"Publish event"| K[("Kafka topic")]
    K -->|"Read event"| C["Background consumer"]
    C -->|"1. Store recent history"| R[("Redis")]
    C -->|"2. Broadcast"| W["WebSocket connections"]
    W --> A
    W --> B["Receiver browser"]
    B -->|"GET /messages"| API
    API -->|"Read history"| R
```

| Technology | Responsibility | Owl-post analogy |
| --- | --- | --- |
| HTML, CSS, vanilla JavaScript | Chat interface, connection state and animations | Writing and reading letters |
| FastAPI, Pydantic, Uvicorn | Serve the REST API, validate incoming messages, and return recent history | Preparing a letter |
| Kafka producer (aiokafka) | Publish the message to a topic | Brown owl carrying the letter to the post office |
| Apache Kafka | Retain published events for consumers to read | Post office |
| Kafka consumer (aiokafka) | Read events and coordinate storage and delivery | Snowy owl collecting the letter |
| Redis (redis-py) | Keep the latest 50 messages available for history requests | Satchel of recent letters |
| WebSockets | Push messages to connected browsers | Delivering letters to open windows |
| Docker Compose | Run Kafka and Redis locally | Reproducible local infrastructure |
| Aseprite | Edit source sprites for the owl delivery animations | Drawing the owls and letters |

### A message's journey

1. A browser sends a nickname and message to FastAPI with an HTTP POST.
2. FastAPI validates the input, assigns a UUID and publishes the message to the `hedwig-messages` Kafka topic. It returns **202 Accepted** after Kafka acknowledges the publish, not after the recipient receives the message.
3. A background Kafka consumer reads the event, independently of the HTTP request.
4. The consumer stores the message in Redis and trims the history to the newest 50 entries.
5. The consumer broadcasts the message through WebSockets and commits its Kafka offset after processing.
6. Connected browsers display the message immediately and replay the animated delivery. When a browser reconnects, it loads recent history over REST.

The animations are illustrative replays of delivered messages, not live measurements of network latency. They do not delay the actual message delivery.

## Run locally

**Requirements:** Python 3.11 (developed with 3.11.9), Docker and Docker Compose v2. Start Docker Desktop first on Windows.

Clone or download this repository and open a terminal in its root directory.

### Quick start (Windows)

```powershell
.\start.ps1
```

The helper creates the Python virtual environment, installs pinned dependencies, waits for the Kafka and Redis health checks, creates the Kafka topic if needed, and starts FastAPI.

### Manual setup

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
docker compose up -d --wait --wait-timeout 180
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic hedwig-messages --partitions 1 --replication-factor 1
python -m uvicorn main:app --reload
```

On macOS/Linux, use `python3.11 -m venv .venv` and `source .venv/bin/activate` instead of the first two PowerShell commands.

- Chat: <http://127.0.0.1:8000>
- Swagger UI: <http://127.0.0.1:8000/docs>
- Health: <http://127.0.0.1:8000/health>

Try sending messages between two tabs, then refreshing one of them.

### Configuration and shutdown

The default configuration uses local Kafka on port 9092 and Redis on port 6379. To override settings, copy [`.env.example`](.env.example) to `.env`, edit the values and start Uvicorn with `--env-file .env`. The PowerShell helper uses local defaults and inherited environment variables. Create the configured Kafka topic before starting the app if using a different topic or broker.

Stop Uvicorn with Ctrl+C, then run:

```sh
docker compose stop
```

Redis uses append-only persistence and a named volume. Stopping the services preserves their data; recreating Kafka's container may discard its messages and offsets because it has no named volume. Avoid `docker compose down -v` unless you intend to delete the Redis volume.

## API

| Method | Endpoint | Purpose |
| --- | --- | --- |
| GET | `/health` | Check the consumer task and Redis connectivity |
| GET | `/messages` | Retrieve recent message history from Redis |
| POST | `/messages` | Accept and publish a new message to Kafka |
| WebSocket | `/ws` | Receive live message events |

Example request body for `POST /messages`:

```json
{
  "sender": "Minjeong",
  "text": "Hello from Hedwig!"
}
```

Example response body (HTTP 202; the server generates the ID):

```json
{
  "sender": "Minjeong",
  "text": "Hello from Hedwig!",
  "id": "73a26d5e-ae13-4caf-b1b2-637d6932632d"
}
```

The nickname is limited to 40 characters and the message to 500. Blank or invalid input returns 422. Kafka publish or Redis availability errors can return 503.

## Engineering experiments

During development, I tested each component individually before connecting the full messaging pipeline.

| Experiment | Observed result |
| --- | --- |
| REST endpoints | Created messages and retrieved their history as JSON. |
| WebSockets | Delivered messages between two tabs without refreshing. |
| Kafka producer and consumer | Published letters to a topic and replayed existing events. |
| End-to-end messaging | Saw a browser message published, accepted and consumed by the backend. |
| Offline consumer | Published a message while FastAPI was stopped; consumption resumed when the app restarted. |
| Redis persistence | Restarted Redis and confirmed the recent message history remained available. |

[View the experiments, original screenshots and reproduction steps](docs/experiments.md).

### Automated tests

With the virtual environment activated:

```sh
python -m unittest discover -s tests -v
```

The eight backend tests use mocks to exercise message validation, publication failures, consumer retries, offset commits and health behavior without running external services. The manual screenshots document earlier successful local experiments; the later reliability and setup changes passed mock-based checks, but a fresh dependency install and a complete live regression were not verified in the restricted development environment.

## What I learned

- **REST vs. WebSockets:** HTTP is useful for requests, responses and history retrieval; WebSockets let the server push new events over an open connection.
- **Event-driven architecture:** Kafka separates message publication from processing. A consumer can be temporarily offline and read retained records later.
- **Consumer groups and offsets:** Offsets track processing progress. Committing after storage and broadcasting reduces the risk of losing an event when work fails.
- **Redis and persistence:** Redis lists provide fast access to recent messages, and append-only persistence allows history to survive service restarts.
- **Reliability:** Temporary failures, retries, duplicate events, reconnecting clients and validation are part of designing even a small messaging system.
- **Reproducibility:** Docker Compose, health checks, pinned Python dependencies and a startup helper make a multi-service project easier to run locally.

## Design decisions and limitations

Kafka is intentionally more infrastructure than a tiny single-room chat needs. A REST API, WebSocket server and storage could accomplish the same basic functionality more simply. The extra components are here to learn their independent responsibilities and failure modes.

- One Kafka broker, one topic partition and one FastAPI process; WebSocket connections are process-local.
- Processing is not exactly-once. The consumer retries Redis writes before advancing its offset, removes identical stored payloads before appending, and clients deduplicate displayed messages by ID.
- Redis holds recent history, not a permanent chat archive. Invalid Kafka records are logged and skipped; no dead-letter topic is configured.
- No authentication, private rooms or production security controls. The app is intended for local experimentation; public deployment is a separate future milestone.

## Project structure

```text
hedwig/
|-- main.py              # REST API, Kafka producer/consumer, Redis, WebSockets
|-- index.html           # Chat UI and JavaScript
|-- static/
|   |-- styles.css       # Styling and animation
|   `-- sprites/         # PNG sprite sheets and editable Aseprite assets
|-- tests/               # Backend unit tests
|-- docs/                # Experiments and screenshots
|-- compose.yaml         # Kafka and Redis services
|-- requirements.txt     # Pinned Python dependencies
|-- .env.example         # Example configuration
`-- start.ps1            # Windows startup helper
```

## Artwork and AI assistance

<img src="static/sprites/courier-owl.png" alt="Brown messenger owl flight frames" width="256"> <img src="static/sprites/snowy-owl.png" alt="Snowy messenger owl flight frames" width="256">

Rather than reuse owl images or sprite sheets found online, I used AI-generated owl concepts as visual inspiration and created a custom set of pixel-art assets for Hedwig with AI-assisted drawing in Aseprite. The final sprites were built from scratch rather than copied from the concept images, with editable Aseprite files and exported PNGs included in [`static/sprites/`](static/sprites/).

AI assistance was also used for parts of the frontend, animations, later implementation and documentation. The project began as step-by-step hands-on backend learning and experimentation.

The name is inspired by the fictional messenger owl; this is an independent educational project, not affiliated with the franchise.

[tech-apache-kafka]: https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white
[tech-aseprite]: https://img.shields.io/badge/Aseprite-655A7C?style=flat-square
[tech-css]: https://img.shields.io/badge/CSS-663399?style=flat-square
[tech-docker-compose]: https://img.shields.io/badge/Docker%20Compose-2496ED?style=flat-square&logo=docker&logoColor=white
[tech-fastapi]: https://img.shields.io/badge/FastAPI-009688?style=flat-square&logo=fastapi&logoColor=white
[tech-html]: https://img.shields.io/badge/HTML-E34F26?style=flat-square&logo=html5&logoColor=white
[tech-javascript]: https://img.shields.io/badge/JavaScript-F7DF1E?style=flat-square&logo=javascript&logoColor=black
[tech-pydantic]: https://img.shields.io/badge/Pydantic-E92063?style=flat-square&logo=pydantic&logoColor=white
[tech-python]: https://img.shields.io/badge/Python-3776AB?style=flat-square&logo=python&logoColor=white
[tech-redis]: https://img.shields.io/badge/Redis-DC382D?style=flat-square&logo=redis&logoColor=white
[tech-uvicorn]: https://img.shields.io/badge/Uvicorn-499848?style=flat-square
[tech-websockets]: https://img.shields.io/badge/WebSockets-4353A3?style=flat-square
