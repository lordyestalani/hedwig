# Hedwig

Hedwig is a single-room chat app for exploring how a message travels
through a REST API, Kafka, and WebSockets.

Open the chat in two browser tabs. Send a message from one tab and
watch a messenger owl deliver it as the message appears in the other
tab without a refresh.

## Run locally

Prerequisites: Python 3.11 (developed on 3.11.9) and Docker with Docker Compose v2.
Start Docker Desktop first on Windows.

From the repository root, the Windows PowerShell helper sets up the virtual
environment, installs pinned dependencies, waits for Kafka and Redis, creates
the Kafka topic if needed, and starts FastAPI:

```powershell
.\start.ps1
```

Alternatively, run the steps manually:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
docker compose up -d --wait --wait-timeout 180
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic hedwig-messages --partitions 1 --replication-factor 1
python -m uvicorn main:app --reload
```

On macOS/Linux, use `python3.11 -m venv .venv` and `source .venv/bin/activate`
instead of the first two PowerShell commands.

Open <http://127.0.0.1:8000> in two tabs. The health endpoint is
<http://127.0.0.1:8000/health>.

Optional configuration: copy `.env.example` to `.env`, edit the values and
run Uvicorn with `--env-file .env` (the helper uses the local defaults and
inherited environment variables). If using a different topic, create it on
the configured Kafka broker before starting FastAPI.

To stop, press Ctrl+C in Uvicorn and run `docker compose stop`. This preserves
the containers and Redis volume. Recreating the Kafka container (including
after a Compose configuration change) may discard its logs and consumer offsets;
Redis history uses a named volume. Do not run `docker compose down -v` unless
you intend to delete persisted Redis data.

Run the mock-based backend tests (no extra test dependencies) with the virtual environment
activated:

```powershell
python -m unittest discover -s tests -v
```
