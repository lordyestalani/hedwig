$ErrorActionPreference = "Stop"

function Assert-Success($step) {
    if ($LASTEXITCODE -ne 0) {
        throw "$step failed (exit $LASTEXITCODE)."
    }
}

Push-Location $PSScriptRoot
try {
    # This helper starts the default local Docker services and one FastAPI instance.
    if (-not (Test-Path ".venv\Scripts\python.exe")) {
        if (Get-Command py -ErrorAction SilentlyContinue) {
            py -3.11 -m venv .venv
        } else {
            python -c "import sys; sys.exit(sys.version_info[:2] != (3, 11))"
            Assert-Success "Python 3.11 check"
            python -m venv .venv
        }
        Assert-Success "Virtual environment creation"
    }

    $python = Join-Path $PSScriptRoot ".venv\Scripts\python.exe"
    & $python -c "import sys; sys.exit(sys.version_info[:2] != (3, 11))"
    Assert-Success "Python 3.11 check"

    docker info --format '{{.ServerVersion}}' | Out-Null
    Assert-Success "Docker connection (start Docker Desktop first)"

    & $python -m pip install -r requirements.txt
    Assert-Success "Dependency installation"

    docker compose up -d --wait --wait-timeout 180
    Assert-Success "Kafka and Redis startup"

    $topic = if ($env:KAFKA_TOPIC) { $env:KAFKA_TOPIC } else { "hedwig-messages" }
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $topic --partitions 1 --replication-factor 1
    Assert-Success "Kafka topic creation"

    Write-Host "Hedwig: http://127.0.0.1:8000"
    & $python -m uvicorn main:app --reload
    Assert-Success "FastAPI startup"
} finally {
    Pop-Location
}
