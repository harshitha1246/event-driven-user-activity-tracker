# Event-Driven User Activity Tracker

This project implements a decoupled activity tracking pipeline using FastAPI, RabbitMQ, and MySQL.

It is built around two independent services:

- **Producer Service**: Accepts user activity events through a REST API and publishes them to RabbitMQ.
- **Consumer Service**: Listens to the queue, validates incoming messages, and stores events in MySQL.

The design follows an event-driven architecture so the API can respond quickly without waiting for database writes.

## Tech Stack

- Python 3.11
- FastAPI
- RabbitMQ
- MySQL 8
- Docker + Docker Compose
- Pytest

## Why this Architecture

- **Loose coupling**: Producer and Consumer communicate through a queue, not direct service calls.
- **Scalable processing**: Consumer can be scaled independently when event volume grows.
- **Resilience**: Transient dependency failures are handled with retries and robust logging.
- **Operational visibility**: Both services expose health endpoints with dependency checks.

## Project Structure

```text
.
├── producer-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── src/main.py
│   └── tests/test_producer_api.py
├── consumer-service/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── src/main.py
│   └── tests/test_consumer_processing.py
├── db/
│   └── init.sql
├── docker-compose.yml
├── .env.example
├── API_DOCS.md
├── ARCHITECTURE.md
└── README.md
```

## Core API Contract

### Endpoint

- `POST /api/v1/events/track`

### Request Body

```json
{
  "user_id": 123,
  "event_type": "page_view",
  "timestamp": "2026-03-03T10:00:00Z",
  "metadata": {
    "page_url": "/products/item-xyz",
    "session_id": "abc123"
  }
}
```

### Expected Responses

- `202 Accepted` for valid payloads successfully enqueued.
- `400 Bad Request` for invalid payloads (with validation details).

### Health Endpoints

- Producer: `GET /health` (checks RabbitMQ connectivity)
- Consumer: `GET /health` (checks RabbitMQ and MySQL connectivity)

## Database Schema

Database initialization is handled automatically by `db/init.sql`:

```sql
CREATE TABLE IF NOT EXISTS user_activities (
    id INT AUTO_INCREMENT PRIMARY KEY,
    user_id INT NOT NULL,
    event_type VARCHAR(50) NOT NULL,
    timestamp DATETIME NOT NULL,
    metadata JSON
);
```

## Setup Instructions

### 1) Open project directory

**Windows CMD**

```cmd
cd /d C:\Users\Alekya\Desktop\Harshi\user-activity-tracking-system
```

### 2) (Optional) create `.env`

If you want custom credentials/ports, create `.env` from `.env.example`.
If you skip this step, defaults in `docker-compose.yml` are used.

### 3) Start all services

```cmd
docker compose up -d --build
```

### 4) Verify service status

```cmd
docker compose ps
```

All 4 services should become healthy:

- rabbitmq
- mysql
- producer-service
- consumer-service

## Local Verification (Manual)

### 1) Health checks

```cmd
curl http://localhost:8000/health
curl http://localhost:8001/health
```

### 2) Publish an event

```cmd
curl -X POST http://localhost:8000/api/v1/events/track -H "Content-Type: application/json" -d "{\"user_id\":123,\"event_type\":\"page_view\",\"timestamp\":\"2026-03-03T10:00:00Z\",\"metadata\":{\"page_url\":\"/products/item-xyz\",\"session_id\":\"abc123\"}}"
```

Expected response:

```json
{"message":"Event accepted for processing"}
```

### 3) Confirm persistence in MySQL

```cmd
docker compose exec mysql mysql -uroot -proot_password user_activity_db -e "SELECT id,user_id,event_type,timestamp,metadata FROM user_activities ORDER BY id DESC LIMIT 5;"
```

You should see the inserted `page_view` row.

## Running Automated Tests

Run tests exactly as expected in evaluation:

```cmd
docker compose exec producer-service pytest tests -q
docker compose exec consumer-service pytest tests -q
```

Expected result:

- Producer tests: `3 passed`
- Consumer tests: `3 passed`

## Reliability and Error Handling

- Strict payload validation in Producer using Pydantic models.
- RabbitMQ connection retries on startup.
- Durable queue and persistent messages for improved delivery reliability.
- Consumer handles malformed messages without crashing.
- Consumer retries DB insert failures, logs failures, and acknowledges messages to avoid poison-message loops.
- Graceful startup/shutdown implemented through FastAPI lifespan hooks.

## Demo Checklist (for submission)

- [ ] `docker compose up -d --build`
- [ ] `docker compose ps` shows healthy services
- [ ] `GET /health` for producer and consumer returns `status: ok`
- [ ] `POST /api/v1/events/track` returns `202 Accepted`
- [ ] MySQL query shows stored event
- [ ] Both test suites pass via `docker compose exec ... pytest`

## Notes

- RabbitMQ Management UI is available at `http://localhost:15672` (default `guest/guest`).
- If you want a fully clean rerun: `docker compose down -v` then start again.
