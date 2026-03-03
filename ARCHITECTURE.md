# Architecture

## Components

1. **Producer Service (FastAPI)**
   - Receives events via REST.
   - Validates payload.
   - Publishes event to RabbitMQ queue `user_activity_events`.

2. **RabbitMQ**
   - Acts as broker to decouple producer and consumer.
   - Queue configured as durable.

3. **Consumer Service (FastAPI + worker thread)**
   - Subscribes to `user_activity_events`.
   - Validates and deserializes payload.
   - Inserts records into MySQL.
   - Retries DB insert failures and acknowledges failed payloads after retries.

4. **MySQL**
   - Stores processed activities in `user_activities` table.

## Data Flow

1. Client posts event to `POST /api/v1/events/track`.
2. Producer validates payload and publishes to RabbitMQ.
3. Consumer receives message, validates, persists to MySQL.
4. Consumer acknowledges message to prevent redelivery.

## Resilience and Reliability

- RabbitMQ connection retries in both services.
- Producer fails fast with clear errors if queue is unavailable.
- Consumer avoids crash loops by handling malformed payloads and DB failures gracefully.
- Graceful shutdown via FastAPI lifespan hooks.
- Container-level health checks for orchestrated startup ordering.
