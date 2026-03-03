# API Documentation

## Producer Service

Base URL: `http://localhost:8000`

### POST `/api/v1/events/track`

Queues a user activity event for asynchronous processing.

#### Request Body

| Field | Type | Required | Description |
|------|------|----------|-------------|
| user_id | integer | yes | Unique user identifier (>=1) |
| event_type | string | yes | Activity type (`login`, `logout`, `page_view`, etc.) |
| timestamp | ISO 8601 string | yes | Event occurrence time |
| metadata | object | yes | Additional event details |

#### Success

- Status: `202 Accepted`
- Response:

```json
{
  "message": "Event accepted for processing"
}
```

#### Validation Error

- Status: `400 Bad Request`
- Response example:

```json
{
  "message": "Invalid request payload",
  "details": [
    {
      "type": "missing",
      "loc": ["body", "timestamp"],
      "msg": "Field required"
    }
  ]
}
```

### GET `/health`

- Status: `200 OK` when RabbitMQ is connected.
- Status: `503 Service Unavailable` when dependency is unavailable.

---

## Consumer Service

Base URL: `http://localhost:8001`

### GET `/health`

- Status: `200 OK` when RabbitMQ and MySQL are connected.
- Status: `503 Service Unavailable` when one or more dependencies are unavailable.
