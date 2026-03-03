from fastapi.testclient import TestClient

from src.main import InMemoryPublisher, create_app


def test_track_event_success_returns_202_and_publishes_event():
    publisher = InMemoryPublisher()
    app = create_app(testing=True, publisher_override=publisher)

    with TestClient(app) as client:
        response = client.post(
            "/api/v1/events/track",
            json={
                "user_id": 123,
                "event_type": "page_view",
                "timestamp": "2023-10-27T10:00:00Z",
                "metadata": {"page_url": "/products/item-xyz", "session_id": "abc123"},
            },
        )

    assert response.status_code == 202
    assert len(publisher.events) == 1
    assert publisher.events[0].user_id == 123


def test_track_event_invalid_payload_returns_400():
    app = create_app(testing=True)

    with TestClient(app) as client:
        response = client.post(
            "/api/v1/events/track",
            json={
                "user_id": "invalid",
                "event_type": "",
                "metadata": {},
            },
        )

    assert response.status_code == 400
    body = response.json()
    assert body["message"] == "Invalid request payload"


def test_health_returns_ok_when_publisher_is_healthy():
    app = create_app(testing=True)

    with TestClient(app) as client:
        response = client.get("/health")

    assert response.status_code == 200
    assert response.json()["status"] == "ok"
