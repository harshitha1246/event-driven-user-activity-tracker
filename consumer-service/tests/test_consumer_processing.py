import json
from datetime import datetime, timezone

from src.main import Settings, process_message


class FakeRepository:
    def __init__(self, should_fail=False):
        self.should_fail = should_fail
        self.inserted = []

    def insert_activity(self, event):
        if self.should_fail:
            raise Exception("db failure")
        self.inserted.append(event)


def test_process_message_valid_event_stores_record():
    settings = Settings(db_insert_retries=2, db_retry_delay_seconds=0)
    repository = FakeRepository()

    body = json.dumps(
        {
            "user_id": 123,
            "event_type": "login",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "metadata": {"ip": "127.0.0.1"},
        }
    ).encode("utf-8")

    ack, outcome = process_message(body=body, repository=repository, settings=settings)

    assert ack is True
    assert outcome == "stored"
    assert len(repository.inserted) == 1


def test_process_message_invalid_payload_is_acked():
    settings = Settings(db_insert_retries=2, db_retry_delay_seconds=0)
    repository = FakeRepository()

    body = b"{not-json}"

    ack, outcome = process_message(body=body, repository=repository, settings=settings)

    assert ack is True
    assert outcome == "invalid_message"


def test_process_message_db_failures_are_acked_after_retries():
    settings = Settings(db_insert_retries=2, db_retry_delay_seconds=0)
    repository = FakeRepository(should_fail=True)

    body = json.dumps(
        {
            "user_id": 123,
            "event_type": "logout",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "metadata": {"reason": "session_timeout"},
        }
    ).encode("utf-8")

    ack, outcome = process_message(body=body, repository=repository, settings=settings)

    assert ack is True
    assert outcome == "db_failed"
