import json
import logging
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, Optional, Tuple

import mysql.connector
import pika
from fastapi import FastAPI, HTTPException, status
from mysql.connector import Error as MySQLError
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pydantic_settings import BaseSettings, SettingsConfigDict

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
logger = logging.getLogger("consumer-service")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "consumer-service"

    rabbitmq_host: str = "rabbitmq"
    rabbitmq_port: int = 5672
    rabbitmq_user: str = "guest"
    rabbitmq_password: str = "guest"
    rabbitmq_queue: str = "user_activity_events"
    rabbitmq_vhost: str = "/"
    rabbitmq_connection_retries: int = 50
    rabbitmq_retry_delay_seconds: int = 3

    mysql_host: str = "mysql"
    mysql_port: int = 3306
    mysql_user: str = "root"
    mysql_password: str = "root_password"
    mysql_db: str = "user_activity_db"

    db_insert_retries: int = 3
    db_retry_delay_seconds: int = 2


class UserActivityEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_id: int = Field(..., ge=1)
    event_type: str = Field(..., min_length=1, max_length=50)
    timestamp: datetime
    metadata: Dict[str, Any]


class ActivityRepository:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings

    def _connect(self):
        return mysql.connector.connect(
            host=self.settings.mysql_host,
            port=self.settings.mysql_port,
            user=self.settings.mysql_user,
            password=self.settings.mysql_password,
            database=self.settings.mysql_db,
        )

    def ping(self) -> bool:
        conn = None
        try:
            conn = self._connect()
            return conn.is_connected()
        except MySQLError:
            return False
        finally:
            if conn and conn.is_connected():
                conn.close()

    def insert_activity(self, event: UserActivityEvent) -> None:
        conn = self._connect()
        try:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO user_activities (user_id, event_type, timestamp, metadata)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (
                        event.user_id,
                        event.event_type,
                        event.timestamp.replace(tzinfo=None),
                        json.dumps(event.metadata),
                    ),
                )
            conn.commit()
        finally:
            conn.close()


def parse_event(body: bytes) -> UserActivityEvent:
    payload = json.loads(body.decode("utf-8"))
    return UserActivityEvent.model_validate(payload)


def process_message(body: bytes, repository: ActivityRepository, settings: Settings) -> Tuple[bool, str]:
    try:
        event = parse_event(body)
    except (json.JSONDecodeError, ValidationError) as exc:
        logger.error("Invalid message received. Error: %s | Payload: %s", str(exc), body)
        return True, "invalid_message"

    for attempt in range(1, settings.db_insert_retries + 1):
        try:
            repository.insert_activity(event)
            logger.info("Stored event user_id=%s event_type=%s", event.user_id, event.event_type)
            return True, "stored"
        except Exception as exc:
            logger.warning(
                "Database insert attempt %s/%s failed: %s",
                attempt,
                settings.db_insert_retries,
                str(exc),
            )
            if attempt < settings.db_insert_retries:
                time.sleep(settings.db_retry_delay_seconds)

    logger.error("Message failed after retries and will be acknowledged: %s", body)
    return True, "db_failed"


class ConsumerWorker:
    def __init__(self, settings: Settings, repository: Optional[ActivityRepository] = None) -> None:
        self.settings = settings
        self.repository = repository or ActivityRepository(settings)

        self.connection: Optional[pika.BlockingConnection] = None
        self.channel: Optional[pika.channel.Channel] = None
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._rabbit_connected = False

    def _connect_rabbit(self) -> None:
        credentials = pika.PlainCredentials(self.settings.rabbitmq_user, self.settings.rabbitmq_password)
        parameters = pika.ConnectionParameters(
            host=self.settings.rabbitmq_host,
            port=self.settings.rabbitmq_port,
            virtual_host=self.settings.rabbitmq_vhost,
            credentials=credentials,
            heartbeat=60,
            blocked_connection_timeout=30,
        )

        for attempt in range(1, self.settings.rabbitmq_connection_retries + 1):
            if self._stop_event.is_set():
                return
            try:
                self.connection = pika.BlockingConnection(parameters)
                self.channel = self.connection.channel()
                self.channel.queue_declare(queue=self.settings.rabbitmq_queue, durable=True)
                self.channel.basic_qos(prefetch_count=10)
                self._rabbit_connected = True
                logger.info("Consumer connected to RabbitMQ queue '%s'", self.settings.rabbitmq_queue)
                return
            except pika.exceptions.AMQPError as exc:
                self._rabbit_connected = False
                logger.warning(
                    "RabbitMQ connection attempt %s/%s failed: %s",
                    attempt,
                    self.settings.rabbitmq_connection_retries,
                    str(exc),
                )
                time.sleep(self.settings.rabbitmq_retry_delay_seconds)

        raise RuntimeError("Consumer cannot connect to RabbitMQ after retries")

    def _on_message(self, channel, method, _, body):
        ack, outcome = process_message(body=body, repository=self.repository, settings=self.settings)
        if ack:
            channel.basic_ack(delivery_tag=method.delivery_tag)
            logger.info("Message acked with outcome=%s", outcome)

    def _consume_loop(self) -> None:
        self._connect_rabbit()
        if not self.channel:
            return

        self.channel.basic_consume(queue=self.settings.rabbitmq_queue, on_message_callback=self._on_message, auto_ack=False)

        while not self._stop_event.is_set():
            try:
                self.connection.process_data_events(time_limit=1)
            except pika.exceptions.AMQPError as exc:
                self._rabbit_connected = False
                logger.error("RabbitMQ processing error: %s", str(exc))
                break

        logger.info("Consumer loop exiting")

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return

        self._stop_event.clear()
        self._thread = threading.Thread(target=self._consume_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop_event.set()

        try:
            if self.channel and self.channel.is_open:
                self.channel.close()
            if self.connection and self.connection.is_open:
                self.connection.close()
        except pika.exceptions.AMQPError as exc:
            logger.error("Error closing RabbitMQ resources: %s", str(exc))

        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=10)

    def rabbit_healthy(self) -> bool:
        return bool(self._rabbit_connected and self.connection and self.connection.is_open)

    def db_healthy(self) -> bool:
        return self.repository.ping()


settings = Settings()
worker = ConsumerWorker(settings=settings)


@asynccontextmanager
async def lifespan(_: FastAPI):
    worker.start()
    yield
    worker.stop()


app = FastAPI(title=settings.app_name, lifespan=lifespan)


@app.get("/health", status_code=status.HTTP_200_OK)
def health_check():
    rabbit_ok = worker.rabbit_healthy()
    db_ok = worker.db_healthy()

    if not rabbit_ok or not db_ok:
        raise HTTPException(
            status_code=503,
            detail={
                "status": "degraded",
                "dependencies": {
                    "rabbitmq": "connected" if rabbit_ok else "disconnected",
                    "mysql": "connected" if db_ok else "disconnected",
                },
            },
        )

    return {
        "status": "ok",
        "service": settings.app_name,
        "dependencies": {"rabbitmq": "connected", "mysql": "connected"},
    }
