import json
import logging
import time
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, Dict, Optional

import pika
from fastapi import FastAPI, HTTPException, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
logger = logging.getLogger("producer-service")


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    app_name: str = "producer-service"
    app_port: int = 8000

    rabbitmq_host: str = "rabbitmq"
    rabbitmq_port: int = 5672
    rabbitmq_user: str = "guest"
    rabbitmq_password: str = "guest"
    rabbitmq_queue: str = "user_activity_events"
    rabbitmq_vhost: str = "/"
    rabbitmq_connection_retries: int = 20
    rabbitmq_retry_delay_seconds: int = 3


class UserActivityEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_id: int = Field(..., ge=1)
    event_type: str = Field(..., min_length=1, max_length=50)
    timestamp: datetime
    metadata: Dict[str, Any]


class RabbitPublisher:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.connection: Optional[pika.BlockingConnection] = None
        self.channel: Optional[pika.channel.Channel] = None

    def connect(self) -> None:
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
            try:
                self.connection = pika.BlockingConnection(parameters)
                self.channel = self.connection.channel()
                self.channel.queue_declare(queue=self.settings.rabbitmq_queue, durable=True)
                logger.info("Connected to RabbitMQ and declared queue '%s'", self.settings.rabbitmq_queue)
                return
            except pika.exceptions.AMQPError as exc:
                logger.warning(
                    "RabbitMQ connection attempt %s/%s failed: %s",
                    attempt,
                    self.settings.rabbitmq_connection_retries,
                    str(exc),
                )
                time.sleep(self.settings.rabbitmq_retry_delay_seconds)

        raise RuntimeError("Unable to connect to RabbitMQ after retries")

    def publish_event(self, event: UserActivityEvent) -> None:
        if not self.channel or self.channel.is_closed:
            raise RuntimeError("RabbitMQ channel is not available")

        body = event.model_dump_json()
        self.channel.basic_publish(
            exchange="",
            routing_key=self.settings.rabbitmq_queue,
            body=body,
            properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
        )

    def is_healthy(self) -> bool:
        return bool(self.connection and self.connection.is_open and self.channel and self.channel.is_open)

    def close(self) -> None:
        try:
            if self.channel and self.channel.is_open:
                self.channel.close()
            if self.connection and self.connection.is_open:
                self.connection.close()
            logger.info("RabbitMQ publisher connection closed")
        except pika.exceptions.AMQPError as exc:
            logger.error("Error while closing RabbitMQ publisher: %s", str(exc))


class InMemoryPublisher:
    def __init__(self) -> None:
        self.events = []

    def connect(self) -> None:
        return

    def publish_event(self, event: UserActivityEvent) -> None:
        self.events.append(event)

    def is_healthy(self) -> bool:
        return True

    def close(self) -> None:
        return


def create_app(testing: bool = False, publisher_override: Optional[Any] = None) -> FastAPI:
    settings = Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if publisher_override is not None:
            app.state.publisher = publisher_override
        elif testing:
            app.state.publisher = InMemoryPublisher()
        else:
            publisher = RabbitPublisher(settings)
            publisher.connect()
            app.state.publisher = publisher

        yield

        app.state.publisher.close()

    app = FastAPI(title=settings.app_name, lifespan=lifespan)

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(_, exc: RequestValidationError):
        return JSONResponse(
            status_code=status.HTTP_400_BAD_REQUEST,
            content={"message": "Invalid request payload", "details": exc.errors()},
        )

    @app.post("/api/v1/events/track", status_code=status.HTTP_202_ACCEPTED)
    def track_event(event: UserActivityEvent):
        try:
            app.state.publisher.publish_event(event)
            return {"message": "Event accepted for processing"}
        except Exception as exc:
            logger.exception("Failed to publish event")
            raise HTTPException(status_code=503, detail=f"Unable to enqueue event: {str(exc)}") from exc

    @app.get("/health", status_code=status.HTTP_200_OK)
    def health_check():
        if not app.state.publisher.is_healthy():
            raise HTTPException(status_code=503, detail="RabbitMQ is not connected")

        return {
            "status": "ok",
            "service": settings.app_name,
            "dependencies": {"rabbitmq": "connected"},
        }

    return app


app = create_app()
