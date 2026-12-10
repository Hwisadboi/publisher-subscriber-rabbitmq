"""Shared RabbitMQ configuration and helpers for the Pub/Sub demo."""

from __future__ import annotations

import json
import os
from typing import Any, Callable

import pika

EXCHANGE_NAME = "course.registration"
EXCHANGE_TYPE = "fanout"

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USERNAME = os.getenv("RABBITMQ_USERNAME", "guest")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "guest")


def connect_to_rabbitmq() -> pika.BlockingConnection:
    """Open a connection to the RabbitMQ broker."""
    credentials = pika.PlainCredentials(RABBITMQ_USERNAME, RABBITMQ_PASSWORD)
    parameters = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
        connection_attempts=3,
        retry_delay=2,
    )
    return pika.BlockingConnection(parameters)


def declare_exchange(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    """Declare the shared, durable fanout exchange."""
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type=EXCHANGE_TYPE,
        durable=True,
    )


def declare_subscriber_queue(
    channel: pika.adapters.blocking_connection.BlockingChannel,
    queue_name: str,
) -> None:
    """Declare and bind one durable queue for one subscriber."""
    declare_exchange(channel)
    channel.queue_declare(queue=queue_name, durable=True)
    channel.queue_bind(exchange=EXCHANGE_NAME, queue=queue_name)


def decode_notification(body: bytes) -> dict[str, Any]:
    """Decode and validate a registration notification."""
    notification = json.loads(body.decode("utf-8"))
    required_fields = ("message_id", "student_id", "course_id", "credits", "created_at")
    missing = [field for field in required_fields if field not in notification]
    if missing:
        raise ValueError(f"Notification is missing fields: {', '.join(missing)}")

    if not isinstance(notification["message_id"], str) or not notification["message_id"].strip():
        raise ValueError("message_id must be a non-empty string")
    if not isinstance(notification["student_id"], str) or not notification["student_id"].strip():
        raise ValueError("student_id must be a non-empty string")
    if not isinstance(notification["course_id"], str) or not notification["course_id"].strip():
        raise ValueError("course_id must be a non-empty string")
    if not isinstance(notification["credits"], int) or notification["credits"] <= 0:
        raise ValueError("credits must be a positive integer")

    return notification


def run_subscriber(
    queue_name: str,
    handler: Callable[[dict[str, Any]], None],
    display_name: str,
) -> None:
    """Consume messages with manual acknowledgements.

    A message is acknowledged only after its handler finishes successfully.
    If processing raises an exception, it is requeued for another attempt.
    """
    connection = connect_to_rabbitmq()
    channel = connection.channel()
    declare_subscriber_queue(channel, queue_name)
    channel.basic_qos(prefetch_count=1)

    def on_message(ch: Any, method: Any, properties: Any, body: bytes) -> None:
        try:
            notification = decode_notification(body)
            # The ID in the payload is the application's idempotency key.
            # RabbitMQ's property is also set by the publisher for inspection.
            handler(notification)
        except Exception as exc:  # Keep unprocessed messages in the queue.
            print(f"[LOI] {display_name}: {exc}. Message sẽ được đưa lại vào queue.", flush=True)
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
        else:
            ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)

    print(f"[{display_name}] Đang lắng nghe queue '{queue_name}'. Nhấn Ctrl+C để dừng.", flush=True)
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print(f"\n[{display_name}] Đang dừng...", flush=True)
        if channel.is_open:
            channel.stop_consuming()
    finally:
        if connection.is_open:
            connection.close()
