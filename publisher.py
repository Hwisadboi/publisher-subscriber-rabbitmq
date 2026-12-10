"""Registration service: publish new notifications or resend an old one."""

from __future__ import annotations

import argparse
import json
import sqlite3
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pika

from common import EXCHANGE_NAME, connect_to_rabbitmq, declare_exchange

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
EVENTS_DB = DATA_DIR / "events.db"


def initialize_event_store() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(EVENTS_DB) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS published_notifications (
                message_id TEXT PRIMARY KEY,
                body TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """
        )


def save_notification(notification: dict[str, Any]) -> None:
    with sqlite3.connect(EVENTS_DB) as connection:
        connection.execute(
            "INSERT INTO published_notifications(message_id, body, created_at) VALUES (?, ?, ?)",
            (
                notification["message_id"],
                json.dumps(notification, ensure_ascii=False),
                notification["created_at"],
            ),
        )


def get_notification(message_id: str) -> dict[str, Any] | None:
    with sqlite3.connect(EVENTS_DB) as connection:
        row = connection.execute(
            "SELECT body FROM published_notifications WHERE message_id = ?",
            (message_id,),
        ).fetchone()
    return json.loads(row[0]) if row else None


def list_notifications() -> None:
    with sqlite3.connect(EVENTS_DB) as connection:
        rows = connection.execute(
            "SELECT message_id, body FROM published_notifications ORDER BY created_at DESC"
        ).fetchall()

    if not rows:
        print("Chưa có thông báo nào trong lịch sử.")
        return

    for message_id, body in rows:
        notification = json.loads(body)
        print(
            f"{message_id} | SV: {notification['student_id']} | "
            f"Môn: {notification['course_id']} | Tín chỉ: {notification['credits']}"
        )


def publish_notification(notification: dict[str, Any], is_resend: bool = False) -> None:
    connection = connect_to_rabbitmq()
    try:
        channel = connection.channel()
        declare_exchange(channel)
        channel.confirm_delivery()

        body = json.dumps(notification, ensure_ascii=False).encode("utf-8")
        channel.basic_publish(
            exchange=EXCHANGE_NAME,
            routing_key="",  # Fanout exchange ignores the routing key.
            body=body,
            properties=pika.BasicProperties(
                content_type="application/json",
                content_encoding="utf-8",
                delivery_mode=2,  # Persistent message.
                message_id=notification["message_id"],
                timestamp=int(datetime.now(timezone.utc).timestamp()),
            ),
            mandatory=True,
        )
    finally:
        if connection.is_open:
            connection.close()

    action = "GỬI LẠI" if is_resend else "ĐÃ PHÁT"
    print(f"\n[{action}] Thông báo đăng ký môn đã được gửi tới exchange '{EXCHANGE_NAME}'.")
    print(json.dumps(notification, ensure_ascii=False, indent=2))
    print("Lưu ý: cần có queue subscriber đã bind vào exchange để nhận thông báo.")


def register(args: argparse.Namespace) -> None:
    notification = {
        "message_id": str(uuid.uuid4()),
        "student_id": args.student_id,
        "course_id": args.course_id,
        "credits": args.credits,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    # Save first so the same notification can be resent if publishing fails.
    save_notification(notification)
    publish_notification(notification)


def resend(args: argparse.Namespace) -> None:
    notification = get_notification(args.message_id)
    if notification is None:
        raise SystemExit(
            f"Không tìm thấy message_id '{args.message_id}' trong data/events.db."
        )
    # Reuse the original message_id to demonstrate idempotent processing.
    publish_notification(notification, is_resend=True)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Publisher cho bài thực hành Publisher-Subscriber với RabbitMQ."
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    register_parser = subparsers.add_parser("register", help="Tạo và phát thông báo đăng ký mới.")
    register_parser.add_argument("--student-id", required=True, help="Mã sinh viên, ví dụ SV001.")
    register_parser.add_argument("--course-id", required=True, help="Mã môn học, ví dụ CS101.")
    register_parser.add_argument("--credits", required=True, type=int, help="Số tín chỉ của môn.")
    register_parser.set_defaults(func=register)

    resend_parser = subparsers.add_parser("resend", help="Phát lại một thông báo đã lưu.")
    resend_parser.add_argument("--message-id", required=True, help="ID lấy từ lệnh register hoặc list.")
    resend_parser.set_defaults(func=resend)

    list_parser = subparsers.add_parser("list", help="Liệt kê lịch sử thông báo đã phát.")
    list_parser.set_defaults(func=lambda _args: list_notifications())
    return parser


def main() -> None:
    initialize_event_store()
    parser = build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
