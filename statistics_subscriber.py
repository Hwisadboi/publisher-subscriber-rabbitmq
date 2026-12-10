"""Optional fourth subscriber demonstrating extensibility (Question 4)."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from common import run_subscriber

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
STATISTICS_DB = DATA_DIR / "statistics.db"
QUEUE_NAME = "course.registration.statistics"


def initialize_database() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(STATISTICS_DB) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS received_notifications (
                message_id TEXT PRIMARY KEY,
                course_id TEXT NOT NULL,
                student_id TEXT NOT NULL
            )
            """
        )


def handle_notification(notification: dict) -> None:
    with sqlite3.connect(STATISTICS_DB) as connection:
        connection.execute(
            """
            INSERT OR IGNORE INTO received_notifications(message_id, course_id, student_id)
            VALUES (?, ?, ?)
            """,
            (
                notification["message_id"],
                notification["course_id"],
                notification["student_id"],
            ),
        )
        rows = connection.execute(
            """
            SELECT course_id, COUNT(*)
            FROM received_notifications
            GROUP BY course_id ORDER BY course_id
            """
        ).fetchall()

    print(f"[THỐNG KÊ] Số lượt đăng ký theo môn: {rows}", flush=True)


if __name__ == "__main__":
    initialize_database()
    run_subscriber(QUEUE_NAME, handle_notification, "THỐNG KÊ")
