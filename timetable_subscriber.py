"""Timetable subscriber: stores and prints each student's course list."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from common import run_subscriber

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
TIMETABLE_DB = DATA_DIR / "timetable.db"
QUEUE_NAME = "course.registration.timetable"


def initialize_database() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(TIMETABLE_DB) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS registrations (
                message_id TEXT NOT NULL UNIQUE,
                student_id TEXT NOT NULL,
                course_id TEXT NOT NULL,
                credits INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (student_id, course_id)
            )
            """
        )


def handle_notification(notification: dict) -> None:
    with sqlite3.connect(TIMETABLE_DB) as connection:
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO registrations
                (message_id, student_id, course_id, credits, created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                notification["message_id"],
                notification["student_id"],
                notification["course_id"],
                notification["credits"],
                notification["created_at"],
            ),
        )
        inserted = cursor.rowcount == 1
        courses = connection.execute(
            """
            SELECT course_id, credits FROM registrations
            WHERE student_id = ? ORDER BY course_id
            """,
            (notification["student_id"],),
        ).fetchall()

    status = "Đã thêm môn" if inserted else "Môn/thông báo đã tồn tại"
    print(
        f"[THỜI KHÓA BIỂU] {status} cho SV {notification['student_id']}. "
        f"Danh sách môn hiện tại: {courses}",
        flush=True,
    )


if __name__ == "__main__":
    initialize_database()
    run_subscriber(QUEUE_NAME, handle_notification, "THỜI KHÓA BIỂU")
