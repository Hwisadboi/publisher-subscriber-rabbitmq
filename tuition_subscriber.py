"""Tuition subscriber with SQLite-based idempotency."""

from __future__ import annotations

import argparse
import sqlite3
from pathlib import Path

from common import run_subscriber

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
TUITION_DB = DATA_DIR / "tuition.db"
QUEUE_NAME = "course.registration.tuition"


def initialize_database() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(TUITION_DB) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS charges (
                message_id TEXT PRIMARY KEY,
                student_id TEXT NOT NULL,
                course_id TEXT NOT NULL,
                credits INTEGER NOT NULL,
                amount INTEGER NOT NULL,
                processed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )


def build_handler(price_per_credit: int):
    def handle_notification(notification: dict) -> None:
        amount = notification["credits"] * price_per_credit

        # INSERT OR IGNORE + PRIMARY KEY(message_id) prevents a redelivery
        # of the same notification from charging the student twice.
        with sqlite3.connect(TUITION_DB) as connection:
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO charges
                    (message_id, student_id, course_id, credits, amount)
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    notification["message_id"],
                    notification["student_id"],
                    notification["course_id"],
                    notification["credits"],
                    amount,
                ),
            )
            is_new_charge = cursor.rowcount == 1
            total = connection.execute(
                "SELECT COALESCE(SUM(amount), 0) FROM charges WHERE student_id = ?",
                (notification["student_id"],),
            ).fetchone()[0]

        if is_new_charge:
            print(
                f"[HỌC PHÍ] SV {notification['student_id']} | "
                f"{notification['course_id']}: {notification['credits']} tín chỉ × "
                f"{price_per_credit:,} = {amount:,} VND. "
                f"Tổng đã ghi nhận: {total:,} VND. "
                f"message_id={notification['message_id']}",
                flush=True,
            )
        else:
            print(
                f"[HỌC PHÍ] BỎ QUA thông báo trùng {notification['message_id']}; "
                f"không cộng tiền lần thứ hai. Tổng vẫn là {total:,} VND.",
                flush=True,
            )

    return handle_notification


def main() -> None:
    parser = argparse.ArgumentParser(description="Subscriber tính học phí.")
    parser.add_argument(
        "--price-per-credit",
        type=int,
        default=500_000,
        help="Đơn giá một tín chỉ (VND). Mặc định: 500000.",
    )
    args = parser.parse_args()
    if args.price_per_credit < 0:
        parser.error("--price-per-credit không được âm")

    initialize_database()
    print(f"[HỌC PHÍ] Đơn giá hiện tại: {args.price_per_credit:,} VND/tín chỉ.")
    run_subscriber(QUEUE_NAME, build_handler(args.price_per_credit), "HỌC PHÍ")


if __name__ == "__main__":
    main()
