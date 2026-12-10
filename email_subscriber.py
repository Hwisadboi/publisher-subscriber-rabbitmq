"""Email subscriber: prints a confirmation for each registration notification."""

from common import run_subscriber

QUEUE_NAME = "course.registration.email"


def handle_notification(notification: dict) -> None:
    print(
        "[EMAIL] Đã gửi email cho SV "
        f"{notification['student_id']} về môn {notification['course_id']} "
        f"({notification['credits']} tín chỉ). "
        f"message_id={notification['message_id']}",
        flush=True,
    )


if __name__ == "__main__":
    run_subscriber(QUEUE_NAME, handle_notification, "EMAIL")
