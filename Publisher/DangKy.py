import json
import os
import random
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pika


EXCHANGE_NAME = "registration_exchange"
HISTORY_FILE = Path(__file__).with_name("sent_notifications.jsonl")
STUDENT_IDS = ["SV21020001", "SV21020002", "SV21020003", "SV21020004"]
COURSES = [("INT3105", 3), ("INT3110", 4), ("MAT1001", 3), ("PHY1002", 2)]


def connection_parameters():
    credentials = pika.PlainCredentials(
        os.getenv("RABBITMQ_USER", "guest"),
        os.getenv("RABBITMQ_PASSWORD", "guest"),
    )
    return pika.ConnectionParameters(
        host=os.getenv("RABBITMQ_HOST", "localhost"),
        port=int(os.getenv("RABBITMQ_PORT", "5672")),
        credentials=credentials,
        heartbeat=60,
        blocked_connection_timeout=30,
    )


def load_history():
    notifications = {}
    if not HISTORY_FILE.exists():
        return notifications

    with HISTORY_FILE.open("r", encoding="utf-8") as history_file:
        for line_number, line in enumerate(history_file, start=1):
            try:
                notification = json.loads(line)
                notifications[notification["notification_id"]] = notification
            except (json.JSONDecodeError, KeyError, TypeError) as error:
                raise ValueError(
                    f"Lịch sử không hợp lệ ở dòng {line_number}: {error}"
                ) from error
    return notifications


def create_notification():
    while True:
        student_id = input("Mã sinh viên: ").strip()
        if student_id:
            break
        print("Mã sinh viên không được để trống.")

    while True:
        course_code = input("Mã môn học: ").strip()
        if course_code:
            break
        print("Mã môn học không được để trống.")

    while True:
        try:
            credits = int(input("Số tín chỉ: ").strip())
            if credits > 0:
                break
        except ValueError:
            pass
        print("Số tín chỉ phải là số nguyên dương.")

    return {
        "notification_id": str(uuid.uuid4()),
        "student_id": student_id,
        "course_code": course_code,
        "credits": credits,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def create_random_notification():
    course_code, credits = random.choice(COURSES)
    return {
        "notification_id": str(uuid.uuid4()),
        "student_id": random.choice(STUDENT_IDS),
        "course_code": course_code,
        "credits": credits,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


def publish_notification(channel, notification, history):
    body = json.dumps(notification, ensure_ascii=False).encode("utf-8")
    confirmed = channel.basic_publish(
        exchange=EXCHANGE_NAME,
        routing_key="",
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=2,
            content_type="application/json",
            message_id=notification["notification_id"],
        ),
    )
    if not confirmed:
        raise RuntimeError("RabbitMQ chưa xác nhận đã nhận thông báo.")

    with HISTORY_FILE.open("a", encoding="utf-8") as history_file:
        history_file.write(json.dumps(notification, ensure_ascii=False) + "\n")
    history[notification["notification_id"]] = notification
    print(f"Đã gửi notification_id={notification['notification_id']}")


def main():
    history = load_history()
    connection = pika.BlockingConnection(connection_parameters())
    try:
        channel = connection.channel()
        channel.exchange_declare(
            exchange=EXCHANGE_NAME, exchange_type="fanout", durable=True
        )
        channel.confirm_delivery()

        while True:
            print("\n1. Nhập thông tin đăng ký")
            print("2. Tạo đăng ký ngẫu nhiên")
            print("3. Gửi lại thông báo cũ bằng notification_id")
            print("0. Thoát")
            choice = input("Chọn chức năng: ").strip()

            if choice == "1":
                notification = create_notification()
            elif choice == "2":
                notification = create_random_notification()
            elif choice == "3":
                notification_id = input("notification_id cần gửi lại: ").strip()
                notification = history.get(notification_id)
                if notification is None:
                    print("Không tìm thấy notification_id trong lịch sử đã gửi.")
                    continue
            elif choice == "0":
                break
            else:
                print("Lựa chọn không hợp lệ.")
                continue

            publish_notification(channel, notification, history)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
