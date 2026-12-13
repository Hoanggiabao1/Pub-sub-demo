import json
import os
from pathlib import Path

import pika


EXCHANGE_NAME = "registration_exchange"
QUEUE_NAME = "hoc_phi_queue"
PRICE_PER_CREDIT = 500_000
PROCESSED_FILE = Path(__file__).with_name("processed_notifications_hoc_phi.txt")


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


def parse_notification(body):
    notification = json.loads(body)
    if not isinstance(notification, dict):
        raise ValueError("Thông báo phải là một JSON object.")
    required_strings = ("notification_id", "student_id", "course_code", "timestamp")
    if any(
        not isinstance(notification.get(field), str) or not notification[field]
        for field in required_strings
    ):
        raise ValueError("Thiếu trường chuỗi bắt buộc trong thông báo.")
    credits = notification.get("credits")
    if isinstance(credits, bool) or not isinstance(credits, int) or credits <= 0:
        raise ValueError("credits phải là số nguyên dương.")
    return notification


def load_processed_ids():
    if not PROCESSED_FILE.exists():
        return set()
    with PROCESSED_FILE.open("r", encoding="utf-8") as processed_file:
        return {line.strip() for line in processed_file if line.strip()}


def persist_processed_id(notification_id):
    with PROCESSED_FILE.open("a", encoding="utf-8") as processed_file:
        processed_file.write(notification_id + "\n")
        processed_file.flush()
        os.fsync(processed_file.fileno())


def main():
    processed_ids = load_processed_ids()
    connection = pika.BlockingConnection(connection_parameters())
    try:
        channel = connection.channel()
        channel.exchange_declare(
            exchange=EXCHANGE_NAME, exchange_type="fanout", durable=True
        )
        channel.queue_declare(queue=QUEUE_NAME, durable=True)
        channel.queue_bind(exchange=EXCHANGE_NAME, queue=QUEUE_NAME)
        channel.basic_qos(prefetch_count=1)

        def on_message(channel, method, properties, body):
            try:
                notification = parse_notification(body)
                notification_id = notification["notification_id"]
                if notification_id in processed_ids:
                    print(
                        f"Thông báo trùng ({notification_id}) - bỏ qua",
                        flush=True,
                    )
                    channel.basic_ack(delivery_tag=method.delivery_tag)
                    return

                persist_processed_id(notification_id)
                processed_ids.add(notification_id)
                total = notification["credits"] * PRICE_PER_CREDIT
                print(
                    f"Học phí SV {notification['student_id']} môn "
                    f"{notification['course_code']}: {total:,} VNĐ",
                    flush=True,
                )
                channel.basic_ack(delivery_tag=method.delivery_tag)
            except (json.JSONDecodeError, ValueError, TypeError) as error:
                print(f"Thông báo không hợp lệ, từ chối: {error}", flush=True)
                channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        channel.basic_consume(
            queue=QUEUE_NAME, on_message_callback=on_message, auto_ack=False
        )
        print(f"Đang lắng nghe queue {QUEUE_NAME}. Nhấn Ctrl+C để dừng.", flush=True)
        channel.start_consuming()
    finally:
        connection.close()


if __name__ == "__main__":
    main()
