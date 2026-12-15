import argparse
import json
import uuid
from datetime import datetime

import pika

RABBITMQ_HOST = "localhost"
REGISTRATION_EXCHANGE = "dang_ky"
EXCHANGE_TYPE = "fanout"
ROUTING_KEY = ""
UTF_8_ENCODING = "utf-8"

NOTIFICATION_ID_FIELD = "notification_id"
STUDENT_ID_FIELD = "student_id"
COURSE_CODE_FIELD = "course_code"
CREDITS_FIELD = "credits"
TIMESTAMP_FIELD = "timestamp"

REGISTRATION_PUBLISHED_MESSAGE = (
    " 📢 [PUBLISHER] Đã phát thông báo đăng ký: {student_id} - {course_code}"
)
SAMPLE_STUDENT_IDS = (
    "SV21020001", 
    "SV21020002", 
    "SV21020003", 
    "SV21020004", 
    "SV21020005"
)

SAMPLE_COURSES = (
    ("INT3105", 1),
    ("INT2204", 2),
    ("INT2215", 3),
    ("INT3306", 4),
    ("INT3401", 5),
)

# Hàm gửi thông báo đăng ký sinh viên vào exchange 'dang_ky'
def send_registration(channel, student_id, course_code, credits, custom_id=None):
    notification_id = custom_id if custom_id else str(uuid.uuid4())
    data = {
        NOTIFICATION_ID_FIELD: notification_id,
        STUDENT_ID_FIELD: student_id,
        COURSE_CODE_FIELD: course_code,
        CREDITS_FIELD: credits,
        TIMESTAMP_FIELD: datetime.now().isoformat(),
    }
    
    # Chuyển dictionary Python thành chuỗi JSON
    message_body = json.dumps(data, ensure_ascii=False)

    # Gửi tin nhắn vào Fanout Exchange
    channel.basic_publish(
        exchange=REGISTRATION_EXCHANGE,
        routing_key=ROUTING_KEY,
        body=message_body.encode(UTF_8_ENCODING),
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent  # Tin nhắn lưu ổ đĩa (bền vững)
        )
    )
    print(
        REGISTRATION_PUBLISHED_MESSAGE.format(
            student_id=data[STUDENT_ID_FIELD],
            course_code=data[COURSE_CODE_FIELD],
        )
    )

# Phần dưới đây là các hàm test để gửi tin nhắn đăng ký thử nghiệm đến các service
# Tạo 1 requests đăng ký kiểm tra xem các service có nhận được tin nhắn hay không
# Test 2 trường hợp queue riêng và chung
def send_message_to_all(channel):
    send_registration(
        channel,
        student_id="SV21020001",
        course_code="INT3105",
        credits=3,
    )


# Tạo 5 đăng ký thử cho một học sinh đăng ký 5 môn
def send_five_messages_to_all(channel):
    for course_code, credits in SAMPLE_COURSES:
        send_registration(
            channel,
            student_id=SAMPLE_STUDENT_IDS[0],
            course_code=course_code,
            credits=credits,
        )

# Tạo 5 đăng ký thử cho 5 học sinh đăng ký 1 môn để kiểm tra sĩ số
def send_five_messages_register_for_one_course(channel):
    for student_id in SAMPLE_STUDENT_IDS:
        send_registration(
            channel,
            student_id=student_id,
            course_code=SAMPLE_COURSES[0][0],
            credits=SAMPLE_COURSES[0][1],
        )

def send_duplicate_message(channel):
    notification_id = str(uuid.uuid4())
    for _ in range(2):
        send_registration(
            channel,
            student_id="SV21020005",
            course_code="INT3105",
            credits=3,
            custom_id=notification_id,
        )


def main():
    parser = argparse.ArgumentParser(
        description="Chạy một trong năm case đăng ký thử nghiệm."
    )
    parser.add_argument(
        "case",
        type=int,
        choices=(1, 2, 3, 4, 5),
        help=(
            "1: một đăng ký; "
            "2: năm môn khi HocPhi dừng; 3: thử subscriber mới; "
            "4: gửi trùng notification_id"
        ),
    )
    args = parser.parse_args()

    connection = pika.BlockingConnection(
        pika.ConnectionParameters(RABBITMQ_HOST)
    )
    try:
        channel = connection.channel()
        channel.exchange_declare(
            exchange=REGISTRATION_EXCHANGE,
            exchange_type=EXCHANGE_TYPE,
            durable=True,
        )
        cases = {
            1: send_message_to_all,
            2: send_five_messages_to_all,
            3: send_five_messages_register_for_one_course,
            4: send_duplicate_message,
        }
        cases[args.case](channel)
    finally:
        connection.close()


if __name__ == "__main__":
    main()


