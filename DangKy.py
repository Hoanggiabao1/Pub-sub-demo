import pika
import json
import uuid
from datetime import datetime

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
SAMPLE_STUDENT_ID = "SV21020001"
SAMPLE_COURSE_CODE = "INT3105"

# Kết nối tới RabbitMQ Server đang chạy trên Docker (localhost)
connection = pika.BlockingConnection(
    pika.ConnectionParameters(RABBITMQ_HOST)
)
channel = connection.channel()

# Khai báo kênh vào 'dang_ky' kiểu fanout (message vào mọi queue được gắn với exchange này)
channel.exchange_declare(
    exchange=REGISTRATION_EXCHANGE,
    exchange_type=EXCHANGE_TYPE,
    durable=True,
)

# Hàm gửi thông báo đăng ký sinh viên vào exchange 'dang_ky'
def send_registration(student_id, course_code, credits, custom_id=None):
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

if __name__ == "__main__":
    # Gửi thông báo đăng ký 1 môn
    send_registration(
        student_id=SAMPLE_STUDENT_ID,
        course_code=SAMPLE_COURSE_CODE,
        credits=3,
    )
    # Đóng kết nối sau khi gửi xong
    connection.close()