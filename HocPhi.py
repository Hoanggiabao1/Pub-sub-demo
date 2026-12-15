import pika
import json
from typing import Dict

RABBITMQ_HOST = "localhost"
REGISTRATION_EXCHANGE = "dang_ky"
EXCHANGE_TYPE = "fanout"
HOC_PHI_QUEUE = "hoc_phi_queue"
UTF_8_ENCODING = "utf-8"

STUDENT_ID_FIELD = "student_id"
COURSE_CODE_FIELD = "course_code"
CREDITS_FIELD = "credits"
NOTIFICATION_ID_FIELD = "notification_id"

HOC_PHI_CONFIRMED_MESSAGE = (
    " [hoc_phi SERVICE] Đã gửi hoc_phi xác nhận cho SV {student_id} "
    "đăng ký môn {course_code} với tổng số tiền là {total_fee} VNĐ"
)
HOC_PHI_WAITING_MESSAGE = "[hoc_phi SERVICE] Đang chờ thông báo..."
PRICE_PER_CREDIT = 1000000
HOC_PHI_TUNG_HOC_SINH: Dict[str, int] = {}
PROCESSED_NOTIFICATION_IDS = set()

# Kết nối tới RabbitMQ Server
connection = pika.BlockingConnection(
    pika.ConnectionParameters(RABBITMQ_HOST)
)
channel = connection.channel()

# Khai báo exchange của publisher và queue riêng
channel.exchange_declare(
    exchange=REGISTRATION_EXCHANGE,
    exchange_type=EXCHANGE_TYPE,
    durable=True,
)
channel.queue_declare(queue=HOC_PHI_QUEUE, durable=True)

# Nối queue với exchange
channel.queue_bind(
    exchange=REGISTRATION_EXCHANGE,
    queue=HOC_PHI_QUEUE,
)

# Định nghĩa hàm xử lý khi có tin nhắn rơi vào queue
def callback(ch, method, properties, body):
    data = json.loads(body.decode(UTF_8_ENCODING))
    notification_id = data[NOTIFICATION_ID_FIELD]
    if notification_id in PROCESSED_NOTIFICATION_IDS:
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    student_id = data[STUDENT_ID_FIELD]
    HOC_PHI_TUNG_HOC_SINH[student_id] = (
        HOC_PHI_TUNG_HOC_SINH.get(student_id, 0)
        + data[CREDITS_FIELD] * PRICE_PER_CREDIT
    )
    PROCESSED_NOTIFICATION_IDS.add(notification_id)

    print(
        HOC_PHI_CONFIRMED_MESSAGE.format(
            student_id=student_id,
            course_code=data[COURSE_CODE_FIELD],
            total_fee=HOC_PHI_TUNG_HOC_SINH[student_id],
        )
    )
    ch.basic_ack(delivery_tag=method.delivery_tag)

# Đăng ký nhận tin nhắn từ 'hoc_phi_queue'
channel.basic_consume(
    queue=HOC_PHI_QUEUE,
    on_message_callback=callback,
    auto_ack=False,
)
print(HOC_PHI_WAITING_MESSAGE)
# Bắt đầu vòng lặp lắng nghe liên tục
channel.start_consuming()
