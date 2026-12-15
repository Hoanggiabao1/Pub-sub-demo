import pika
import json

RABBITMQ_HOST = "localhost"
REGISTRATION_EXCHANGE = "dang_ky"
EXCHANGE_TYPE = "fanout"
TKB_QUEUE = "tkb_queue"
UTF_8_ENCODING = "utf-8"

STUDENT_ID_FIELD = "student_id"
COURSE_CODE_FIELD = "course_code"

TKB_CONFIRMED_MESSAGE = (
    " [TKB SERVICE] Đã gửi TKB xác nhận cho SV {student_id} "
    "đăng ký môn {course_code}"
)
TKB_WAITING_MESSAGE = "[TKB SERVICE] Đang chờ thông báo..."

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
channel.queue_declare(queue=TKB_QUEUE, durable=True)

# Nối queue với exchange
channel.queue_bind(
    exchange=REGISTRATION_EXCHANGE,
    queue=TKB_QUEUE,
)


# Định nghĩa hàm xử lý khi có tin nhắn rơi vào queue
def callback(ch, method, properties, body):
    data = json.loads(body.decode(UTF_8_ENCODING))
    print(
        TKB_CONFIRMED_MESSAGE.format(
            student_id=data[STUDENT_ID_FIELD],
            course_code=data[COURSE_CODE_FIELD],
        )
    )
    ch.basic_ack(delivery_tag=method.delivery_tag)

# Đăng ký nhận tin nhắn từ 'TKB_queue'
channel.basic_consume(
    queue=TKB_QUEUE,
    on_message_callback=callback,
    auto_ack=False,
)
print(TKB_WAITING_MESSAGE)
# Bắt đầu vòng lặp lắng nghe liên tục
channel.start_consuming()
