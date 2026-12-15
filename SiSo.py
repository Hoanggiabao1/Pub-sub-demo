import json
from typing import Dict, Set

import pika

RABBITMQ_HOST = "localhost"
REGISTRATION_EXCHANGE = "dang_ky"
EXCHANGE_TYPE = "fanout"
SISO_QUEUE = "siso_queue"
UTF_8_ENCODING = "utf-8"

STUDENT_ID_FIELD = "student_id"
COURSE_CODE_FIELD = "course_code"

SISO_UPDATED_MESSAGE = (
    " [SISO SERVICE] Môn {course_code} hiện có {student_count} sinh viên"
)
SISO_WAITING_MESSAGE = "[SISO SERVICE] Đang chờ thông báo..."

STUDENTS_BY_COURSE: Dict[str, Set[str]] = {}

connection = pika.BlockingConnection(
    pika.ConnectionParameters(RABBITMQ_HOST)
)
channel = connection.channel()

channel.exchange_declare(
    exchange=REGISTRATION_EXCHANGE,
    exchange_type=EXCHANGE_TYPE,
    durable=True,
)
channel.queue_declare(queue=SISO_QUEUE, durable=True)
channel.queue_bind(
    exchange=REGISTRATION_EXCHANGE,
    queue=SISO_QUEUE,
)


def callback(ch, method, properties, body):
    data = json.loads(body.decode(UTF_8_ENCODING))
    course_code = data[COURSE_CODE_FIELD]
    student_id = data[STUDENT_ID_FIELD]

    students = STUDENTS_BY_COURSE.setdefault(course_code, set())
    students.add(student_id)

    print(
        SISO_UPDATED_MESSAGE.format(
            course_code=course_code,
            student_count=len(students),
        )
    )
    ch.basic_ack(delivery_tag=method.delivery_tag)


channel.basic_consume(
    queue=SISO_QUEUE,
    on_message_callback=callback,
    auto_ack=False,
)
print(SISO_WAITING_MESSAGE)
channel.start_consuming()