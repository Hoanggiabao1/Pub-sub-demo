"# Publisher–Subscriber với RabbitMQ

Demo 4 chương trình Python độc lập cho bài tập thông báo đăng ký môn học. Publisher gửi một sự kiện JSON vào fanout exchange `registration_exchange`; RabbitMQ sao chép sự kiện đến queue riêng của từng subscriber.

## Yêu cầu

- Docker và Docker Compose
- Python 3.9+

## Chạy RabbitMQ

```powershell
docker compose up -d
```

RabbitMQ Management UI: <http://localhost:15672> (mặc định `guest` / `guest`).

## Cài thư viện và chạy chương trình

```powershell
python -m pip install -r requirements.txt
```

Mở bốn terminal tại thư mục dự án. Chạy mỗi subscriber trong một terminal:

```powershell
python Subscriber\Email.py
python Subscriber\HocPhi.py
python Subscriber\TKB.py
```

Sau đó chạy publisher:

```powershell
python Publisher\DangKy.py
```

Publisher cho phép nhập đăng ký, tạo dữ liệu ngẫu nhiên hoặc gửi lại một thông báo trong `sent_notifications.jsonl` bằng `notification_id`. Các subscriber khai báo durable queue và bind vào exchange; vì vậy hãy chạy mỗi subscriber ít nhất một lần để tạo queue trước khi đăng ký. Khi subscriber dừng, message vẫn nằm trong queue và sẽ được xử lý sau khi subscriber chạy lại.

Thông báo chứa `notification_id`, `student_id`, `course_code`, `credits` và `timestamp`. Queue durable, message persistent (`delivery_mode=2`) và xác nhận thủ công (`auto_ack=False`). Subscriber học phí ghi ID đã xử lý vào `processed_notifications_hoc_phi.txt` để bỏ qua sự kiện trùng.

Có thể đổi kết nối bằng các biến môi trường `RABBITMQ_HOST`, `RABBITMQ_PORT`, `RABBITMQ_USER` và `RABBITMQ_PASSWORD`. Mặc định kết nối tới RabbitMQ cục bộ trên `localhost:5672`."
