# Pub/Sub đăng ký môn học

## Chạy chương trình

Khởi động RabbitMQ và cài thư viện:

```powershell
docker compose up -d
pip install -r requirements.txt
```

Mở mỗi subscriber trong một cửa sổ PowerShell riêng, tại thư mục gốc dự án:

```powershell
python .\Email.py
python .\HocPhi.py
python .\TKB.py
```

Publisher có bốn case:

| Lệnh | Nội dung |
|---|---|
| `python .\DangKy.py 1` | Gửi một đăng ký |
| `python .\DangKy.py 2` | Một sinh viên đăng ký năm môn |
| `python .\DangKy.py 3` | Năm sinh viên đăng ký cùng một môn |
| `python .\DangKy.py 4` | Gửi cùng một `notification_id` hai lần |

## Trả lời 5 câu hỏi

### 1. Đăng ký một môn thì Email, Học phí và Thời khóa biểu có đều nhận được không?

Có. Exchange `dang_ky` có kiểu `fanout`. Mỗi service khai báo queue riêng và bind queue đó vào exchange, nên một đăng ký được chuyển tới từng queue. Chạy `Email.py`, `HocPhi.py`, `TKB.py`, rồi chạy `python .\DangKy.py 1`. Cả ba subscriber sẽ in thông tin đăng ký.

<p align="center">
  <img src="Anh_bang_chung/Hinh1.1.png" alt="alt text" width="48%">
  <img src="Anh_bang_chung/Hinh1.2.png" alt="alt text" width="48%">
</p>
<p align="center">
  <img src="Anh_bang_chung/Hinh1.3.png" alt="alt text" width="48%">
  <img src="Anh_bang_chung/Hinh1.4.png" alt="alt text" width="48%">
</p>

### 2. Nếu cả ba chương trình cùng đọc một hàng đợi thì chuyện gì xảy ra? Vì sao?

Message trong queue được giao cho một consumer trong nhóm, không được nhân bản để cả ba cùng xử lý. Vì vậy một message có thể chỉ được Học phí khi Email và Thời khóa biểu không nhận được. Tạm đổi `EMAIL_QUEUE`, `HOC_PHI_QUEUE` và `TKB_QUEUE` thành cùng tên, ví dụ `queue`, rồi khởi động lại ba service. Chạy `python .\DangKy.py 2` và quan sát log. Phân phối cụ thể có thể thay đổi; không giả định mỗi service nhận đúng số message bằng nhau.

<p align="center">
  <img src="Anh_bang_chung/Hinh2.1.png" alt="alt text" width="48%">
  <img src="Anh_bang_chung/Hinh2.2.png" alt="alt text" width="48%">
</p>
<p align="center">
  <img src="Anh_bang_chung/Hinh2.3.png" alt="alt text" width="48%">
  <img src="Anh_bang_chung/Hinh2.4.png" alt="alt text" width="48%">
</p>

Muốn cả ba service đều xử lý mỗi đăng ký, hãy giữ một queue riêng cho mỗi service và bind cả ba queue vào exchange fanout.

### 3. Tắt Học phí, đăng ký năm môn rồi bật lại: có nhận đủ không?

Có, nếu `hoc_phi_queue` đã được tạo và bind trước khi tắt service.Queue được khai báo durable và publisher gửi persistent messages, nên các message sẽ chờ trong RabbitMQ khi Học phí dừng. Chạy `HocPhi.py` một lần để queue được tạo, dừng bằng `Ctrl+C`, chạy `python .\DangKy.py 2`, rồi khởi động lại `HocPhi.py`. Subscriber sẽ xử lý các đăng ký đang chờ.

<p align="center">
  <img src="Anh_bang_chung/Hinh3.1.png" alt="alt text" width="48%">
  <img src="Anh_bang_chung/Hinh3.2.png" alt="alt text" width="48%">
</p>
<p align="center">
  <img src="Anh_bang_chung/Hinh3.3.png" alt="alt text" width="48%">
  <img src="Anh_bang_chung/Hinh3.4.png" alt="alt text" width="48%">
</p>


### 4. Thêm chương trình thống kê sĩ số có cần sửa chương trình Đăng ký không?

Không.Tạo `SiSo.py` đã với queue riêng `siso_queue` và bind queue đó vào `dang_ky`. Publisher không cần biết service nào đang đăng ký nhận message. Sau đó chạy `SiSo.py`, rồi chạy `python .\DangKy.py 3`. Sĩ số mỗi môn sẽ tăng theo các sinh viên đăng ký nhờ đó thống kê được sĩ số

<p align="center">
  <img src="Anh_bang_chung/Hinh4.1.png" alt="alt text" width="48%">
  <img src="Anh_bang_chung/Hinh4.2.png" alt="alt text" width="48%">
</p>

### 5. Một thông báo gửi hai lần thì Học phí có bị cộng hai lần không?

Có. Chạy `HocPhi.py`, sau đó chạy `python .\DangKy.py 4`. Học phí chỉ được cộng 2 lần.
<p align="center">
  <img src="Anh_bang_chung/Hinh5.1.png" alt="alt text" width="48%">
  <img src="Anh_bang_chung/Hinh5.2.png" alt="alt text" width="48%">
</p>

Sửa lại bằng cách check `notification_id`, nếu id đó chưa được nhận thì gửi đã nhận rồi thì không gửi nữa.

<p align="center">
  <img src="Anh_bang_chung/Hinh5.3.png" alt="alt text" width="48%">
  <img src="Anh_bang_chung/Hinh5.4.png" alt="alt text" width="48%">
</p>
<p align="center">
  <img src="Anh_bang_chung/Hinh5.5.png" alt="alt text" width="48%">
</p>