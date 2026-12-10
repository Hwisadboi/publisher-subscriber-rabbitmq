

## Thực nghiệm để trả lời 5 câu hỏi

### Câu 1 – Ba subscriber có cùng nhận được không?

Để cả ba subscriber đang chạy, sau đó phát một môn bằng lệnh `publisher.py register`. Kiểm tra ba terminal: Email, Học phí và Thời khóa biểu đều phải hiển thị cùng `message_id`.

### Câu 2 – Nếu cả ba chương trình cùng đọc một queue thì sao?

Không được dùng chung queue cho ba subscriber trong mô hình broadcast này. Nhiều consumer trên cùng một queue là competing consumers: RabbitMQ phân phối mỗi message cho một consumer để xử lý, chứ không nhân bản message cho tất cả consumer. Do đó một thông báo có thể chỉ tới Email hoặc Học phí hoặc Thời khóa biểu. Cách đúng là mỗi subscriber có queue riêng và tất cả queue bind vào exchange fanout.

Có thể quan sát ba queue riêng trong RabbitMQ Management UI tại mục **Queues and Streams**.

### Câu 3 – Tắt Học phí, đăng ký 5 môn rồi bật lại

1. Đảm bảo đã chạy `tuition_subscriber.py` ít nhất một lần để queue `course.registration.tuition` được tạo và bind.
2. Nhấn `Ctrl+C` ở terminal Học phí để dừng consumer.
3. Trong terminal publisher, đăng ký 5 môn, có thể dùng 5 lệnh sau:

```powershell
python publisher.py register --student-id SV002 --course-id CS101 --credits 3
python publisher.py register --student-id SV002 --course-id CS102 --credits 2
python publisher.py register --student-id SV002 --course-id CS103 --credits 3
python publisher.py register --student-id SV002 --course-id CS104 --credits 4
python publisher.py register --student-id SV002 --course-id CS105 --credits 2
```

4. Chạy lại `python tuition_subscriber.py --price-per-credit 500000`.

Queue durable đã tồn tại, message persistent và chưa được ACK nên các message chờ trong queue sẽ được xử lý khi subscriber chạy lại. Với cấu hình này, Học phí nhận đủ 5 thông báo. Nếu queue chưa được tạo/bind trước lúc phát, hoặc dùng queue không durable/message không persistent, thông báo có thể bị mất khi subscriber offline; cần tạo queue durable, bind trước và gửi persistent message.

### Câu 4 – Thêm chương trình Thống kê sĩ số

Mở terminal mới và chạy:

```powershell
python statistics_subscriber.py
```

Sau đó đăng ký một môn mới. Subscriber Thống kê nhận thông báo qua queue riêng `course.registration.statistics`. Không cần sửa `publisher.py` hay ba subscriber cũ.

### Câu 5 – Một thông báo bị gửi hai lần

1. Tạo một thông báo mới và sao chép `message_id`.
2. Gửi lại đúng thông báo đó bằng `publisher.py resend --message-id <MESSAGE_ID>`.
3. Quan sát terminal Học phí: lần gửi lại phải hiện `BỎ QUA thông báo trùng` và tổng tiền không đổi.

Nếu chỉ cộng tiền mà không kiểm tra trùng, hệ thống có thể thu tiền hai lần. Trong chương trình này, `message_id` là khóa chính của bảng `charges`; `INSERT OR IGNORE` đảm bảo một ID chỉ được ghi nhận một lần. Đây là cơ chế idempotent cho thao tác tính học phí.

## Kết quả thực nghiệm (ảnh chụp màn hình)

### RabbitMQ tạo queue riêng cho từng subscriber

RabbitMQ Management hiển thị ba queue `course.registration.email`, `course.registration.timetable` và `course.registration.tuition` ở trạng thái `running`. Đây là bằng chứng các queue riêng đã được khai báo trên broker.

![RabbitMQ hiển thị ba queue subscriber](screenshots/01-rabbitmq-overview.webp)

### Publisher phát thông báo đăng ký môn

Lệnh đăng ký môn `CS101` cho sinh viên `SV001` với 3 tín chỉ được gửi tới exchange `course.registration`. Publisher in ra `message_id` để nhận diện thông báo.

![Publisher phát thông báo đăng ký môn CS101](screenshots/02-publisher-register.webp)

### Subscriber Học phí xử lý 5 thông báo

Ảnh cho thấy subscriber Học phí xử lý năm môn của `SV002`. Với đơn giá 500.000 VND/tín chỉ, tổng học phí được ghi nhận là 7.000.000 VND.

![Subscriber Học phí xử lý năm môn](screenshots/03-tuition-five-courses.webp)

### Publisher gửi lại một thông báo cũ

Publisher gửi lại thông báo của môn `CS105`. `message_id` được giữ nguyên, thay vì tạo một mã mới, nên subscriber có thể nhận diện đây là thông báo đã xử lý trước đó.

![Publisher gửi lại thông báo CS105](screenshots/04-publisher-resend-cs105.webp)

### Kiểm tra xử lý trùng ở subscriber Học phí

Sau khi nhận lại thông báo có cùng `message_id`, subscriber Học phí hiển thị `BỎ QUA thông báo trùng`. Tổng học phí vẫn là 7.000.000 VND, không bị cộng lần thứ hai.

![Subscriber Học phí bỏ qua thông báo trùng](screenshots/05-tuition-idempotency.webp)

### Gửi lại một thông báo đăng ký khác

Ảnh ghi lại lệnh gửi lại thông báo đăng ký môn `CS101` của `SV001`. Publisher hiển thị lại chính `message_id` ban đầu.

![Publisher gửi lại thông báo CS101](screenshots/06-publisher-resend-cs101.webp)

### Subscriber Thống kê nhận thông báo

Subscriber Thống kê nhận các thông báo và in số lượt theo từng mã môn. Cơ sở dữ liệu của subscriber lưu `message_id` duy nhất, vì vậy một thông báo gửi lại không làm tăng số lượt lần thứ hai.

![Subscriber Thống kê số lượt đăng ký theo môn](screenshots/07-statistics-subscriber.webp)

