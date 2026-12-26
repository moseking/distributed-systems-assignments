# INT1405 · Lecture 04 · Distributed Leader Election Simulator

Slide 32 yêu cầu chọn Bully hoặc Ring. Bài này triển khai **Bully** theo slide 22–24 và kịch bản của slide 33. Mục tiêu là kiểm tra năm luồng trao đổi qua socket, tự phát hiện P5 dừng và thống nhất P4 là điều phối viên mới.

## Chạy trên Windows

Mở PowerShell và dùng Python 3.10 trở lên. Mã chỉ dùng thư viện chuẩn. Các lệnh sau tạo tệp log mới để giữ nguyên minh chứng đã lưu.

```powershell
Set-Location -LiteralPath 'D:\TailieuPTIT\CacHeThongPhanTan\BTLec4\lab'
python -B bully_lab.py --log run.log
python -B -m unittest discover -s . -v
```

Nếu bỏ `--log`, chương trình ghi `bully_run.log` trong thư mục hiện tại. Lần chạy thành công kết thúc với `[VERIFY] PASS` và mã thoát 0. Khi các nút chưa thống nhất trong thời gian quan sát, chương trình báo lỗi và trả mã khác 0.

Để so sánh trường hợp nút có ID thấp nhất khởi xướng ở slide 30 với trường hợp nút có ID cao thứ hai khởi xướng ở slide 24, chạy hai lệnh sau.

```powershell
python -B bully_lab.py --first 1 --log p1_run.log
python -B bully_lab.py --first 4 --log p4_run.log
```

Tùy chọn `--first` nhận giá trị từ 1 đến 4, mặc định là 2. Nó rút ngắn thời gian chờ trước khi nút đó tự khởi xướng. Mỗi nút vẫn phải tự phát hiện quá hạn hoặc nhận ELECTION từ một nút có ID thấp hơn. Nút thắng được xác định qua phản hồi và thời hạn chờ của thuật toán.

## Kiến trúc và giao thức

- `Node` chạy một luồng cho mỗi nút P1–P5. Mỗi luồng giữ một socket UDP riêng trên 127.0.0.1, dùng cổng do hệ điều hành cấp. Tất cả nút biết bảng địa chỉ của các nút còn lại. Địa chỉ nguồn xác định nút gửi trong phạm vi mô phỏng.
- `Bully` giữ trạng thái cục bộ, ID leader, hạn xử lý tiếp theo và số heartbeat nhận từ leader. Trao đổi liên nút đi qua socket. Mỗi gói chứa loại tin và một ID tham chiếu. Với HEARTBEAT, ID này là leader hiện tại. Trong bầu chọn, ID này là leader mà đợt bầu chọn đang thay thế.
- `Cluster` khởi tạo, dừng luồng leader và quan sát các bản sao trạng thái. Sau khi từng nút nhận ít nhất hai heartbeat từ P5, chương trình yêu cầu riêng P5 dừng, chờ luồng kết thúc và kiểm tra socket đã đóng. P1–P4 tự phát hiện lỗi mà không nhận thông báo dừng từ bộ chạy.
- `Trace` ghi mốc thời gian tương đối bằng đồng hồ đơn điệu. Khóa ghi log giữ thứ tự giữa các dòng hiển thị và tệp đầu ra. Để dễ đọc, chương trình chỉ in lần đầu mỗi nút nhận heartbeat từ một leader mới.

| Mốc cấu hình | Giá trị | Cách xử lý |
|---|---:|---|
| Chu kỳ HEARTBEAT | 100 ms | Leader phát tín hiệu cho các nút có ID thấp hơn. |
| Hạn phát hiện lỗi | 500 ms | Tính từ heartbeat gần nhất. Nếu heartbeat trở lại khi đang nghi ngờ, nút tiếp tục theo dõi. |
| Chờ trước khi khởi xướng | 80 hoặc 550 ms | Nút ưu tiên chờ 80 ms. Các nút còn lại chờ 550 ms. Khi nhận ELECTION từ dưới, nút trả OK và tiếp quản ngay nếu chưa bầu. |
| Chờ OK | 250 ms | Gửi ELECTION tới mọi ID cao hơn. Khi không nhận được OK trong hạn, ứng viên tự bầu và gửi COORDINATOR xuống các ID thấp hơn. |
| Chờ COORDINATOR | 800 ms | Sau OK đầu tiên, nút chờ thông báo thắng. Nếu hết hạn, nút bầu lại. |

## Đọc minh chứng

[Nhật ký thực thi](lab/trace_bully.log) ghi lại lần chạy mặc định. Sau khi P5 dừng, cả bốn nút ghi nhận quá hạn. P2 gửi ELECTION cho P3, P4 và P5. P3 trả OK cho P2 rồi gửi ELECTION cho P4 và P5. P4 trả OK cho cả P2 và P3, chỉ gửi một ELECTION đến P5. Sau khi hết hạn chờ, P4 công bố kết quả cho P1, P2, P3.

Bộ kiểm tra xác nhận P1, P2, P3 và P4 đều ghi nhận cùng leader, P4 ở trạng thái LEADER và ba nút kia đã nhận ít nhất hai heartbeat mới từ P4. Cổng, mốc thời gian và thứ tự xen kẽ giữa các luồng có thể thay đổi giữa các lần chạy.

### Chi phí bầu chọn trong ba lần chạy

Mỗi lần gửi tới một đích được tính là một thông điệp, kể cả khi P5 đã dừng. Một dòng liệt kê ba đích tương ứng ba lần gửi. Bảng dưới chỉ tính ELECTION, OK và COORDINATOR. Các dòng ghi nhận ở bên nhận và heartbeat không được cộng vào tổng.

| Nút khởi xướng | ELECTION | OK | COORDINATOR | Tổng | Leader mới |
|---|---:|---:|---:|---:|---|
| [P1](lab/trace_p1.log) | 10 | 6 | 3 | 19 | P4 |
| [P2](lab/trace_bully.log) | 6 | 3 | 3 | 12 | P4 |
| [P4](lab/trace_p4.log) | 1 | 0 | 3 | 4 | P4 |

Ở lượt P1 khởi xướng, số ELECTION là 4 + 3 + 2 + 1 = 10, đúng với công thức N(N − 1)/2 cho N = 5. Bốn lần gửi tới P5 không có phản hồi nên chỉ có 6 OK. Ở lượt P4 khởi xướng, chỉ có P5 có ID cao hơn P4. P4 chờ hết hạn rồi gửi kết quả tới ba nút còn lại.

### Đối chiếu rubric

| Tiêu chí ở slide 33 | Trọng số | Minh chứng |
|---|---:|---|
| Election Protocol Logic | 40% | Các nhánh ELECTION, OK và COORDINATOR trong [bully_lab.py](lab/bully_lab.py). Đổi nút khởi xướng vẫn bầu P4. Dừng tiếp P4 thì P3 thắng. |
| Automated Failure Detection | 30% | Kiểm tra cụm ổn định, quá hạn heartbeat, heartbeat quay lại và luồng P5 đã kết thúc. |
| Execution Trace Output | 20% | [trace_bully.log](lab/trace_bully.log) có chuỗi bầu chọn và xác nhận cuối. Kiểm thử CLI đối chiếu toàn bộ console với log. |
| Design Report | 10% | [Thuyết minh thiết kế hai trang](reports/Lecture04_Thuyet_Minh_Lab.docx) trình bày kiến trúc, bộ định thời và kết quả thực tế. |

[Nhật ký kiểm thử](lab/tests.log) ghi nhận 10 kiểm thử đơn vị và 5 kiểm thử tích hợp đều đạt trên Python 3.14.3. [Mã kiểm thử](lab/test_bully_lab.py) dùng thời gian giả lập cho từng chuyển trạng thái và luồng cùng socket thật cho các kiểm thử tích hợp.

**Giới hạn.** Các nút nằm trong một tiến trình trên một máy. Bài Lab mô phỏng nút dừng hẳn, chưa xử lý nút quay lại hoặc phân hoạch mạng. UDP có thể làm mất gói. Timeout kéo dài có thể gây nghi ngờ nhầm. Kết quả chỉ phản ánh các kịch bản đã kiểm tra.
