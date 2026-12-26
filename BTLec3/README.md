# INT1405 · Lecture 03 · Logical Clock Simulator

Bài thực hành theo slide 52–54 của *Time & Synchronization*. Hai bài ở slide 50–51 nằm trong tài liệu Word ở thư mục này. Thư mục `reports` chứa thuyết minh Lab và sơ đồ ba luồng.

## Chạy trên Windows

Dùng Python 3.10 trở lên với thư viện chuẩn. Các lệnh sau dùng PowerShell. Tên tệp log khi chạy thử khác với tên các bản ghi đã lưu để tiện đối chiếu.

```powershell
Set-Location -LiteralPath 'D:\TailieuPTIT\CacHeThongPhanTan\BTLec3\lab'
python -B logical_clock_simulator.py --demo
python -B logical_clock_simulator.py --events 12 --seed 2026 --log run.log
python -B -m unittest discover -s . -v
```

- Không truyền tùy chọn thì chương trình mô phỏng 12 lượt ngẫu nhiên mỗi luồng và ghi vào `logical_clock_simulator.log`.
- `--demo` chỉ định thứ tự thao tác để trình bày. Ba luồng chạy đúng các hàm gửi, nhận và cập nhật đồng hồ như chế độ ngẫu nhiên. Mỗi lần gửi phải có lần nhận tương ứng trước khi bộ điều phối chuyển sang bước kế tiếp.
- `--delay-max` tính bằng giây. Đặt bằng 0 để bỏ thời gian chờ giữa các lượt. `--quiet` chỉ in dòng tổng hợp ra màn hình, tệp log vẫn chứa mọi sự kiện.
- `--seed` khởi tạo bộ sinh ngẫu nhiên riêng của từng luồng. Lịch chạy của hệ điều hành có thể làm thay đổi thứ tự sự kiện và tình trạng hàng đợi. Dùng `--demo` khi cần lặp lại đúng một chuỗi sự kiện.

## Sơ đồ luồng và hàng đợi

```text
             Coordinator: START / DRAIN / demo commands
                  |                  |                  |
                  v                  v                  v
             Q0 (FIFO)          Q1 (FIFO)          Q2 (FIFO)
                  |                  |                  |
                  v                  v                  v
            P0 worker          P1 worker          P2 worker
            L0, VC0[3]         L1, VC1[3]         L2, VC2[3]
                  |                  |                  |
                  +------------------+------------------+
                                     v
                           Output Queue (FIFO)
                                     |
                                     v
                            Coordinator -> log

     Pi -- SEND (Lamport, vector, sender, target) --> Qj --> Pj
```

Mỗi luồng sở hữu một bộ đếm Lamport và một mảng ba phần tử khởi tạo bằng 0. Chỉ luồng đích đọc hàng đợi vào của nó. Dữ liệu, lệnh và trạng thái đều đi qua `queue.Queue`. Mỗi tin chứa bản sao bất biến của dấu thời gian. Mã tin là mã sự kiện gửi, ví dụ `P1#2` là sự kiện thứ hai của P1.

Trong chế độ ngẫu nhiên, mỗi lượt chọn LOCAL, SEND hoặc RECV theo trọng số 40, 40 và 20. RECV gặp hàng đợi trống thì chuyển thành LOCAL. Bộ điều phối đặt START vào cả ba hàng đợi trước khi chạy luồng đầu tiên. Sau khi nhận đủ ba READY, bộ điều phối đặt DRAIN sau mọi tin đã gửi. Các lần nhận nốt tin chờ được tính thêm vào tổng số sự kiện. Lệnh điều khiển và dòng cảnh báo không làm tăng đồng hồ.

## Đọc kết quả và đối chiếu rubric slide 54

| Tiêu chí | Trọng số | Cách kiểm tra |
|---|---:|---|
| Lamport Clock Update Mechanics | 25% | `Clock.tick` tăng 1 cho LOCAL và SEND. `Clock.receive` lấy max rồi tăng 1. Tại P2#2, max(1, 4) + 1 = 5. |
| Vector Clock Merge Logic | 35% | Khi P2 nhận, max theo từng vị trí của [0, 0, 1] và [2, 2, 0] cho [2, 2, 1]. P2 tăng phần tử của mình thành [2, 2, 2]. |
| Concurrency Conflict Detection | 20% | `vectors_are_concurrent` so sánh hai chiều trước khi gộp. Demo có một cảnh báo cho P2#1 và P1#2. Lần nhận cuối của P1 không báo vì [2, 2, 0] ≤ [2, 2, 3]. |
| Code Quality & Logging Transparency | 20% | `Worker` chạy ba luồng, `simulate` điều phối qua hàng đợi. Tra `Event`, `Msg`, `Before` và `Incoming` trong log để ghép từng lần nhận với lần gửi. |

Trong ví dụ của slide 54, [2, 1, 0] là vector của P1 ngay sau lần nhận từ P0. Demo ghi thêm thao tác P1 gửi sang P2. Theo quy tắc SEND ở slide 38, P1 tăng thành phần của mình trước khi gửi nên bản tin mang [2, 2, 0]. Dòng `CONFLICT DETECTED` so sánh sự kiện cục bộ trước đó với sự kiện gửi từ xa. Chính lần gửi và lần nhận của cùng một tin luôn có quan hệ nhân quả.

## Minh chứng đã lưu trong lab

| Tệp | Kết quả của lần chạy đã ghi |
|---|---|
| `demo.log` | 8 sự kiện gồm 2 LOCAL, 3 SEND, 3 RECV và 1 dòng cảnh báo. |
| `random.log` | 36 lượt ngẫu nhiên và 10 lần nhận bổ sung. Tổng cộng 16 LOCAL, 15 SEND, 15 RECV và 15 cảnh báo. |
| `tests.log` | 11 kiểm thử đơn vị và 5 kiểm thử tích hợp đều đạt trên Python 3.14.3. |

`test_logical_clock_simulator.py` tính lại hai đồng hồ từ chuỗi hành động, kiểm tra quy tắc FIFO theo từng cặp luồng, mã tin, cảnh báo và việc nhận đủ tin. Bộ kiểm thử có trường hợp chạy 1.000 lượt mỗi luồng với độ trễ bằng 0. Có thể chạy riêng để xem toàn bộ nhật ký.

```powershell
python -B logical_clock_simulator.py --events 1000 --seed 2026 --delay-max 0 --quiet --log stress-run.log
```

Ba luồng chạy trong một tiến trình trên cùng máy. Quan hệ đồng thời biểu thị hai sự kiện độc lập về nhân quả. Mô phỏng không đo thời gian vật lý hoặc độ trễ mạng thực tế.
