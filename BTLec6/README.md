# INT1405 · Lecture 06 · Consistency and Replication

Đây là Lab minh họa theo bốn mục tiêu học tập ở slide 02. Bản PDF Lecture 06 gồm 47 trang. Mục lục dự kiến có Lab nhưng slide 39–40 trình bày cache, Cassandra và Bigtable, sau đó là tài liệu đọc thêm. Bản này không có đề thực hành, bộ câu hỏi cuối chương hoặc bảng trọng số riêng. Số slide bên dưới là số in trên tiêu đề mỗi slide.

[Bài giải lý thuyết](Lecture06_Giai_Bai_Tap_Ly_Thuyet.docx) phân tích sáu nhóm ví dụ có sẵn. [Thuyết minh Lab](reports/Lecture06_Thuyet_Minh_Lab.docx) mô tả thiết kế mô phỏng, lệnh chạy, kết quả và giới hạn.

## Chạy bằng PowerShell

Dùng Python 3.10 trở lên, chỉ cần thư viện chuẩn. Các lệnh sau đã được kiểm tra với Python 3.14.3.

```powershell
Set-Location -LiteralPath 'D:\TailieuPTIT\CacHeThongPhanTan\BTLec6\lab'
python -B demo.py --case all --seed 6
python -B -m unittest discover -s . -v
```

Để trình bày riêng từng nội dung, chọn một lệnh trong nhóm sau.

```powershell
python -B demo.py --case traces
python -B demo.py --case sessions
python -B demo.py --case propagation --seed 6
python -B demo.py --case quorum
```

Tùy chọn `--log` nhận đường dẫn đến một tệp mới. Chương trình từ chối ghi đè nhật ký đã có. Dùng `--seed` để tái hiện lịch chọn nút khi đồng bộ. Các bước chuyển máy chủ và ngắt kết nối được xác định trong từng tình huống.

## Đối chiếu với nội dung học

| Nhóm | Slide | Cách kiểm tra trên [nhật ký demo](lab/demo.log) |
|---|---|---|
| `traces` | 08, 10, 12, 14 | Vết A có thứ tự chung, vết B không có. Cùng một vết có thể hợp lệ theo FIFO nhưng vi phạm quan hệ nhân quả. Hai thứ tự nộp tiền và cộng lãi tạo ra 132 USD và 130 USD. Đọc trước hàng rào S có thể gặp a, sau S thấy b. |
| `sessions` | 19–26 | MR giữ kết quả hộp thư ở 5 thư khi S2 mới có 2. RYW cho thấy cập nhật hồ sơ khi chuyển nút. MW áp dụng thư viện trước cấu hình. WFR giữ phản hồi cho tới khi có bài viết gốc. |
| `propagation` | 30–33 | S1 đẩy cập nhật sang S2, S3 kéo từ S2. Sau đó các nút trao đổi hai chiều. S5 ngoại tuyến lúc xóa, khi trở lại có v1 cũ. Sau đồng bộ cả năm nút đều giữ dấu xóa mới hơn. |
| `quorum` | 37–38 | Kiểm tra ba cặp (NR, NW), tính giao nhỏ nhất bằng cách liệt kê tập phiếu, mô phỏng nút dừng và tái hiện một lần đọc cũ. |

### Cách đọc kết quả quorum

Mỗi bản sao có một phiếu. Với N = 5, cần đồng thời NR + NW > 5 và NW > 2,5. Hai cột giao nhỏ nhất đếm số bản sao chung ít nhất khi xét mọi tập phiếu đủ kích thước.

| (NR, NW) | Giao đọc–ghi | Giao ghi–ghi | Hành vi |
|---|---:|---:|---|
| (1, 5) | 1 | 5 | Đọc được khi chỉ còn một nút. Ghi cần đủ năm nút. |
| (3, 3) | 1 | 1 | Còn ba nút thì đọc và ghi được. Còn hai nút thì cả hai thao tác đều thiếu phiếu. |
| (2, 2) | 0 | 0 | Cấu hình bị từ chối. Phản ví dụ minh họa riêng dùng S1, S2 có v2 và S3, S4 chỉ có v1. |

Trong lần đọc (3, 3), S5 và S4 chưa có dữ liệu nhưng S3 đã giữ v1. Chương trình chọn bản mới nhất trong ba phản hồi nên trả v1. Giao của hai tập phiếu bảo đảm có nút chung. Cách chọn phiên bản và quy tắc xử lý ghi cũng ảnh hưởng đến kết quả.

## Mã nguồn và giới hạn

- [demo.py](lab/demo.py) tìm cách xen kẽ các thao tác trên một biến x, kiểm tra ràng buộc thứ tự và tái hiện bốn nhóm tình huống. Bộ kiểm tra nhân quả và FIFO dùng các nhãn ghi phân biệt và giả định mỗi quan sát liệt kê đủ các phép ghi như ví dụ trong chương.
- [replication.py](lab/replication.py) mô phỏng S1–S5 bằng năm đối tượng có lịch sử riêng. Mỗi cập nhật kèm vector phụ thuộc. Nút nhận giữ tin đến sớm trong vùng đệm. Phiên mang theo hai vector cho lịch sử đọc và ghi. Nút không lấy đủ cập nhật cần thiết sẽ báo `Unavailable`.
- Quy ước của mô phỏng là so sánh cặp thời gian logic và ID nguồn để chọn bản mới nhất khi cần phân xử. Mỗi vòng gossip cho từng nút đang hoạt động chọn một nút khác và trao đổi các bản ghi còn thiếu. Với thao tác xóa, `None` là giá trị trả về cho khóa đã xóa và bản ghi tombstone vẫn được giữ trong lịch sử.
- [test_replication.py](lab/test_replication.py) và [tests.log](lab/tests.log) gồm 14 kiểm thử đơn vị và 16 kiểm thử tích hợp. Trong đó có phép thử 100 cặp tập đọc và ghi với ngưỡng (3, 3), chuyển máy chủ, gửi lặp, đảo thứ tự cập nhật và nối lại nút giữ dữ liệu cũ.

Chương trình chạy trong bộ nhớ của một tiến trình. Các lần ghi quorum được xử lý tuần tự. Việc tắt nút chỉ thay đổi trạng thái hoạt động trong mô hình. Lab chưa mô phỏng sự cố giữa chừng khi đang ghi, thu hồi tombstone, lưu bền vững hoặc mạng vật lý. Số vòng đồng bộ là kết quả của lịch thử đã chọn.
