# INT1405 · Lecture 05 · 2PC Simulator

Bài thực hành theo slide 53–54. Chương trình dùng bốn tiến trình TCP trên `127.0.0.1` gồm một điều phối viên COORD và ba nút tham gia P1, P2, P3. Mỗi nút có một tệp WAL riêng. Giao dịch 101 đề nghị tăng bộ đếm của từng nút thêm một đơn vị.

## Chạy trên Windows

Dùng PowerShell và Python 3.10 trở lên. Chương trình chỉ dùng thư viện chuẩn. Mỗi lệnh demo tự khởi chạy bốn máy chủ trên các cổng động, thực hiện tình huống, kiểm tra kết quả rồi dừng các tiến trình con.

```powershell
Set-Location -LiteralPath 'D:\TailieuPTIT\CacHeThongPhanTan\BTLec5\lab'
python -B demo_2pc.py --case abort
python -B demo_2pc.py --case commit
python -B demo_2pc.py --case recovery
python -B demo_2pc.py --case blocking
python -B -m unittest discover -s tests -v
```

Từng lần chạy dùng thư mục mới trong `lab\runs`. Dòng cuối của demo cho biết vị trí lưu. Có thể thêm `--output` kèm đường dẫn tới một thư mục chưa tồn tại. Bốn lần chạy đã kiểm tra được lưu tại [lab/evidence](lab/evidence). Mỗi thư mục có nhật ký console `trace.log`, kết quả `result.json` và bốn tệp `.jsonl` của các nút. Cùng một mã 101 được dùng trong bốn môi trường WAL độc lập.

## Các tình huống để trình bày

| Lệnh sau `--case` | Điểm cần quan sát | Kết quả ghi nhận | Giá trị P1, P2, P3 |
|---|---|---|---|
| [abort](lab/evidence/abort/trace.log) | Đúng mẫu slide 54. P3 mô phỏng xung đột khóa. P1 và P2 đã ở READY nên hủy phần cập nhật đang chờ. | GLOBAL_ABORT, 3 ACK | [0, 0, 0] |
| [commit](lab/evidence/commit/trace.log) | Ba phiếu VOTE_COMMIT hợp lệ cho phép COORD cam kết. | GLOBAL_COMMIT, 3 ACK | [1, 1, 1] |
| [recovery](lab/evidence/recovery/trace.log) | COORD dừng ngay sau khi ghi GLOBAL_COMMIT và trước khi gửi. Tiến trình mới đọc cùng WAL và phát lại quyết định. | GLOBAL_COMMIT, 3 ACK | [1, 1, 1] |
| [blocking](lab/evidence/blocking/trace.log) | P2 dừng sau khi gửi phiếu. COORD dừng sau khi nhận phiếu và chưa ghi quyết định. P2 khởi động lại trước, cả ba nút ở READY. COORD phục hồi từ WAIT và quyết định hủy. | GLOBAL_ABORT, 3 ACK | [0, 0, 0] |

Để theo dõi nhanh tình huống ở slide 54, đọc ba tệp sau từ thư mục `lab`.

```powershell
Get-Content -LiteralPath .\evidence\abort\trace.log
Get-Content -LiteralPath .\evidence\abort\P3.jsonl
Get-Content -LiteralPath .\evidence\abort\COORD.jsonl
```

Trong kịch bản có sự cố, mã thoát 70 là điểm dừng có chủ đích của tiến trình thử nghiệm. So sánh các dòng Start và Reboot để thấy PID thay đổi. Khi khởi động lại, mỗi nút dùng lại đúng tệp WAL của lần chạy đó. Các dòng của các tiến trình có thể xen kẽ khác nhau giữa các lần chạy.

## Giao thức và dữ liệu bền vững

[Máy trạng thái 2PC](lab/two_phase_commit.py) xử lý từng giao dịch theo mã riêng. [Chương trình demo](lab/demo_2pc.py) khởi động các nút, tạo lỗi và xác nhận kết quả.

1. COORD ghi `START_2PC`, vào WAIT, ghi và gửi `VOTE_REQUEST` đến từng nút qua TCP. Mỗi yêu cầu và phản hồi JSON kết thúc bằng một ký tự xuống dòng.
2. Participant ghi `INIT`, kiểm tra tài nguyên rồi ghi phiếu trước khi trả lời. `VOTE_COMMIT` đưa nút vào READY và giữ quyền tăng bộ đếm. `VOTE_ABORT` đưa nút vào ABORTED. Trong demo abort, tùy chọn `vote_abort` cưỡng bức nhánh xung đột tại P3. Kiểm thử đơn vị còn kiểm tra giao dịch thứ hai bị từ chối khi giao dịch thứ nhất đang giữ tài nguyên.
3. COORD kiểm tra mã giao dịch, tên nút và nội dung phiếu. Chỉ khi đủ ba phiếu đồng ý hợp lệ, COORD mới ghi `GLOBAL_COMMIT`. Thiếu phiếu, hết hạn, sai phản hồi hoặc có phiếu hủy đều dẫn tới `GLOBAL_ABORT`. COORD ghi quyết định trước khi gửi.
4. Participant ghi quyết định, áp dụng hoặc hủy thay đổi rồi ghi ACK trước khi phản hồi trực tiếp. Khi biết kết quả qua truy vấn phục hồi, nút ghi và áp dụng quyết định, sau đó xác nhận khi COORD gửi lại. COORD lưu `ACK_RECEIVED` riêng cho từng nút và gửi lại cho các nút chưa xác nhận.
5. Mỗi lần ghi WAL đều gọi `flush()` và `os.fsync()`. Khi đọc lại, chương trình bỏ qua dòng cuối chưa kết thúc và cắt phần dở trước lần ghi tiếp. Dòng JSON hoàn chỉnh nhưng sai cú pháp gây lỗi. Quyết định trùng không tăng bộ đếm lần thứ hai. Nút từ chối COMMIT nếu chưa có phiếu đồng ý bền vững.

Khi COORD khởi động lại, giao dịch có `START_2PC` nhưng chưa có quyết định sẽ được hủy. Nếu đã có quyết định, COORD giữ kết quả cũ. Participant có INIT nhưng chưa ghi phiếu sẽ hủy cục bộ. Participant có `VOTE_COMMIT` và chưa nhận kết quả phải giữ READY, truy vấn COORD và chờ khi COORD chưa liên lạc được. Quá hạn ở READY không cho phép tự quyết định.

## Kiểm thử và tiêu chí ở slide 54

[Kết quả kiểm thử](lab/tests.log) trên Python 3.14.3 ghi nhận 48/48 đạt. Bộ [16 kiểm thử đơn vị](lab/tests/test_2pc_unit.py) kiểm tra trạng thái, thứ tự ghi WAL, lỗi đồng bộ, khôi phục, khóa và phát lại. Bộ [32 kiểm thử tích hợp](lab/tests/test_2pc_failures.py) dùng các tiến trình, socket và WAL riêng, gồm lỗi trước và sau khi ghi, mất phiếu, mất quyết định, mất ACK, tin lặp, truy vấn khi bị chặn và khởi động lại.

| Tiêu chí | Trọng số | Minh chứng |
|---|---:|---|
| 2PC Protocol & State Machines | 40% | Hai pha, ba phiếu, nhánh commit/abort, trạng thái READY và ACK ở cả ba nút. |
| Stable Storage Write-Ahead Logging | 30% | [WAL của COORD](lab/evidence/abort/COORD.jsonl), [WAL của P3](lab/evidence/abort/P3.jsonl) và kiểm thử đồng bộ trước khi trả lời. |
| Failure Injection & Log Recovery Test | 20% | Hai thời điểm dừng khác nhau của COORD và lần khởi động lại P2 ở READY trong các ca recovery và blocking. |
| Design Report & Documentation | 10% | [Thuyết minh thiết kế Lab](reports/Lecture05_Thuyet_Minh_Lab.docx), lệnh chạy và nhật ký thực tế. |

**Phạm vi.** Lab mô phỏng một bộ đếm tại mỗi nút trên cùng một máy. Thử nghiệm dừng và khởi động lại tiến trình, giữ nguyên WAL. Chưa kiểm tra mất điện vật lý, hỏng ổ đĩa, phân hoạch mạng thật hoặc tích hợp cơ sở dữ liệu XA. Tính chất chặn của 2PC vẫn tồn tại nếu không có nguồn cung cấp quyết định.
