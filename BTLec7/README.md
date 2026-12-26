# INT1405 · Lecture 07 · Client-Centric Consistency Session Proxy Simulator

[Bài giải 4 câu ở slide 35–36](Lecture07_Giai_Bai_Tap_Ly_Thuyet.docx) · [Thuyết minh Lab theo slide 37–38](reports/Lecture07_Thuyet_Minh_Lab.docx) · [Kết quả kiểm thử](lab/logs/TEST_RESULTS.md)

Khi người dùng vừa đổi tên thành Alice ở S1 rồi đọc từ S2, S2 vẫn chưa có lần ghi này. Chương trình cho thấy proxy tạm giữ yêu cầu, lấy đúng bản ghi bị thiếu và kiểm tra lại hai điều kiện của phiên trước khi trả lời. Các bản sao có dữ liệu và đồng hồ riêng.

## Chạy ngay trên Windows

Mở PowerShell trong thư mục `BTLec7`. Dùng Python 3.10 trở lên. Mã chạy đặt trong `lab` và dùng thư viện chuẩn. Có thể sao chép riêng thư mục này để chạy. Nếu đang ở trong `lab`, bỏ qua dòng đầu.

~~~powershell
Set-Location -LiteralPath .\lab
python -B main.py --scenario ryw --output run
python -B main.py --scenario all --delay 0.05 --output run
python -B tests/run_tests.py --output run
python -B -m unittest discover -s tests -v
~~~

- Lệnh demo đầu chạy ví dụ của slide 38. Lệnh sau chạy cả năm kịch bản, mỗi kịch bản khởi tạo lại ba bản sao. Đổi `all` thành một tên trong bảng dưới để chạy riêng.
- `--delay` tính bằng giây cho mỗi lượt truyền bản ghi. Demo nhận giá trị từ 0 đến 0,5 vì thời gian chờ của đường truyền là 0,5 giây. Ca T26 kiểm tra trường hợp quá hạn bằng đồng hồ mô phỏng.
- Hai lệnh kiểm thử chạy **cùng một bộ**. Lệnh dùng `run_tests.py` ghi thêm tệp Markdown và JSON. Tham số `--output run` lưu lần chạy mới vào `lab/run`. Nếu bỏ tham số này, chương trình dùng `lab/logs` và thay các tệp cùng tên ở đó.
- Giao diện tùy chọn dùng Tkinter. Lệnh `python -B main.py --gui` cho phép bấm **Next actual operation** để theo dõi từng bước của ví dụ Alice. Bước cuối đọc kết quả đã lưu trong `logs/test_results.json`. Chạy `python -B tests/run_tests.py` nếu cần cập nhật kết quả hiển thị. Giao diện không cần thiết cho các lệnh trên.

## Đọc kết quả

Bản ghi đi kèm được tạo trên Python 3.14.3, với độ trễ cấu hình 0,05 giây mỗi lượt truyền. Mỗi tệp .log có tệp .json cùng tên chứa sự kiện và trạng thái cuối.

| Kịch bản | Dấu hiệu cần kiểm tra |
|---|---|
| [ryw](lab/logs/demo_ryw.log) | W1 có mã S1:1. ACK ở S1 đưa V_write lên (1, 0, 0). S2 có (0, 0, 0) nên MR đạt nhưng RYW trượt. Chỉ sau khi nhận S1:1 và kiểm tra lại, S2 mới trả Alice. |
| [mr](lab/logs/demo_mr.log) | Hộp thư ở slide 27 do người khác cập nhật. Máy khách đã thấy 5 thư ở S1. S2 mới có 3 thư. Lượt đầu tắt tự đồng bộ để kiểm tra việc chặn đọc. Lượt thử lại lấy riêng S1:2 và trả 5 thư. V_write vẫn bằng (0, 0, 0). |
| [sessions](lab/logs/demo_sessions.log) | Hai phiên A và B dùng chung ba bản sao. S3 ban đầu trượt cả MR và RYW với A. Sau khi lấy S1:1 và S2:1, S3 đạt (1, 1, 0). Hai vector của B giữ nguyên (0, 1, 0). Vector phiên trong JSON là của A. |
| [failure](lab/logs/demo_failure.log) | Khi chặn liên kết S1 → S2, lượt đọc thất bại và V_read không đổi. Sau khi mở lại liên kết, R1 trả về Alice. |
| [convergence](lab/logs/demo_convergence.log) | Hai lần ghi đồng thời vào cùng khóa. Sau khi đồng bộ chủ động, ba bản sao đều chọn blue với đồng hồ (1, 1, 0). |

## Thiết kế

1. [SessionProxy](lab/proxy/session_proxy.py) giữ một phiên cho mỗi đối tượng proxy. Sau ACK, phiên hợp nhất V_write với dấu thời gian của lần ghi. Sau lần đọc thành công, phiên hợp nhất V_read với đồng hồ của bản sao. Phép hợp lấy giá trị lớn nhất ở từng vị trí.
2. [VectorClock](lab/models/vector_clock.py) so sánh từng vị trí theo thứ tự S1, S2, S3. Monotonic Reads cần `C ≥ V_read`. Read-Your-Writes cần `C ≥ V_write`. Chỉ cần thiếu một thành phần là bản sao chưa thể phục vụ. Trước khi ghi tại nút khác, proxy cũng đưa nút đó đến ngữ cảnh hiện tại của phiên.
3. [Synchronizer](lab/services/synchronizer.py) tính phần thiếu của mỗi nguồn đến `max(V_read, V_write)` theo từng vị trí. Nó tìm bản sao giữ mã cần lấy, thử nguồn khác nếu đường truyền lỗi và nhận dữ liệu qua [Network](lab/services/network.py). Nếu không lấy đủ, proxy báo lỗi. Sau khi đồng bộ, proxy kiểm tra lại cả hai điều kiện.
4. [Replica](lab/services/replica.py) chỉ áp dụng một [WriteSet](lab/models/write_set.py) khi đã đủ phụ thuộc và đúng số thứ tự nguồn. Bản ghi trùng được bỏ qua nếu nội dung giống hệt. Đối với các lần ghi cùng khóa, mô phỏng chọn thứ hạng lớn nhất theo bộ (tổng thành phần vector, mã nguồn, mã lần ghi). Quy tắc này giải thích kết quả blue của S2 trong ví dụ hai lần ghi đồng thời.

## Bằng chứng theo rubric slide 38

| Tiêu chí | Trọng số | Vị trí kiểm chứng |
|---|---:|---|
| Correct session vector tracking & validation logic | 40% | T01–T06, T28, T30–T32, T35–T36 và T42 kiểm tra vector, quan hệ nhân quả, hai phiên độc lập và lịch sử sau khi thao tác thất bại. |
| Monotonic Reads & Read-Your-Writes enforcement | 30% | T07–T11, T17–T21, T41 và T43 kiểm tra cả khi một hoặc hai điều kiện bị vi phạm. Xem các kịch bản ryw, mr và sessions. |
| Stale replica write-set fetching & recovery | 20% | T12–T16, T22–T27, T39–T40, T43–T44 kiểm tra lấy đúng phần thiếu, thứ tự phụ thuộc, ngắt kết nối, thử lại, nguồn thay thế và xác minh sau khôi phục. |
| Code documentation & design report | 10% | [Kịch bản](lab/simulation/scenarios.py), [mã kiểm thử](lab/tests/test_consistency.py), hướng dẫn này và [thuyết minh](reports/Lecture07_Thuyet_Minh_Lab.docx). |

[Nhật ký chi tiết](lab/logs/test_results.json) ghi nhận **45/45 kiểm thử đạt**. T40 dùng hạt giống 7 với 60 lần ghi đan xen đồng bộ. T44 mô phỏng hàm đồng bộ trả về khi chưa áp dụng bản ghi để kiểm tra proxy có chặn kết quả cũ hay không.

## Phạm vi mô phỏng

Mọi đối tượng dùng bộ nhớ trong cùng một tiến trình, xử lý tuần tự. Chương trình tra cứu danh sách bản ghi ở các bản sao trong bộ nhớ và mô phỏng thời gian truyền nội dung. Các bản sao đồng bộ khi cần hoặc khi được yêu cầu rõ ràng. Khi ngừng chương trình, dữ liệu phiên mất đi. Kết quả minh họa hai bảo đảm theo phiên trong các tình huống đã thử, không đo hiệu năng WAN hay chứng minh nhất quán tuần tự toàn hệ thống.
