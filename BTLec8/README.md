# INT1405 · Lecture 08 · Distributed Gossip Protocol & Quorum Key-Value Store Simulator

[Bài giải 6 câu ở slide 33–35](Lecture08_Giai_Bai_Tap_Ly_Thuyet.docx) · [Thuyết minh theo slide 36–38](reports/Lecture08_Thuyet_Minh_Lab.docx) · [Kết quả kiểm thử](lab/logs/TEST_RESULTS.md)

Sau khi ghi tên Bob, S1–S3 đã xác nhận nhưng S4 và S5 vẫn chưa nhận bản ghi. Vì sao đọc ở S4, S5 và S1 vẫn trả về Bob? Bộ điều phối lấy đủ ba phiếu rồi chọn phiên bản cao nhất. Cùng nguyên tắc này giúp trả về DELETED khi hai nút vẫn còn Bob v1 và nút còn lại đã có dấu xóa v2.

## Chạy nhanh bằng PowerShell

Dùng Python 3.10 trở lên và thư viện chuẩn. Mở PowerShell tại `BTLec8`. Mã chương trình, các bài kiểm thử và giao diện tùy chọn đều nằm trong `lab`. Các lệnh sau dùng cổng động, chỉ kết nối tới 127.0.0.1 và tự dừng các tiến trình đã tạo.

~~~powershell
Set-Location -LiteralPath .\lab
python -B demo.py --case all --output run
python -B tests/run_tests.py --output run --work-dir run/work
~~~

- `--case slide38` điều khiển từng vòng đồng bộ để tái hiện mẫu của giảng viên. `--case periodic` chạy một cụm mới, để năm luồng gossip tự chọn đối tác. `all` chạy lần lượt cả hai.
- Các lệnh trên lưu kết quả mới trong `run`. Các bản ghi đi kèm nằm trong [logs](lab/logs). Nếu chạy bộ kiểm thử bằng `python -B -m unittest discover -s tests -v`, chương trình chạy cùng bộ test, không xuất thêm bảng kết quả. 
- Mỗi lần chạy, hệ điều hành có thể cấp PID và cổng khác nhau. Thứ tự các cặp gossip trong kịch bản tự động phụ thuộc vào lựa chọn ngẫu nhiên. Tệp `periodic_peers.log` nhóm sự kiện theo tiến trình, mỗi dòng ghi thời điểm UTC.

## Theo dõi hai kịch bản

| Kịch bản | Quan sát cần kiểm tra | Minh chứng |
|---|---|---|
| Ghi và đọc với 3 phiếu | S1–S3 xác nhận Bob v1. Khi đọc S4, S5, S1, các phiên bản lần lượt là 0, 0, 1. Số 0 chỉ khóa chưa có tại nút đó. | [Nhật ký slide 38](lab/logs/slide38.log) |
| Push–Pull theo từng bước | S3 nhận ra S4 rồi S5 thiếu user1. Chỉ các bản ghi chênh lệch được truyền. Sau đó cả năm nút giữ Bob v1. | [Dữ liệu trả về qua TCP](lab/logs/slide38.json) |
| Xóa và nhận lại dữ liệu cũ | Tombstone v2 thắng Bob v1 ngay cả khi 2 trong 3 phản hồi vẫn là v1. Sau khi đồng bộ, S5 từ chối v1 đến muộn. | Các trường `mixed_read`, `delayed_put` và `after_delete` trong [slide38.json](lab/logs/slide38.json) |
| Mất ba máy | Khi S3–S5 dừng, chỉ còn 2 ACK. Ghi khóa khác trả INDETERMINATE. Đọc trả QUORUM_UNAVAILABLE. | Các trường `failed_write` và `failed_read` trong [slide38.json](lab/logs/slide38.json) |
| Gossip định kỳ | Mỗi bản sao tự chọn một nút khác sau mỗi khoảng chờ 2 giây. Cả cụm nhận v1 rồi v2. Demo chỉ quan sát và không gửi lệnh gossip thủ công. | [Nhật ký](lab/logs/periodic.log), [trạng thái](lab/logs/periodic.json), [nhật ký từng nút](lab/logs/periodic_peers.log) |

## Thử từng lệnh với cụm riêng

Chạy khối sau tại `BTLec8\lab` trong **một cửa sổ PowerShell**. Tùy chọn `--manual-gossip` giúp giữ trạng thái cũ để quan sát trước khi bật đồng bộ định kỳ. `--base-port 0` yêu cầu cấp cổng trống cho từng tiến trình.

~~~powershell
python -B launcher.py start --base-port 0 --nr 3 --nw 3 --manual-gossip
if ($LASTEXITCODE -ne 0) { throw 'Không khởi động được cụm' }
try {
    python -B main.py status
    python -B main.py write user1 Bob
    python -B main.py read user1 --targets S4 S5 S1
    python -B main.py gossip S3 S4
    python -B main.py delete user1
    python -B main.py read user1 --targets S4 S5 S1
    python -B main.py periodic on
    Start-Sleep -Seconds 6
    python -B main.py status
} finally {
    python -B launcher.py stop
}
~~~

`status` cho biết trạng thái từng bản sao và cờ `converged`. Thời gian chờ 6 giây chỉ là khoảng quan sát. Nếu cần đợi đủ năm bản sao, dùng kịch bản `periodic` có kiểm tra hội tụ và giới hạn chờ. Cụm chạy tay dùng `logs/cluster.json` để tìm cấu hình của lần chạy hiện tại. Dùng `python -B launcher.py stop` nếu đã khởi động cụm riêng mà chưa dừng.

**Thay ngưỡng.** Có thể chạy lại với `--nr 2 --nw 4`. Khi mỗi nút có một phiếu, cần NR + NW > 5 và NW > 2,5. Ví dụ (2, 3) không đạt điều kiện thứ nhất. Bộ điều phối nhận hai ngưỡng khi khởi động cụm. Cờ `--allow-unsafe` chỉ dành cho thí nghiệm với các cấu hình không bảo đảm giao nhau.

**Giao diện tùy chọn.** Trên máy có Tkinter, chạy `python -B scripts/monitor.py`. Mỗi lần nhấn **Next actual TCP operation** sẽ tiến thêm một bước. Bước 14 đọc kết quả đã lưu trong `logs/test_results.json`. Muốn cập nhật kết quả đó, chạy `python -B tests/run_tests.py` không kèm `--output`. Đóng cửa sổ để dừng cụm của giao diện.

## Tổ chức chương trình

- [launcher.py](lab/launcher.py) tạo năm tiến trình bản sao và một tiến trình điều phối. [main.py](lab/main.py) gửi lệnh qua TCP. [Giao thức](lab/network/protocol.py) đặt độ dài 4 byte trước mỗi thông điệp JSON UTF-8, tối đa 4 MiB cho phần nội dung.
- [QuorumService](lab/services/quorum_service.py) kiểm tra danh sách đích trước khi ghi, tuần tự hóa các thao tác và cấp phiên bản dùng chung cho cụm. ACK phải đúng nút, mã cập nhật, phiên bản và mã băm nội dung. Mỗi nút được tính một lần. Đọc dừng khi đủ phản hồi hợp lệ và chọn phiên bản cao nhất trong tập đó.
- [ReplicaState](lab/models/replica_state.py) quản lý từng khóa trong bộ nhớ của một tiến trình. [KVRecord](lab/models/kv_record.py) mang giá trị, số phiên bản, cờ xóa, dấu thời gian, mã cập nhật và nguồn. Số phiên bản quyết định thứ tự. Cùng phiên bản mà khác nội dung sẽ báo xung đột.
- [GossipService](lab/services/gossip_service.py) thực hiện Push, Pull hoặc Push–Pull. Hai bên [so sánh phiên bản và mã băm](lab/services/anti_entropy.py) trước khi tải dữ liệu còn thiếu. Một vòng thất bại được ghi nhận để luồng có thể thử lại trong vòng sau.
- [Dọn tombstone](lab/services/tombstone_service.py) yêu cầu cả năm thành viên xác nhận cùng dấu xóa. Mỗi nút kiểm tra thời gian đã giữ dấu xóa, mặc định 10 giây, phải lớn hơn giới hạn trễ đồng bộ giả định 4 giây. Thao tác `python -B main.py cleanup user1 2` chỉ phù hợp nếu phiên bản xóa là 2. Sau khi thu gọn, nút vẫn giữ [dấu phiên bản xóa](lab/models/tombstone.py) để chặn bản cũ. Thu gọn từng nút có thể hoàn thành ở các thời điểm khác nhau.

## Đối chiếu rubric slide 38

[Biên bản JSON](lab/logs/test_results.json) ghi nhận **68/68 kiểm thử đạt** trên Python 3.14.3, gồm 30 kiểm thử đơn vị và 38 kiểm thử tích hợp. Có thể tra cứu theo mã trong [bảng kết quả](lab/logs/TEST_RESULTS.md).

| Tiêu chí | Trọng số | Bằng chứng |
|---|---:|---|
| Gifford Quorum Voting Implementation | 35% | T01–T14 kiểm tra quy tắc, ACK, chọn phiên bản, lỗi mạng. T61 duyệt 25 cặp ngưỡng với 12 cặp hợp lệ. T64–T66 kiểm tra đích sai, cấu hình (2, 4) và phiếu lặp. |
| Anti-Entropy Sync Logic | 30% | T15–T25 kiểm tra chọn đối tác, từng chiều truyền, đồng bộ tự động và khôi phục nút. T34 kiểm tra PID. T39 và T42 kiểm tra trao đổi và hội tụ. |
| Tombstone Handling | 25% | T26–T33, T40–T41 và T55–T56 kiểm tra lan truyền, đọc sau xóa và chống khôi phục dữ liệu cũ. T60, T67–T68 từ chối dọn khi dữ liệu xung đột, chưa xóa hoặc chưa đủ thời gian lưu. |
| Documentation | 10% | Hướng dẫn này, [thuyết minh](reports/Lecture08_Thuyet_Minh_Lab.docx), [mã demo](lab/demo.py) và [bộ kiểm thử](lab/tests). |

## Giới hạn

Các tiến trình chạy trên cùng máy. Bộ điều phối duy nhất là điểm lỗi đơn và chỉ lưu bộ đếm phiên bản trên đĩa. Sau khi khởi động lại, bản sao có bộ nhớ trống và cần lấy dữ liệu từ nút khác. Nếu toàn bộ nút giữ phiên bản mới nhất mất dữ liệu, việc đủ phiếu không thể khôi phục phiên bản đó. Ghi thiếu ACK có thể để lại cập nhật cục bộ và các cập nhật ấy có thể lan qua gossip. Thí nghiệm không cung cấp rollback, lưu trữ bền vững cho dữ liệu hay bảo đảm thời gian hội tụ cố định.
