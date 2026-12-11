# Evidence lượt chạy Full (S/M/L) — run `rawsfull02`

Lượt chạy đầy đủ pilot → S → M → L trên server lab, hoàn tất ngày 2026-12-08/09 (UTC). OpenAlex release `2026-10-14`.

| Môi trường | Giá trị |
|---|---|
| Host | 8 vCPU Intel Xeon Platinum 8488C (KVM), 30 GiB RAM, đĩa 290 GB, Ubuntu 24.04 |
| Phần mềm | Docker 29.1.3, kind v0.31.0, kubectl v1.35.0 (`reproducibility/environment.txt`) |
| Mã nguồn | commit `69c34cc` cùng các thay đổi tay trong `reproducibility/source-changes.patch` (xem bên dưới) |

Kết quả chính nằm trong [REPORT.md](REPORT.md). Bảng số liệu ở `benchmark.csv`, còn `results.json` lưu toàn bộ snapshot, chất lượng dữ liệu và metric từng lượt.

## Nội dung thư mục này

- Có trong thư mục: `REPORT.md`, `DEMO.md`, `dashboard.html` (dashboard offline từ CSV của Trino), `presentation.html` (slide tóm tắt), `benchmark.csv`, `results.json`, `superset.json`, lock của từng profile, `trino-<profile>/` (CSV do Trino xuất và `verification.json`), `job.json`/`metrics.json`/`*.plan.txt` của từng job, `failure1/fault.json` và `failure1/driver.log`, `reproducibility/`.
- Không có trong thư mục để giữ repo nhẹ: `spark-events.jsonl` (event log Spark, khoảng 150 MB), `driver.log`/`submit.log` của các job khác. Bản đầy đủ là `BigData_Evidence_Full.tar.gz`, được gửi riêng, không commit vào git.
- `REPORT.md`, `dashboard.html` và `presentation.html` được dựng lại từ `results.json` bằng `suite_output.py` hiện tại. So với bản gốc chỉ khác câu liệt kê thư mục fault: bản cũ nêu cả `failure2/` và `failure3/`, nhưng lượt này xác nhận được ngay ở lần 1. Mọi số liệu giữ nguyên.

## Thay đổi tay trong lúc chạy và tham số tương ứng hiện nay

| Thay đổi trong patch | Lý do | Trong code hiện tại |
|---|---|---|
| Publish S/M/L và job `variants` chạy với executor 6 GiB, driver 3 GiB, overhead 2048/1024 MiB. Benchmark join, scale và fault vẫn ở 3 GiB/2 GiB, overhead 512 MiB. | Publish và các biến thể layout/skew giữ nhiều state trên mỗi task hơn. Mức 3 GiB không đủ cho L. | Mặc định của `--heavy-executor-gib 6` và `--heavy-driver-gib 3` (`-HeavyExecutorGiB`/`-HeavyDriverGiB` trong `run-full.ps1`) |
| L publish vào namespace `rawsfull02_l_retry1`. | Lần publish L đầu tiên không hoàn tất. Publish tạo bảng Iceberg bằng `CREATE` nên không ghi đè được bảng dở dang. | `--retry-profile l` (`-RetryProfile l`) kèm `--resume`: namespace `<run>_l_retry1`, job và thư mục mang hậu tố `retry1`, lần lỗi được giữ lại làm evidence |
| Superset dùng dataset ảo `<schema>__<table>` (`SELECT * FROM lake."<schema>"."<table>"`). | Đăng ký bảng vật lý bị Superset từ chối trên lượt này. | Cách tạo dataset mặc định trong `superset_dashboard.py` |

Các thay đổi này chỉ tác động đến tài nguyên và cách đặt tên. Logic xử lý và query giữ nguyên. Gold của L vẫn đối soát khớp giữa Spark và Trino, và mọi biến thể khớp fingerprint với nhau.

## Đọc kết quả

- **Quy mô dữ liệu.** Join sort-merge có median 7.70 s ở S, 23.63 s ở M và 55.70 s ở L, với input lần lượt 42.6, 155.7 và 313.1 MiB. Từ M lên L, input tăng 2.0 lần còn thời gian tăng 2.4 lần, vì shuffle tăng nhanh hơn input (722 MiB lên 1486 MiB).
- **Chiến lược join.** Broadcast nhanh hơn sort-merge 1.25–1.33 lần ở cả ba profile. Shuffle read giảm khoảng 38% và peak execution memory mỗi task giảm từ 1346 MiB xuống 490 MiB ở L.
- **Scale-out.** Từ 1 lên 2 executor nhanh 1.89 lần, từ 1 lên 4 executor nhanh 2.76 lần. Cả bốn executor dùng chung 8 vCPU của một host, nên không đạt 4 lần.
- **Skew.** Key nóng `I4210108322` chiếm 3.06 triệu trên 17.56 triệu work–institution edges của L. AQE tách partition lệch ở 3/3 lượt bật. Tổng thời gian gần như không đổi (0.97 lần), nhưng task p95 giảm từ 1084 ms xuống 267 ms và peak execution memory mỗi task giảm từ 384 MiB xuống 144 MiB. Salting cũng giảm bộ nhớ (145 MiB) nhưng shuffle tăng từ 304 MiB lên 453 MiB nên chậm hơn (0.71 lần).
- **Layout.** Layout year+bucket sinh 5450 file với p50 khoảng 3 KB, so với 475 file của layout chỉ theo year. Do lỗi small-file, scan một năm cần đọc 16 file thay vì 1, và join trên layout bucket chậm hơn (join-year/join-bucket = 0.72 lần).
- **Fault.** Pod executor 1 bị xóa lúc 2026-12-08 23:58:32 UTC, khi stage 0 của join đang chạy. Driver ghi `Lost executor 1`, có một task attempt thất bại, Kubernetes cấp executor thay thế (quan sát 3 executor). Lượt đo mất 63.05 s, chậm hơn khoảng 13% so với median 55.70 s, và fingerprint khớp Gold.
