# Scientific Knowledge Lake — kết quả chạy

- Trạng thái chưa hoàn thành chế độ được yêu cầu.
- OpenAlex release: `2026-10-14`
- Pipeline: OpenAlex → SeaweedFS Bronze → Spark trên Kubernetes → Iceberg Silver/Gold → Trino.

## Dữ liệu và đối soát

| Profile | Bronze nén (GB) | Works | Gold groups | Work-country | Iceberg snapshot Gold |
|---|---:|---:|---:|---:|---:|
| S | 5.201 | 4,010,572 | 664,944 | 2,065,664 | `8740500905658643117` |

Spark và Trino đối soát snapshot của từng bảng, số nhóm và tổng lượt work-country của Gold. Pilot đối soát SHA-256 toàn bộ hàng. Các biến thể Spark đối soát count, sum và tổng xxhash64 từng hàng.

## Benchmark

| Profile | Biến thể | Executors yêu cầu | Executors quan sát | n | Median (s) | IQR (s) | Input MiB | Shuffle read MiB | Spill disk MiB | Task p95 (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| S | broadcast | 2 | 2 | 3 | 11.51 | 3.98 | 42.73 | 129.42 | 0.00 | 60 |
| S | fault | 2 | 3 | 1 | 38.79 | 0.00 | 42.73 | 222.43 | 0.00 | 45 |
| S | join-bucket | 2 | 2 | 3 | 32.45 | 3.33 | 49.88 | 237.23 | 0.00 | 50 |
| S | join-year | 2 | 2 | 3 | 14.48 | 8.64 | 41.43 | 218.00 | 0.00 | 60 |
| S | merge | 1 | 1 | 3 | 22.54 | 10.70 | 42.73 | 222.43 | 0.00 | 29 |
| S | merge | 2 | 2 | 3 | 21.90 | 6.41 | 42.73 | 222.43 | 0.00 | 85 |
| S | scan-bucket | 2 | 2 | 3 | 0.27 | 0.07 | 3.32 | 0.00 | 0.00 | 89 |
| S | scan-year | 2 | 1 | 3 | 0.23 | 0.10 | 3.10 | 0.00 | 0.00 | 129 |
| S | skew-off | 2 | 2 | 3 | 2.10 | 0.13 | 3.67 | 10.34 | 0.00 | 16 |
| S | skew-on | 2 | 2 | 3 | 2.09 | 0.33 | 3.67 | 10.34 | 0.00 | 18 |

Input, shuffle và spill là median của tổng task-attempt metrics. Thời gian gồm action Spark và phần scheduling phát sinh trong action. Các biến thể trong cùng app chạy theo thứ tự xáo trộn cố định cho mỗi lần lặp.

### So sánh

- S join: median sort-merge / broadcast = **1.90×**.
- S scale-out: speedup từ 1 lên 2 executor yêu cầu = **1.03×**.
- S `skew-off` / `skew-on`: median runtime ratio **1.00×**.
- S `scan-year` / `scan-bucket`: median runtime ratio **0.84×**.
- S `join-year` / `join-bucket`: median runtime ratio **0.45×**.
- AQE final plan cho thấy split skew ở **0/3** lượt bật skew handling.
- Ba institution keys có nhiều work–institution edges nhất trong 2,545,643 edges: `I4210108322` (1,030,892), `I27837315` (9,946), `I19820366` (6,287).

### Bố trí dữ liệu

| Layout | Data files | Bytes | Candidate files, 2025 | Candidate bytes | File p10 / p50 / p90 (bytes) | Build (s) |
|---|---:|---:|---:|---:|---|---:|
| works_year | 393 | 29296517 | 1 | 3591226 | 2099 / 2975 / 148461 | 13.74 |
| works_year_bucket | 4124 | 41454738 | 16 | 3956146 | 2099 / 2828 / 20610 | 57.80 |

### Fault recovery

Xác nhận mất executor trong cửa sổ đo. Fingerprint khớp Gold.

Lượt đo 38.79 s với 1 task attempts chưa hoàn tất thành công. Xem các thư mục `failure1/`, `failure2/`, `failure3/` tương ứng với những lượt đã chạy.


## Giới hạn

- Works được chọn theo shard. Kết quả analytics chỉ mô tả tập con, không ước lượng toàn OpenAlex.
- Executor chia sẻ CPU, bộ nhớ và disk của một host chạy kind. Số đo phục vụ so sánh trên host đã ghi nhận.
- Caching bên dưới engine, file layout và biến động I/O có thể ảnh hưởng runtime. IQR chỉ mô tả các lượt chạy.
- Dashboard dùng CSV do Trino xuất từ Gold snapshot đã kiểm tra, giới hạn top N mỗi năm cho bộ lọc cục bộ.

## Evidence

- `results.json` chứa lock hash, snapshot IDs, chất lượng dữ liệu, thông số và kết quả từng lượt.
- `benchmark.csv` và `plans/*.plan.txt` hỗ trợ kiểm tra lại số liệu.
- `superset-dashboard.png` chụp dashboard Superset trên Gold của S. CSV gốc nằm trong thư mục `trino-s/`. `spark-events.jsonl` và log đầy đủ không đưa vào repo vì dung lượng lớn.

## Phạm vi nghiệm thu trên máy này

- Báo cáo ghi 28 phép đo thực trên tập S, gồm thử nghiệm mất executor được Spark event log xác nhận.
- So sánh scale-out dùng kết quả đủ ba lần lặp với 1 và 2 executor. Lượt yêu cầu 4 executor gặp áp lực RAM và lỗi Kubernetes API trên Docker VM 6,7 GiB (host 13,8 GB RAM). Log lần thử được giữ trong `sscale4/`.
- Lượt đánh giá này chạy executor 1 GiB để vừa RAM máy. Job layout đầu tiên (`slayout/`) bị `OutOfMemoryError` khi ghi Iceberg nên được chạy lại thành `slayoutclustered/`.
- Phép đo tăng dung lượng lên M/L chưa chạy. Từ mạng của máy này, OpenAlex S3 chỉ đạt khoảng 0,1 MB/s mỗi kết nối, nên M (thêm 42 shard) và L (thêm 94 shard ngoài S) được chuyển sang chạy trên cloud.

## Lưu ý về skew và thiên lệch của tập S

- Key nóng `I4210108322` là **National Institute for Fusion Science (JP)**: 1.030.892 trong 2.545.643 cạnh work–institution (khoảng 40%). Topic "Magnetic confinement fusion research" chiếm khoảng 80% số work có primary topic năm 2025 và đứng đầu emerging topics. Đây là đặc điểm của các shard được chọn (một lô lớn bản ghi của viện này), không phải xu hướng của toàn OpenAlex.
- Trong lượt đo ở trên, `skew-on` không split (0/3) vì query skew chỉ shuffle cột `institution_id`. Partition nóng lặp một giá trị nên sau khi nén chỉ còn 414 KiB, so với median 194 KiB, dưới ngưỡng byte của AQE. Bản sửa cho query mang thêm `work_id` và hạ ngưỡng. Lượt kiểm tra ngày 2026-12-04 trên cùng dữ liệu cho thấy AQE split thật (`AQEShuffleRead skewed`), partition nóng 10,8 MB so với median 472 KB, task dài nhất của stage join giảm từ 1.096 ms xuống 218 ms. Salting 16 bucket giảm xuống 540 ms nhưng tăng shuffle từ 40 MB lên 78 MB. Ba case cho cùng fingerprint. Xem `skew-check/`.
