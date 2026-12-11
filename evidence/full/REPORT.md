# Scientific Knowledge Lake — kết quả chạy

- Trạng thái đã hoàn thành chế độ được yêu cầu.
- OpenAlex release: `2026-10-14`
- Pipeline: OpenAlex → SeaweedFS Bronze → Spark trên Kubernetes → Iceberg Silver/Gold → Trino.

## Dữ liệu và đối soát

| Profile | Bronze nén (GB) | Works | Gold groups | Work-country | Iceberg snapshot Gold |
|---|---:|---:|---:|---:|---:|
| PILOT | 0.211 | 4,721 | 100 | 114 | `2508830560191007361` |
| S | 5.201 | 4,010,572 | 664,944 | 2,065,664 | `3455866828247813316` |
| M | 20.086 | 14,518,033 | 1,761,417 | 6,063,062 | `6409510184461102214` |
| L | 39.734 | 28,564,239 | 2,685,285 | 11,859,783 | `709731213079704633` |

Spark và Trino đối soát snapshot của từng bảng, số nhóm và tổng lượt work-country của Gold. Pilot đối soát SHA-256 toàn bộ hàng. Các biến thể Spark đối soát count, sum và tổng xxhash64 từng hàng.

## Benchmark

| Profile | Biến thể | Executors yêu cầu | Executors quan sát | n | Median (s) | IQR (s) | Input MiB | Shuffle read MiB | Spill disk MiB | Peak exec mem/task MiB | Task p95 (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| L | broadcast | 2 | 2 | 3 | 42.00 | 2.19 | 313.11 | 920.27 | 0.00 | 490.25 | 1011 |
| L | fault | 2 | 3 | 1 | 63.05 | 0.00 | 313.11 | 1485.65 | 0.00 | 1346.31 | 1285 |
| L | join-bucket | 2 | 2 | 3 | 66.52 | 5.99 | 311.30 | 1455.49 | 0.00 | 1346.31 | 352 |
| L | join-year | 2 | 2 | 3 | 48.10 | 0.89 | 293.70 | 1433.20 | 0.00 | 1346.31 | 549 |
| L | merge | 1 | 1 | 3 | 105.51 | 2.16 | 313.11 | 1485.65 | 0.00 | 1346.31 | 690 |
| L | merge | 2 | 2 | 3 | 55.70 | 4.61 | 313.11 | 1485.65 | 0.00 | 1346.31 | 681 |
| L | merge | 4 | 4 | 3 | 38.17 | 7.66 | 313.11 | 1485.65 | 0.00 | 1346.31 | 1160 |
| L | scan-bucket | 2 | 2 | 3 | 0.51 | 0.44 | 14.67 | 0.00 | 0.00 | 0.00 | 222 |
| L | scan-year | 2 | 2 | 3 | 0.53 | 0.03 | 13.80 | 0.00 | 0.00 | 0.00 | 436 |
| L | skew-off | 2 | 2 | 3 | 9.84 | 0.17 | 119.24 | 304.32 | 0.00 | 384.06 | 1084 |
| L | skew-on | 2 | 2 | 3 | 10.12 | 5.49 | 119.24 | 306.83 | 0.00 | 144.06 | 267 |
| L | skew-salt | 2 | 2 | 3 | 13.90 | 0.84 | 119.24 | 452.78 | 0.00 | 145.00 | 554 |
| M | broadcast | 2 | 2 | 3 | 17.96 | 0.62 | 155.70 | 449.93 | 0.00 | 470.50 | 547 |
| M | merge | 2 | 2 | 3 | 23.63 | 5.01 | 155.70 | 722.38 | 0.00 | 961.31 | 546 |
| S | broadcast | 2 | 2 | 3 | 6.17 | 0.54 | 42.56 | 119.07 | 0.00 | 460.00 | 207 |
| S | merge | 2 | 2 | 3 | 7.70 | 5.43 | 42.56 | 195.38 | 0.00 | 672.81 | 92 |

Input, shuffle và spill là median của tổng task-attempt metrics. Peak exec mem/task là median qua các lần lặp của Peak Execution Memory lớn nhất trong một task (bộ nhớ Spark dành cho join/aggregate, không phải RSS của process). Thời gian gồm action Spark và phần scheduling phát sinh trong action. Các biến thể trong cùng app chạy theo thứ tự xáo trộn cố định cho mỗi lần lặp.

### So sánh

- S join: median sort-merge / broadcast = **1.25×**.
- M join: median sort-merge / broadcast = **1.32×**.
- L join: median sort-merge / broadcast = **1.33×**.
- L scale-out: speedup từ 1 lên 2 executor yêu cầu = **1.89×**.
- L scale-out: speedup từ 1 lên 4 executor yêu cầu = **2.76×**.
- L `skew-off` / `skew-on`: median runtime ratio **0.97×**.
- L `skew-off` / `skew-salt`: median runtime ratio **0.71×**.
- L `scan-year` / `scan-bucket`: median runtime ratio **1.04×**.
- L `join-year` / `join-bucket`: median runtime ratio **0.72×**.
- AQE final plan cho thấy split skew ở **3/3** lượt bật skew handling.
- `skew-salt` tắt AQE skew handling, chia mỗi institution key thành 16 bucket theo hash của work_id và nhân bản bảng institutions 16 lần. Output được đối soát trùng `skew-off`.
- Task dài nhất (median qua lần lặp): skew-off **1149 ms**, skew-on **1096 ms**, skew-salt **1360 ms**.
- Ba institution keys có nhiều work–institution edges nhất trong 17,555,035 edges: `I4210108322` (3,057,819), `I1294671590` (84,087), `I142606810` (80,951).

### Bố trí dữ liệu

| Layout | Data files | Bytes | Candidate files, 2025 | Candidate bytes | File p10 / p50 / p90 (bytes) | Build (s) |
|---|---:|---:|---:|---:|---|---:|
| works_year | 475 | 214578632 | 1 | 17587147 | 2134 / 2915 / 853151 | 32.09 |
| works_year_bucket | 5450 | 239053434 | 16 | 18743055 | 2099 / 3259 / 97138 | 75.03 |

### Fault recovery

Xác nhận mất executor trong cửa sổ đo. Fingerprint khớp Gold.

Lượt đo 63.05 s với 1 task attempts chưa hoàn tất thành công. Đã chạy 1 lượt (dừng ngay khi xác nhận được mất executor, tối đa 3); log nằm ở `failure1/`.


## Giới hạn

- Works được chọn theo shard. Kết quả analytics chỉ mô tả tập con, không ước lượng toàn OpenAlex.
- Executor chia sẻ CPU, bộ nhớ và disk của một host chạy kind. Số đo phục vụ so sánh trên host đã ghi nhận.
- Caching bên dưới engine, file layout và biến động I/O có thể ảnh hưởng runtime. IQR chỉ mô tả các lượt chạy.
- Dashboard chính là Superset truy vấn trực tiếp Gold qua Trino. `dashboard.html` là bản offline từ CSV do Trino xuất, giới hạn top N mỗi năm, dùng khi trình bày không có cụm.

## Evidence

- `results.json` chứa lock hash, snapshot IDs, chất lượng dữ liệu, thông số và kết quả từng lượt.
- `benchmark.csv`, `*.plan.txt` và `spark-events.jsonl` hỗ trợ kiểm tra lại số liệu.
- `superset.json` ghi dashboard Superset của run và lệnh port-forward để mở. SQL Lab trên cùng kết nối Trino dùng cho truy vấn tương tác.
- `dashboard.html` mở trực tiếp bằng trình duyệt. CSV gốc nằm trong thư mục `trino-<profile>/`.
