# Kiểm tra thí nghiệm skew trên S (2026-12-04)

Một Spark app trên cụm kind (2 executor × 1 GiB, 64 shuffle partitions) đọc các bảng Silver của run `rfull261202114508_s`. Mỗi case chạy một lần, thứ tự xáo trộn cố định. Query join `work_institutions` với `institutions` theo `institution_id`, đếm cạnh và lấy `MAX(work_id)` cho mỗi institution.

| Case | Cấu hình | Partition join lớn nhất | Median | Task dài nhất của stage join | Plan |
|---|---|---:|---:|---:|---|
| `skew-off` | AQE skew join tắt | 10.783 KiB | 472 KiB | 1.096 ms | `SortMergeJoin`, không split |
| `skew-on` | AQE skew join bật, ngưỡng 2 MiB, advisory 1 MiB | 5.440 KiB (sau split, 65 task) | 472 KiB | 218 ms | `AQEShuffleRead skewed` |
| `skew-salt` | AQE skew tắt, salt 16 bucket theo `xxhash64(work_id)` | 2.681 KiB | 1.035 KiB | 540 ms | Thêm một `Exchange`, shuffle 78 MB so với 40 MB |

Cả ba case cho cùng fingerprint (55.561 hàng, tổng 2.545.635 cạnh, cùng tổng xxhash64).

- Key nóng là `I4210108322` (National Institute for Fusion Science, JP), khoảng 40% số cạnh của S.
- AQE chỉ chia partition nóng thành 2 phần. Lý do: Spark tách theo khối đầu ra của map task, và bảng cạnh của S có ít file đầu vào.
- Phiên bản trước của query chỉ shuffle cột khóa. Partition nóng lặp một giá trị nên nén chỉ còn 414 KiB (gấp 2,1 lần median), khiến AQE vốn dựa trên byte không phát hiện được skew.
- Task dài nhất của toàn app (khoảng 5,5 s) thuộc lần đọc đầu tiên từ Iceberg, không thuộc stage join.

File `metrics.json` và `*.plan.txt` là output gốc của `run_job`.
