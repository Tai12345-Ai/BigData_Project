# Scientific Knowledge Lake — kịch bản trình bày

## 1. Bài toán

Đo khả năng xử lý multi-table joins trên metadata học thuật. Minh họa xu hướng topic, Open Access, trích dẫn và cộng tác quốc tế từ tập con OpenAlex.

## 2. Pipeline và entity relationships

Mở `docs/SYSTEM_DESIGN.md` ở thư mục giải nén. Giải thích lựa chọn object storage, Iceberg snapshot, Spark executor, Trino serving và các bảng cạnh authorship.

## 3. Ingestion và đối soát

Chọn release `2026-10-14`, profile `L`, 28,564,239 Works. Mở lock manifest và `trino-*/verification.json` để chỉ ra hash, row count và snapshot.

## 4. Dữ liệu phục vụ phân tích

Mở dashboard Superset theo lệnh trong `superset.json`. Dùng bộ lọc năm và topic, chỉ ra phân bố citation, tỷ lệ OA, sản lượng theo tổ chức/quốc gia, cộng tác giữa hai quốc gia và emerging topics. Mở SQL Lab để chạy một truy vấn drill-down trên Silver. Nếu không có cụm, dùng `dashboard.html`.

## 5. Kết quả thực nghiệm

Dùng bảng Benchmark trong `REPORT.md`. So sort-merge và broadcast, S/M/L, 1/2/4 executors, skew off/on, layout và fault theo evidence đã sinh. Mở final plan cùng `benchmark.csv`.

## 6. Giới hạn và kết luận

Giải thích phạm vi shard, resource sharing của kind và cache/I/O trên host. Dựa vào Spark event log và fingerprint để trình bày kết quả fault recovery.
