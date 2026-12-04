# Thiết kế hệ thống và mô hình dữ liệu

## Kiến trúc

```mermaid
flowchart LR
    A[Public S3 OpenAlex] -->|Manifest + gzip shards| B[Downloader và SHA-256]
    B --> C[SeaweedFS S3 Bronze]
    C --> D[Spark driver và executors trên Kubernetes]
    D --> E[Iceberg Silver và Gold trên SeaweedFS]
    D -->|REST commit| K[Iceberg REST Catalog]
    K --> T[Trino]
    E --> T
    T -->|SQLAlchemy trino://| V[Superset dashboard và SQL Lab]
    T -->|CSV từ Gold| H[dashboard.html offline]
    D -->|Event log và final plan| P[Benchmark và báo cáo]
```

SeaweedFS cung cấp S3 API và persistence qua PVC. Cụm kind này dùng một object-store replica và một Trino coordinator trên host demo. Spark phân phối task theo Kubernetes executors. Thử nghiệm fault nhắm vào executor. Catalog và object store dùng chung cho Spark ghi, Trino đọc. REST Catalog điều phối metadata/snapshot, còn file dữ liệu ở S3.

Superset chạy trong cùng namespace, metadata trên SQLite PVC, kết nối Trino read-only. Cuối mỗi run, `openalex_lake/superset_dashboard.py` đăng ký dataset cho sáu bảng Gold của profile lớn nhất. Sau đó script dựng 8 chart: công bố theo năm, tỷ lệ OA, phân bố citation, top topic, bản đồ quốc gia, top institution, cộng tác giữa hai nước và emerging topics. Dashboard có bộ lọc năm và topic, cùng một khối ghi release, namespace và snapshot Iceberg. SQL Lab dùng cùng kết nối cho truy vấn drill-down trên Silver. `dashboard.html` là bản offline từ CSV do Trino xuất, dùng khi trình bày không có cụm.

## Entity–relationship diagram của Silver

```mermaid
erDiagram
    TOPICS ||--o{ WORK_TOPICS : classifies
    WORKS ||--o{ WORK_TOPICS : has
    TOPICS o|--o{ WORKS : primary_topic
    WORKS ||--o{ WORK_INSTITUTIONS : credits
    INSTITUTIONS ||--o{ WORK_INSTITUTIONS : appears_in
    WORKS ||--o{ WORK_AUTHOR_INSTITUTIONS : authorship
    INSTITUTIONS ||--o{ WORK_AUTHOR_INSTITUTIONS : affiliation

    WORKS {
        string work_id PK
        int publication_year
        string primary_topic_id FK
        bigint cited_by_count
        boolean is_oa
        string oa_status
    }
    TOPICS {
        string topic_id PK
        string display_name
        string subfield_id
        string field_id
        string domain_id
    }
    INSTITUTIONS {
        string institution_id PK
        string display_name
        string country_code
    }
    WORK_TOPICS {
        string work_id PK
        string topic_id PK
        boolean is_primary
    }
    WORK_INSTITUTIONS {
        string work_id PK
        string institution_id PK
    }
    WORK_AUTHOR_INSTITUTIONS {
        string work_id PK
        string author_id PK
        string institution_id PK
    }
```

Hai hoặc ba cột đánh dấu PK trong bảng cạnh tạo thành composite key. Author ID giữ từ nested authorships. Foreign keys là quan hệ logic. Báo cáo DQ đo độ phân giải vì một số ID trong snapshot có thể không tìm được ở bảng dimension. Cộng tác quốc gia yêu cầu ít nhất hai author IDs khác nhau đại diện cho hai nước trong cùng work, khử trùng theo work và cặp nước không thứ tự.

## Benchmark protocol

Cùng release và cùng hash seed để S, M, L lồng nhau ở lớp Works. Dimensions được giữ đầy đủ. Với mỗi profile, số byte, số dòng và khóa join được đối chiếu. Work chưa resolve một dimension vẫn có trong Silver. Query đếm distinct work theo năm, primary topic và country, vì một work có thể ghi nhiều affiliations cùng nước.

| Biến thể | Workload / control | Evidence |
|---|---|---|
| Join | Cùng query và output. Tắt auto-broadcast để so MERGE với BROADCAST có hint trên dimensions nhỏ | Final plan, runtime, task shuffle/spill/peak execution memory, fingerprint |
| Volume | S→M→L, 2 executors, cùng cấu hình cho từng strategy | Bronze bytes, Silver records, runtime/shuffle theo volume |
| Scale-out | Cùng profile lớn nhất, sort-merge, 1/2/4 executors yêu cầu, mỗi executor 1 core | Runtime, executor IDs thực chạy, speedup |
| Skew | Join `work_institutions` ⋈ `institutions` theo institution ID thật, kèm `MAX(work_id)` để shuffle mang payload. Ba case: AQE skew off, AQE skew on (ngưỡng 2 MiB, advisory 1 MiB), salting 16 bucket với AQE skew off. Broadcast và coalesce tắt trong cả ba | Top institution keys, `AQEShuffleRead skewed` trong final plan, task max/p95, shuffle bytes, runtime và fingerprint trùng nhau |
| Layout | `publication_year` vs `publication_year + bucket(16, work_id)`, cùng codec/target file size | File count/quantiles, scan predicate, input bytes, multi-year join và write cost |
| Fault | Phát hiện task đang chạy qua Spark REST rồi xóa một executor riêng của fault job | Pod UID, stage, timestamp, Spark executor-removed event và output fingerprint |

AQE phát hiện skew theo số byte shuffle đã nén. Nếu query chỉ shuffle cột khóa, partition nóng lặp một giá trị nên nén rất nhỏ, và AQE không coi đó là skew dù số dòng lệch 40%. Vì vậy query skew mang thêm `work_id`. Spark tách partition nóng theo khối đầu ra của map task, nên số mảnh bị giới hạn bởi số file đầu vào của bảng cạnh.

Fingerprint gồm count, sum của measure và tổng xxhash64 theo hàng, dùng để bắt sai khác trong benchmark quy mô lớn. Pilot nhỏ so SHA-256 của các hàng đã sắp xếp với evidence gốc. Metrics tính trên task attempts trong SQL window để phản ánh retry work. Một executor pod có thể tồn tại nhưng chưa nhận task, vì thế báo cáo ghi số thực đo riêng. Các lượt nền sử dụng cache nội bộ của host và không xóa cache hệ thống.

Tham khảo: [Spark Monitoring REST API](https://spark.apache.org/docs/3.5.9/monitoring.html#rest-api), [Iceberg DDL](https://iceberg.apache.org/docs/latest/spark-ddl/), [Iceberg metadata tables](https://iceberg.apache.org/docs/latest/spark-queries/#inspecting-tables).
