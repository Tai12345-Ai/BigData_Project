# Kế hoạch Project 4 Scientific Knowledge Lake

**Mục tiêu trong 10 ngày làm việc.** Xây dựng hệ thống phân tích học thuật từ OpenAlex, triển khai trên Kubernetes hoặc cloud và chạy đủ phép đo của Project 4. Dự phòng tối đa 5 ngày làm việc cho hạ tầng hoặc chạy lại benchmark. Pilot đã hoàn thành và dùng trực tiếp cho ngày đầu. [Đề Project 4, trang 2 và 9–10](<_reference/BDSP_6_Project_Topics_2026 (2).pdf>).

## 1. Phạm vi và kiến trúc

| Lớp | Quyết định thiết kế | Bằng chứng cần có |
| --- | --- | --- |
| Source và ingestion | OpenAlex JSONL gzip từ public snapshot. Chọn Works theo shard. Benchmark dùng toàn bộ Institutions và Topics của cùng release để giữ ổn định dimension coverage. | Manifest nguồn, release, quy tắc chọn, URL, bytes, row count và SHA‑256 từng shard. |
| Bronze | Giữ nguyên shard gzip trong object storage S3 hoặc S3-compatible theo `release/entity/updated_date/part`. Mỗi lần ETL dùng một manifest đã chốt. | Tái tải ra đúng SHA‑256. Kiểm tra không thiếu shard, raw bytes giữ nguyên khi retry. |
| Silver | Spark đọc với schema tường minh, chuẩn hóa OpenAlex ID, tách quan hệ lồng nhau. Iceberg trên Parquet chia sẻ qua REST catalog có backend lưu metadata bền vững. | ERD, schema, kiểm tra PK/FK, số bản ghi bị loại, độ phủ join, snapshot ID và bytes từng bảng. |
| Processing | Spark batch trên Kubernetes với driver và executor pods. Tách join benchmark khỏi pipeline build Gold để giữ workload so sánh cố định. | Physical plan trước và sau action, Spark SQL UI/DAG, event log, thời gian và tài nguyên theo run. |
| Gold và serving | Spark xuất aggregate vào Iceberg. Trino đọc cùng catalog và chạy SQL tương tác trên Gold, có truy vấn drill-down trên Silver. | Spark và Trino xác nhận cùng snapshot/bảng, cardinality và kết quả query đối soát được. |
| Dashboard | Superset kết nối Trino. Bộ lọc theo năm và topic, bảng institution/country, xu hướng OA, phân bố citation và cạnh cộng tác. | Demo từ dữ liệu thực, SQL truy được, hiển thị tên release và scope subset. |

```mermaid
flowchart LR
  O[OpenAlex snapshot] --> M[Downloader và manifest]
  M --> B[Bronze gzip trên S3]
  B --> S[Spark ETL và distributed joins trên Kubernetes]
  S --> I[Silver và Gold trong Iceberg trên S3]
  C[Iceberg REST catalog] --- S
  C --- T[Trino]
  I --> T
  T --> D[Superset]
  S --> E[Spark event logs và History Server]
```

**Implementation assumption.** Spark 3.5.x là ứng viên baseline. Khóa version, Scala ABI, Iceberg runtime JAR, Hadoop AWS/S3A cho Bronze, Iceberg S3 FileIO cho Silver/Gold, Trino và Superset sau khi chạy được bài kiểm tra Spark ghi → Trino đọc trên cụm. Dùng các công cụ batch theo nhu cầu của snapshot. Kafka, Spark Structured Streaming, GraphX và ML nằm trong phạm vi mở rộng nếu có câu hỏi riêng. [Spark trên Kubernetes](https://spark.apache.org/docs/3.5.8/running-on-kubernetes.html), [Iceberg Spark configuration](https://iceberg.apache.org/docs/latest/spark-configuration/), [Trino Iceberg connector](https://trino.io/docs/current/connector/iceberg.html).

## 2. Kế hoạch dữ liệu và cách tái lập

1. Lấy `data/jsonl/manifest.json` từ bucket `openalex`. Ghim ngày release và SHA‑256 của manifest. Snapshot public kiểm tra trong workspace trả release **2026-10-14**, trong đó riêng Works JSONL nén khoảng **675,3 GB**. Schema và manifest được đọc theo layout `data/jsonl/<entity>/updated_date=<date>/part_*.gz`. [OpenAlex Snapshot](https://help.openalex.org/access/snapshot/), [manifest JSONL](https://openalex.s3.amazonaws.com/data/jsonl/manifest.json).
2. **Pilot đã chạy.** Lấy bốn shard Works nhỏ nhất theo `(compressed_bytes, URL)` trong các shard có ít nhất 1.000 record. Lấy đủ hai dimension Institutions và Topics. Xác nhận cả ba entity đọc được, có join thật, báo thống kê coverage và đo bytes để dự toán. Pilot ưu tiên tốc độ kiểm chứng và có sample bias theo shard size.
3. **Benchmark.** Xếp file Works bằng SHA‑256 của seed cố định và object URL. Lấy prefix với ngân sách Works nén khoảng 5 → 20 → 40 GB nếu hạ tầng đủ. Các tập lồng nhau S ⊆ M ⊆ L, hai dimension giữ nguyên. Ghim manifest, danh sách object và hash nội dung trước lần chạy chính thức. Sau khi profile, kiểm tra năm, topic và độ phủ institution để chốt cỡ workload. Báo riêng dung lượng download, raw nén, Silver/Gold, file count, số record và cardinality của join.
4. `updated_date` là partition theo ngày cập nhật của nguồn. Dùng `publication_year` cho xu hướng nghiên cứu, ghi dải năm và tỷ lệ metadata thiếu theo từng subset. Chọn shard ngẫu nhiên theo file có thể làm lệch phân bố theo cập nhật và theo số record mỗi file. Kết luận phân tích áp dụng cho subset đã chốt.
5. Dự toán peak dung lượng từ raw nén, Silver/Gold, layout bản sao, shuffle/spill, event log và staging. Đo tỷ lệ nén, số cạnh/Work, fan-out và bytes trung bình theo entity ở pilot rồi hiệu chỉnh ở S. Sau khi dựng cụm kind và giữ raw S, ổ workspace đo được 12,9 GiB trống. Docker Engine có 8 CPU và khoảng 7,6 GiB RAM. Chốt storage, node placement và tài nguyên mỗi executor trước khi tải M/L.

Ba tập ứng viên đã được tính từ manifest 2026-10-14. Đây là kích thước raw gzip và record count do manifest báo.

| Tập | Shard Works | Records Works | Raw cả ba entity |
| --- | ---: | ---: | ---: |
| S | 18 | 4.010.572 | 5,20 GB |
| M | 60 | 14.518.033 | 20,09 GB |
| L | 112 | 28.564.239 | 39,73 GB |

## 3. Data model và định nghĩa analytics

| Bảng Silver | Grain và khóa | Quy tắc |
| --- | --- | --- |
| `works` | Một record trên `work_id` | `publication_year`, `work_type`, `primary_topic_id`, `cited_by_count`, `is_oa`, `oa_status`. Giữ null có nghĩa, tách lỗi schema và mở rộng nếu có nhu cầu truy vết loại công bố. |
| `institutions` | Một record trên `institution_id` | Tên, `country_code` và `type`. `country_code` là nước của institution trong snapshot. |
| `topics` | Một record trên `topic_id` | Tên và ID `subfield`, `field`, `domain`. |
| `work_topics` | Một cạnh `(work_id, topic_id)` | Tách `topics[]`, gắn `is_primary` theo `primary_topic.id`. Kiểm tra quan hệ giữa hai trường. |
| `work_author_institutions` | Một cạnh `(work_id, author_id, institution_id)` | Tách `authorships[].institutions[]`. Lưu riêng coverage tác giả/affiliation thiếu. |
| `work_institutions` | Một cạnh `(work_id, institution_id)` | Khử trùng cùng institution xuất hiện ở nhiều authorship của một work. Có thể materialize nếu workload cần. |

```mermaid
erDiagram
    WORKS ||--o{ WORK_TOPICS : tagged
    TOPICS ||--o{ WORK_TOPICS : labels
    WORKS ||--o{ WORK_AUTHOR_INSTITUTIONS : authorship
    INSTITUTIONS ||--o{ WORK_AUTHOR_INSTITUTIONS : affiliation
    WORKS ||--o{ WORK_INSTITUTIONS : attributed
    INSTITUTIONS ||--o{ WORK_INSTITUTIONS : receives
```

- **Công bố và citation.** Đếm work duy nhất theo `publication_year` và primary topic, có nhóm thiếu topic. Phân nhóm `cited_by_count` từ snapshot thành 0, 1–9, 10–99, ≥100 và thiếu. So sánh citation theo cohort năm để thấy ảnh hưởng của thời gian tích lũy. Chỉ số đang dùng là citation count của OpenAlex.
- **Institution và quốc gia.** Full counting một lần cho mỗi work–institution và work–country. Một work có thể đóng góp cho nhiều institution hoặc country. Dashboard hiện tỷ lệ có affiliation và tỷ lệ resolve được. Join chuẩn dùng `works ⋈ work_institutions ⋈ institutions ⋈ topics` để đối sánh output theo năm, primary topic và country.
- **Graph-like collaboration.** Tạo cạnh institution hoặc country không hướng theo từng work, chỉ tính cặp có đóng góp của hai tác giả khác nhau với ID hợp lệ. Sắp canonical pair, loại self-pair, đếm work duy nhất trên cặp và năm. Kiểm tra độ nở theo số affiliation trên một work và lưu cả coverage của work đủ thông tin để dựng cạnh.
- **Emerging topic.** Tỷ trọng $s_{t,y}=n_{t,y}/N_y$, trong đó $n_{t,y}$ là số work gắn primary topic $t$ và $N_y$ là số work có primary topic trong năm $y$ của subset. Điểm ban đầu là chênh lệch điểm phần trăm từ năm hoàn chỉnh gần nhất so với trung bình ba năm trước. Hiện mẫu số và count, thử ngưỡng support ≥50 ở năm gần nhất, kiểm tra độ nhạy với dải năm và cỡ subset. Nhãn emerging mô tả tăng tỷ trọng quan sát được.
- **Open access.** Báo count và tỷ lệ `is_oa = true` trên work có cờ OA xác định theo năm/topic. Hiện tỷ lệ thiếu OA và giữ rõ scope snapshot. Source trends là phần mở rộng khi thêm entity Sources.

**Nghiệm thu correctness.** Quy định rõ kiểu và miền của khóa. Khử trùng dữ liệu theo grain, công bố orphan rate và null rate. Join phải có số bản ghi giải thích được, các phiên bản benchmark phải có cùng kết quả chuẩn hóa. Dùng fixture nhỏ có nhiều tác giả cùng institution, một tác giả nhiều affiliation, topic null, institution mồ côi và citation bằng 0 để so với kết quả đếm tay. Dùng run ID và snapshot ID để giữ nguyên đầu vào khi retry, đối soát Gold trước khi cung cấp cho dashboard.

## 4. Thực nghiệm và thiết kế so sánh

| Thực nghiệm | Can thiệp và kiểm soát | Chỉ số và tiêu chí |
| --- | --- | --- |
| Join strategy | Cùng input, query, executor và layout. So sort-merge với broadcast một dimension đã đo đủ nhỏ, hoặc repartitioned join tương đương. Vô hiệu adaptive broadcast trong phép đo cô lập, xác nhận join thực bằng final plan. | Runtime, shuffle read/write bytes, spill, peak execution memory, CPU/RSS driver và executor. So đúng output và định vị các `Exchange`, `Sort`, `BroadcastExchange`. |
| Data scale | Cố định topology và query trên S/M/L, cùng release và dimension. | Runtime, output cardinality, works/s, scan và shuffle per row. Giải thích sai khác theo fan-out, phân bố khóa và bytes thực. |
| Scale-out | Cùng subset và query với 1 → 2 → 4 executors, giữ cores/RAM mỗi executor và tối đa có thể giữ tài nguyên object storage cố định. Ghi node placement, disable dynamic allocation khi đo. | Speedup $S_k=T_1/T_k$, efficiency $S_k/k$, I/O và sử dụng tài nguyên. So topology thực với topology cấp phát. |
| Skew | Profile tần suất join keys, longest tasks, median và p95 task duration. Chạy AQE skew join bật/tắt, giữ feature AQE khác cố định và chọn một query còn shuffle join. Salting hot keys có đối soát là phương án nếu AQE chưa xử lý được case đã đo. | Max/median task time và shuffle input, độ lệch partition, tail latency và running time. Nếu không thấy split, báo ngưỡng và final plan. |
| Partition/layout | Tạo hai layout trên cùng nội dung, ví dụ `publication_year` và `publication_year + bucket(work_id)`. Giữ codec và target file size, ghi phân bố kích thước thực. So workload có year filter và join nhiều năm. | Số file/bytes scan, pruning predicates, `Exchange`, shuffle và thời gian. Định lượng small files, chi phí ghi và spill. |
| Executor failure | Cùng query và snapshot như baseline không lỗi. Chọn đúng một executor đang chạy stage join trong namespace của project, lưu thời điểm xóa, quan sát executor/task retry và job hoàn tất. | Pod/event log, stage/task bị recompute, thời gian từ injection đến khôi phục xử lý và đến hoàn tất, output digest trùng baseline và bảng công bố đúng một lần. |

**Protocol.** Lưu `run_id`, snapshot ID, manifest hash, commit/tag cấu hình, Spark/Trino versions, executor cores và memory, request/limit, layout và lệnh chạy. Lặp ít nhất 3 lần mỗi cấu hình chính nếu tài nguyên cho phép, xen kẽ A/B, mô tả cache policy và báo median, IQR và từng lần chạy. Chốt đại lượng wall-clock từ lúc action tới lúc kết quả materialize, ghi startup riêng. Đọc event log và K8s metrics để phân biệt task execution memory với process RSS, spill với shuffle, scan logged với dung lượng raw. Dùng đúng cùng query và đầu ra giữa các lần chạy. [Spark performance tuning](https://spark.apache.org/docs/3.5.8/sql-performance-tuning.html), [Spark monitoring](https://spark.apache.org/docs/3.5.8/monitoring.html).

**Giả thuyết kiểm chứng.** Broadcast dimension đủ nhỏ sẽ giảm shuffle ở nhánh join đó, với chi phí bộ nhớ và broadcast transfer. AQE skew có thể giảm straggler khi partition vượt ngưỡng và được split. Layout theo năm sẽ giảm số file cần scan cho query lọc năm. Mỗi giả thuyết cần plan thực tế, đúng output và metric tương ứng. Kết quả ngược dự báo vẫn là kết quả nếu giữ đúng protocol.

## 5. Roadmap 10 ngày làm việc cho nhóm 3 người

A phụ trách nguồn, Bronze/Silver và data quality. B phụ trách Spark, analytics và benchmark. C phụ trách Kubernetes, Iceberg catalog, Trino và dashboard. Ba luồng dùng chung release lock, schema và query đại diện từ ngày đầu. Các lượt đo dùng tài nguyên chung được xếp nối tiếp.

| Ngày | A · Dữ liệu | B · Spark và thực nghiệm | C · Hạ tầng và phục vụ | Điều kiện nghiệm thu |
| --- | --- | --- | --- | --- |
| 1–2 | Dùng lại pilot, khóa schema/ERD, tách nested relationships và chốt DQ. | Tạo Spark job, query join chuẩn và correctness oracle. | Chốt cụm/quota ngày 1. Dựng namespace, object storage, REST catalog và thử Spark ghi → Trino đọc. | Một đường chạy nhỏ từ shard thật trên cụm tới bảng Trino, có log và snapshot ID. |
| 3–4 | Ingest S, đo raw/Silver bytes, join coverage và fan-out. Chốt phương án M theo quota và tốc độ I/O thực tế. | Hoàn thiện ETL Silver và Gold. Lưu physical plan và event log, kiểm tra kết quả có thể tái lập. | Hoàn thiện cấu hình submit/serving, setup Superset và tạo dashboard skeleton từ Gold. | S chạy trên nhiều executors, Trino và Spark thống nhất kết quả. Có sizing cho M/L. |
| 5–6 | Ghim dữ liệu benchmark, đối soát PK/FK và lưu file/layout stats. | Hoàn thành analytics và graph edges. Smoke toàn bộ protocol, thử chọn key skew và đo thời lượng một run. | Hoàn thiện filters, charts, runbook và bộ thu số liệu tài nguyên/fault. | Dashboard từ manifest đến Gold có đủ câu hỏi bắt buộc. Baseline và điều kiện đo được khóa. |
| 7 | Chuẩn bị hai layout cùng nội dung và kiểm tra digest. | Chạy join strategy và layout. Thu final plans, shuffle I/O, spill và bộ nhớ. | Theo dõi cluster và lưu cấu hình từng run. | Mỗi phép so sánh có output trùng, metric gốc và giải thích dựa vào operator. |
| 8–9 | Đối soát output và lập bảng kết quả. | Chạy data scale, scale-out, skew mitigation và executor failure. | Ghi pod placement, limits, thời điểm injection/recovery. | Có đủ sáu nhóm thực nghiệm, log và sai số giữa lần lặp. |
| 10 | Hoàn thiện dataset/DQ report. | Hoàn tất phân tích, biểu đồ và review claim. | Chạy lại từ setup sạch, đóng gói demo, dashboard và slide. | Repo, cấu hình, setup guide, ERD, evidence, báo cáo và trình bày sẵn sàng. |

**Đường găng.** Cụm và quota ngày 1 → Spark ghi Iceberg và Trino đọc ngày 2 → chạy baseline S ngày 4 → khóa query và protocol ngày 6 → số liệu ngày 9. Có thể rút còn khoảng 8–9 ngày nếu pilot chạy trên cụm ngay ngày 1–2 và thời lượng đo thử cho phép gộp các đợt benchmark. Giữ ngày 11–15 làm dự phòng cho cấp cụm, I/O chậm hoặc lặp đo. Dùng S/M làm hai mức data scale khả thi đầu tiên và thêm L khi sizing cho phép. Vẫn giữ yêu cầu deployment, multi-table join, analytics, scale-out, skew, layout và fault recovery của đề.

## 6. Tiêu chí nộp và bằng chứng

| Rubric theo đề | Trọng số | Artifact cần bàn giao |
| --- | --- | --- |
| Data/model design | 15% | ERD, schema từng tầng, subset rationale, source lock, DQ/reconciliation report. |
| Distributed storage | 10% | Deployment manifests, bucket/prefix, Iceberg catalog/table specs, file layout metrics. |
| Large-scale joins | 20% | Spark jobs và query đại diện chạy thật trên cụm, đầu vào và output digest. |
| Analytical quality | 15% | SQL/Gold đầy đủ, test oracle, định nghĩa metric và giới hạn subset. |
| Execution plan/performance | 15% | EXPLAIN, final plans/DAG, event logs, shuffle I/O, spill, peak memory và giải thích operator. |
| Scalability, skew, fault tolerance | 15% | Ma trận thực nghiệm, raw metrics, matched comparisons, recovery timeline. |
| Dashboard | 5% | Superset export, filter, chart và demo truy tới đúng Gold snapshot. |
| Report, reproducibility, presentation | 5% | Git repo, README, setup/demo scripts, technical report, slides. |

**Tiến độ trước ngày 1.** Đã tải và đọc đủ 93 shard từ OpenAlex. Đối soát số dòng, ID duy nhất và checksum cho 4.721 Works, 143.455 Institutions và 4.516 Topics. Có 113 Works nối được với cả hai dimension. Chỉ 115/4.721 Works có institution ID và 3.453/4.721 thuộc năm xuất bản 2025–2026. Điểm này xác nhận pilot kiểm được schema và liên kết khóa, đồng thời cho thấy cần đo coverage lại trên S trước khi chốt workload phân tán. [Manifest lock](evidence/w1/openalex_smoke.lock.json), [số liệu pilot](evidence/w1/openalex_smoke.profile.json).

**Đối chứng ban đầu.** Truy vấn join bốn bảng trên SQLite và phép đếm độc lập bằng Python cùng cho 100 nhóm năm–topic–country từ 113 Works, với tổng 114 lượt work–country. Dùng checksum của đầu ra này để kiểm tra Spark và Trino trên cụm. [SQL đại diện](sql/topic_country_join.sql), [bản đồ tài liệu](docs/REFERENCE_NOTES.md).

**Nghiệm thu ngày 1–2.** Cụm kind gồm một control plane và một worker trên cùng máy thử nghiệm. Bronze trong SeaweedFS xác thực 93 shard theo checksum. Run `day1b` thực hiện ETL và join với hai Spark executor pods trên worker, lưu Iceberg snapshots và xác nhận Trino đọc đúng snapshot Gold với kết quả trùng bản đối chứng. Bảng bằng chứng lưu physical plan và chỉ số task từ Spark event log. Tập S đã khóa và xác minh 107 shard ở local để chuẩn bị mốc ngày 3–4. [Kết quả trên Kubernetes](evidence/day1/kubernetes-pilot.metrics.json), [task metrics](evidence/day1/spark-kubernetes.join.tasks.json), [lock tập S](evidence/day1/openalex_s.lock.json).

**Tiến độ tập S (2026-12-02 đến 2026-12-04).**

- Đã chạy trên S: join strategy, scale-out 1→2, layout và fault recovery, có Spark event log xác nhận mất executor. Superset kết nối Trino và dựng dashboard tự động trên Gold.
- Thí nghiệm skew tìm thấy key thật National Institute for Fusion Science, chiếm khoảng 40% số cạnh work–institution:
  - AQE split được sau khi query mang payload, vì AQE đo skew theo byte đã nén.
  - Salting được đo như phương án thứ hai.
- Host thử nghiệm có 13,8 GB RAM nên không chạy được 4 executor. Mạng của host chỉ tải khoảng 0,1 MB/s mỗi kết nối tới OpenAlex S3.
- Vì vậy M/L, data scale và scale-out 1→2→4 chuyển sang cloud. Pipeline đã có tải theo range có resume và chịu được lúc Kubernetes API tạm gián đoạn.

[Kết quả S](evidence/s/REPORT.md), [kiểm tra skew](evidence/s/skew-check/README.md), [hướng dẫn chạy cloud](RUN_REMOTE.md).
