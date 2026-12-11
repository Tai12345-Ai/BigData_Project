# Scientific Knowledge Lake

Hệ thống phân tích dữ liệu học thuật quy mô lớn trên [OpenAlex](https://openalex.org), triển khai trên Kubernetes. Đây là Project 4 của học phần *Big Data Storage and Processing*.

Hệ thống tải một tập con có thể tái lập của OpenAlex (tới 39,7 GB nén, 28,6 triệu bài báo), xử lý bằng Spark, lưu thành bảng Apache Iceberg, phục vụ truy vấn bằng Trino và dashboard Superset. Trên dữ liệu đó, nhóm đo hành vi của phép join phân tán theo sáu trục: quy mô dữ liệu, chiến lược join, scale-out, data skew, layout lưu trữ và lỗi executor.

![Kiến trúc hệ thống](docs/architecture.png)

## Tài liệu

| Tài liệu | Dành cho |
|---|---|
| [Báo cáo kỹ thuật (PDF)](report/BaoCao_ScientificKnowledgeLake.pdf) · [DOCX](report/BaoCao_ScientificKnowledgeLake.docx) | Báo cáo nộp: kiến trúc, dữ liệu, execution plan, kết quả thực nghiệm |
| [Slide bảo vệ (PDF)](report/SlideBaoVe_ScientificKnowledgeLake.pdf) | Trình bày 15–20 phút: bài toán, kiến trúc, sáu thực nghiệm, kết luận |
| [Hướng dẫn hiểu project (PDF)](report/HuongDan_HieuProject.pdf) | Người mới: khái niệm nền, đi qua mã nguồn, giải thích từng kết quả, câu hỏi bảo vệ |
| [docs/SYSTEM_DESIGN.md](docs/SYSTEM_DESIGN.md) | Kiến trúc, ERD của tầng Silver, benchmark protocol |
| [docs/RUNBOOK.md](docs/RUNBOOK.md) | Chạy lại trên máy khác hoặc cloud: tài nguyên, tham số, resume, xử lý sự cố |
| [evidence/full/](evidence/full/README.md) | Bằng chứng của lượt chạy chính thức: REPORT, benchmark, plan, kiểm chứng Trino |
| [evidence/full/dashboard.html](evidence/full/dashboard.html) · [presentation.html](evidence/full/presentation.html) | Dashboard và slide tóm tắt offline của lượt Full, mở bằng trình duyệt khi không có cụm (tải repo về máy rồi mở; GitHub chỉ hiện mã nguồn HTML) |

## Công nghệ

| Lớp | Thành phần |
|---|---|
| Hạ tầng | Kubernetes v1.35 trên kind v0.31 (control plane + worker) |
| Object storage | SeaweedFS 4.56 (S3 API) |
| Table format | Apache Iceberg 1.10.1, REST catalog |
| Xử lý | Apache Spark 3.5.9 trên Kubernetes (driver và executor là pod) |
| Truy vấn | Trino 484 |
| Dashboard | Apache Superset 4.1.2 |

Dữ liệu đi qua ba tầng: **Bronze** (shard gzip JSONL gốc, khóa bằng SHA-256), **Silver** (6 bảng chuẩn hóa: `works`, `institutions`, `topics` và 3 bảng cạnh) và **Gold** (7 bảng tổng hợp cho phân tích và dashboard).

## Kết quả

Lượt chạy chính thức `rawsfull02` dùng OpenAlex release `2026-10-14`, chạy trên server 8 vCPU / 30 GiB RAM. Có ba tập dữ liệu lồng nhau S ⊂ M ⊂ L:

| Tập | Shard Works | Works | Bronze nén |
|---|---:|---:|---:|
| S | 18 | 4.010.572 | 5,2 GB |
| M | 60 | 14.518.033 | 20,1 GB |
| L | 112 | 28.564.239 | 39,7 GB |

Ở cả ba tập, Spark và Trino đọc cùng một snapshot Iceberg và cho tổng Gold khớp nhau. Các kết quả trên L dưới đây là median của 3 lần chạy:

| Thực nghiệm | Kết quả |
|---|---|
| Chiến lược join | Broadcast nhanh hơn sort-merge **1,25× / 1,32× / 1,33×** ở S/M/L. Shuffle giảm 38%, bộ nhớ đỉnh mỗi task giảm từ 1.346 xuống 490 MiB |
| Quy mô dữ liệu | Join 4 bảng mất 7,7 s → 23,6 s → 55,7 s ở S → M → L (2 executor) |
| Scale-out | 1 → 2 → 4 executor: 105,5 s → 55,7 s → 38,2 s, tức nhanh hơn **1,89×** với 2 executor và **2,76×** với 4 |
| Data skew | Một institution chiếm 3,06/17,56 triệu cạnh. AQE skew join giảm task p95 từ 1.084 xuống 267 ms. Salting tăng shuffle 49% |
| Layout Iceberg | Layout year + bucket(16) sinh 5.450 file nhỏ, nên join chậm hơn layout chỉ theo year (66,5 s so với 48,1 s) |
| Lỗi executor | Xóa executor pod giữa lúc join: Spark cấp executor thay thế, job chậm hơn 13%, kết quả trùng Gold |

Tập con được chọn theo shard nên nghiêng về bài mới và về một viện nghiên cứu nhiệt hạch. Vì vậy, các kết quả phân tích chỉ mô tả tập con này, không đại diện cho toàn bộ OpenAlex. Báo cáo trình bày chi tiết ở mục 3.4.

## Chạy

**Cần có:** Docker (chế độ Linux containers), `kubectl`, Python ≥ 3.10 và PowerShell (trên Linux dùng `pwsh`). Runner tự tạo cụm kind, build image Spark và Superset, và sinh credentials nội bộ trong `data/runtime/`.

```powershell
# Pilot: dựng cụm và kiểm tra end-to-end trên 4 shard (vài phút)
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-full.ps1 -Mode Pilot

# S: Pilot + toàn bộ thí nghiệm trên khoảng 5 GB
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-full.ps1 -Mode S

# Full: S/M/L với mọi thí nghiệm (khoảng 8 vCPU, 32 GiB RAM, 250 GB đĩa)
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-full.ps1 -Mode Full -FrozenRelease
```

Kết quả ghi vào `data/suite/<run>/`, gồm `REPORT.md`, `benchmark.csv`, `results.json`, execution plan, Spark event log và dashboard. Các tham số tài nguyên, cách chạy tiếp sau khi bị ngắt và cách xử lý sự cố nằm trong [docs/RUNBOOK.md](docs/RUNBOOK.md).

Mở dashboard Superset:

```powershell
kubectl --kubeconfig data/runtime/openalex-lake.kubeconfig -n openalex-lake port-forward svc/superset 8088:8088
# http://localhost:8088 — user admin, mật khẩu là ADMIN_PASSWORD trong data/runtime/superset.env
```

Chạy test (offline, không cần Docker):

```powershell
python -B -m pytest -q -p no:cacheprovider tests
```

## Tái lập

- Release OpenAlex được ghim bằng hash của manifest gốc ([data/openalex/upstream](data/openalex/upstream)). Mỗi shard được khóa bằng số byte, số record và SHA-256.
- Các tập S ⊂ M ⊂ L được chọn theo thứ tự SHA-256 của một seed cố định trên URL shard ([manifests/](manifests)), nên ai chạy lại cũng ra đúng cùng tập.
- Mọi biến thể benchmark mang fingerprint (số dòng, tổng, xxhash64) và phải trùng với Gold. Ngoài ra, pilot được đối chiếu SHA-256 với một đáp án độc lập viết bằng SQLite/Python.

## Cấu trúc thư mục

| Đường dẫn | Nội dung |
|---|---|
| `openalex_lake/` | Mã nguồn chính: chọn và tải shard (`snapshot.py`), ETL Spark (`spark_pipeline.py`, `suite_spark.py`), runner trên Kubernetes (`suite.py`, `cluster.py`), sinh báo cáo (`suite_output.py`), Superset (`superset_dashboard.py`) |
| `scripts/` | `run-full.ps1` (lệnh chạy chính), `setup-cluster.ps1` (dựng cụm), đọc metric từ event log, đóng gói ZIP |
| `infra/` | Dockerfile của Spark và Superset; manifest kind, SeaweedFS, Iceberg REST, Trino, Superset |
| `sql/` | Join bốn bảng và các truy vấn phân tích trên Gold |
| `manifests/` | Kế hoạch chọn shard cho M và L |
| `evidence/` | Bằng chứng theo giai đoạn: `w1`, `day1` (pilot), `s` (tập S), `full` (lượt chính thức) |
| `report/` | Báo cáo kỹ thuật (PDF, DOCX), slide bảo vệ và hướng dẫn hiểu project |
| `tests/` | 18 test offline |

Không đưa vào repository: `data/` (dữ liệu thô, kết quả chạy, credentials) và `_reference/` (tài liệu môn học). Gói ZIP chuyển máy tạo bằng `python -B scripts/package_remote.py`, có kèm `_reference/`.
