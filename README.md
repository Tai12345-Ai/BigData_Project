# Scientific Knowledge Lake

Project 4 của học phần Big Data Storage and Processing. Hệ thống phân tích xu hướng học thuật trên OpenAlex và đo hành vi của distributed join theo volume, join strategy, skew, storage layout, scale-out và executor failure.

```
OpenAlex public S3 → downloader (SHA-256 lock) → SeaweedFS Bronze → Spark trên Kubernetes
  → Iceberg Silver/Gold (REST catalog) → Trino → Superset (dashboard + SQL Lab)
```

- Kiến trúc, ERD và benchmark protocol: [docs/SYSTEM_DESIGN.md](docs/SYSTEM_DESIGN.md)
- Kế hoạch và tiêu chí nghiệm thu: [PROJECT_PLAN.md](PROJECT_PLAN.md)
- Chạy toàn bộ trên máy khác hoặc cloud: [RUN_REMOTE.md](RUN_REMOTE.md)

## Trạng thái

| Hạng mục | Kết quả | Bằng chứng |
|---|---|---|
| Pilot: 4 shard Works và đủ Institutions/Topics | Spark trên Kubernetes và Trino cho cùng SHA-256 với bản đối chứng SQLite/Python (100 nhóm, 114 lượt work–country) | [evidence/day1](evidence/day1) |
| Tập S: 5,2 GB nén, 4.010.572 Works | Join strategy, scale-out 1→2, skew, layout và fault recovery chạy trên kind. Superset dashboard trên Gold | [evidence/s](evidence/s) |
| Tập M/L: 20 và 40 GB, data scale, scale-out 1→2→4 | Pipeline sẵn sàng. Cần máy khoảng 32 GiB RAM và đường tải nhanh tới OpenAlex S3 | [RUN_REMOTE.md](RUN_REMOTE.md) |

Kết quả chính trên S (2 executor, median của 3 lần):

- Sort-merge join chậm hơn broadcast **1,90×**.
- Executor bị xóa trong lúc join được Spark event log xác nhận, và output fingerprint vẫn khớp Gold.
- Layout `publication_year` đọc 1 file cho năm 2025, còn `publication_year + bucket(16)` đọc 16 file. Join đa năm trên layout bucket chậm gấp khoảng 2,2 lần vì có quá nhiều file nhỏ.
- **Skew thật**: institution `I4210108322` (National Institute for Fusion Science) chiếm 40% số cạnh work–institution.
  - AQE skew join giảm task dài nhất của stage join từ 1.096 ms xuống 218 ms.
  - Salting 16 bucket giảm xuống 540 ms, đổi lại shuffle tăng gần gấp đôi ([chi tiết](evidence/s/skew-check/README.md)).
- Lô bản ghi fusion này cũng làm topic "Magnetic confinement fusion research" chiếm khoảng 80% năm 2025. Đây là thiên lệch do chọn shard, đã ghi trong báo cáo.
- Scale-out 1→2 executor chỉ đạt **1,03×** trên host 13,8 GB RAM, vì S quá nhỏ và các pod dùng chung một máy.

## Chạy

Cần Docker (Linux containers), `kubectl`, Python ≥ 3.10 và PowerShell (`pwsh` trên Linux). Runner tự tạo cụm kind 2 node riêng, build image Spark và Superset, tạo credentials nội bộ trong `data/runtime/`.

```powershell
# Pilot: dựng cụm và kiểm tra end-to-end trong vài phút
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-full.ps1 -Mode Pilot
# S: pilot + 5 GB và toàn bộ thí nghiệm trên S
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-full.ps1 -Mode S
# Full: S/M/L, data scale, scale-out, skew, layout, fault (xem RUN_REMOTE.md về tài nguyên)
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-full.ps1 -Mode Full -FrozenRelease
```

Output nằm trong `data/suite/<run>/`, gồm `REPORT.md`, `benchmark.csv`, `results.json`, final plans, Spark event logs và `superset.json`. Mở dashboard:

```powershell
kubectl --kubeconfig data/runtime/openalex-lake.kubeconfig -n openalex-lake port-forward svc/superset 8088:8088
# http://localhost:8088, user admin, mật khẩu ADMIN_PASSWORD trong data/runtime/superset.env
```

Nếu cần dựng lại dashboard cho một run: `python -B -m openalex_lake.superset_dashboard --run-dir data/suite/<run>`. SQL Lab dùng cùng kết nối `OpenAlex Lake (Trino)` để truy vấn tương tác trên Silver và Gold.

Test offline, không cần Docker:

```powershell
python -B -m pytest -q -p no:cacheprovider tests
```

## Dữ liệu và tái lập

- Release `2026-10-14` được ghim bằng hash của manifest gốc ([data/openalex/upstream](data/openalex/upstream)). Mỗi shard được khóa bằng số byte, số record và SHA-256 ([evidence/w1](evidence/w1/openalex_smoke.lock.json), [evidence/day1/openalex_s.lock.json](evidence/day1/openalex_s.lock.json)).
- S ⊂ M ⊂ L được chọn bằng thứ tự SHA-256 của seed cố định trên URL shard, và giữ đủ hai dimension ([manifests](manifests)). Tạo lại kế hoạch chọn shard:

```powershell
python -B -m openalex_lake plan --profile benchmark --works-budget-gb 20 `
  --source-manifest data/openalex/upstream/2026-10-14.json --release 2026-10-14 `
  --output data/openalex/plans/works-20-gb.json
```

- Tải riêng raw của M/L với resume theo từng đoạn: `python -B -m openalex_lake.benchmark_fetch --size 40 --workers 4`.

## Cấu trúc

| Đường dẫn | Nội dung |
|---|---|
| `openalex_lake/` | Downloader và lock, Spark ETL/Gold (`spark_pipeline.py`, `suite_spark.py`), runner trên Kubernetes (`suite.py`), report (`suite_output.py`), Superset (`superset_dashboard.py`) |
| `sql/` | Join bốn bảng và các truy vấn analytics của Gold |
| `infra/` | Dockerfile của Spark và Superset, manifest kind, SeaweedFS, Iceberg REST, Trino, Superset, Spark Job |
| `scripts/` | Runner PowerShell, tải Spark JARs, đọc metrics từ event log, đóng gói ZIP |
| `manifests/`, `evidence/` | Kế hoạch chọn shard M/L, lock, kết quả pilot và S |
| `tests/` | Test offline cho lựa chọn shard, downloader, join, report và render Kubernetes job |

`data/` (raw, kết quả run, credentials) và `_reference/` không đưa vào repository. Gói ZIP chuyển máy dựng bằng `python -B scripts/package_remote.py` có kèm `_reference/`.
