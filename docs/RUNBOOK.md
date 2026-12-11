# Runbook: chạy và vận hành Scientific Knowledge Lake

Tài liệu này dành cho người chạy lại toàn bộ hệ thống trên máy khác hoặc trên cloud: tài nguyên cần có, các tham số, cách chạy tiếp khi bị ngắt và cách xử lý sự cố. Phần tổng quan nằm trong [README](../README.md).

## Gói ZIP chuyển máy

ZIP chuyển máy gồm code, manifest, evidence của pilot, S và lượt Full đã chạy (`evidence/full/`), cùng thư mục `_reference/` (đề và tài liệu môn học) làm ngữ cảnh. Máy đích dựng Kubernetes bằng kind, tải OpenAlex từ public S3, ghi Bronze vào SeaweedFS, xử lý Spark, publish Iceberg và kiểm tra qua Trino. Gói nén không chứa raw data, Docker images, kubeconfig, mật khẩu hay JAR tải về.

## Chuẩn bị máy đích

- Windows x64 có Docker Desktop ở chế độ Linux containers, PowerShell, Python 3.10 trở lên có pip và `kubectl` trong PATH. Script tải `kind v0.31.0` và kiểm tra SHA-256. Ubuntu x86_64 dùng Docker, PowerShell 7 (`pwsh`), cùng Python (lệnh `python`), `kubectl` và `kind v0.31.0` trong PATH.
- Kết nối được OpenAlex public S3, Docker Hub, Maven Central, PyPI và GitHub Releases. Credentials nội bộ được tạo tự động trên máy đích.
- Với Full và thiết lập mặc định, dự trù **RAM host 32 GiB**, cấp Docker khoảng **24 GiB RAM**, có **8 logical CPUs trở lên** và khoảng **150–200 GB trống ở ổ đang chứa Docker**, cộng thêm chỗ cho thư mục ZIP giải nén và staging tạm. Đây là ước lượng có dư, chưa đo peak qua Full. Các pod kind chia sẻ tài nguyên của host. Nếu dùng Windows, vị trí giải nén và vị trí Docker disk image có thể nằm trên hai ổ khác nhau.
- Trên cloud, một VM Ubuntu khoảng 8 vCPU, 32 GiB RAM và 250 GB đĩa là đủ cho Full. Đặt VM ở AWS `us-east-1` (cùng region với bucket OpenAlex) thì tải nhanh nhất. Từ mạng ở Việt Nam đo được khoảng 0,1 MB/s mỗi kết nối, nên tải M/L tại chỗ có thể mất nhiều giờ.
- Giải nén vào thư mục riêng, ví dụ `D:\ScientificKnowledgeLake`. Nếu dùng PowerShell và Windows đánh dấu ZIP tải về, kiểm tra SHA-256 rồi dùng `Unblock-File` cho ZIP trước khi giải nén, hoặc chạy với execution policy cấp process như bên dưới.

## Chạy

Tại thư mục giải nén trên **máy đích**, mở Docker trước, sau đó chạy một lệnh:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-full.ps1 -Mode Full
```

Trên Ubuntu, dùng `pwsh -NoProfile -File ./scripts/run-full.ps1 -Mode Full`.

| Chế độ | Phạm vi |
|---|---|
| `Pilot` | Dựng cụm, xuất Gold từ pilot, so khớp SHA-256 Spark/Trino, xuất dashboard/report mẫu từ dữ liệu thật |
| `S` | Pilot + khoảng 5 GB Bronze, chạy cả nhóm thí nghiệm trên S để kiểm tra trước |
| `Full` | Pilot + S/M/L (~5.2 / 20.1 / 39.7 GB nén), benchmark thang dữ liệu và các biến thể trên L |

Mỗi lượt dùng namespace Iceberg riêng. Driver publish DQ và snapshot IDs. Runner tải mỗi shard lớn thành các đoạn 16 MiB song song (mặc định 8 kết nối/shard, đổi bằng biến môi trường `OPENALEX_RANGE_CONNECTIONS`), khóa nội dung theo ETag và đọc lại toàn bộ object trong Bronze để đối chiếu SHA-256. Đoạn đã tải và checksum từng shard nằm trong `data/suite/<run>/staging/` cho tới khi Bronze xác minh xong, nên `-Resume` tải tiếp phần còn thiếu thay vì tải lại từ đầu. Port-forward tới object store tự khởi động lại nếu kubectl bị ngắt. Runner chờ tối đa 15 phút khi Kubernetes API tạm không phản hồi (`TLS handshake timeout`) trước khi dừng. Các shard trùng giữa S/M/L dùng chung Bronze. Runner dùng lại shard trong `data/openalex/raw/` sau khi xác minh với checksum lock. Các file tải vào thư mục tạm chỉ tồn tại trong lúc upload và xác minh. Khi `Full` chạy, dung lượng Docker tăng do Bronze, Silver/Gold, hai layout Iceberg, hình ảnh container, cache và Spark shuffle/spill. Restore hoặc giải phóng Docker storage do người giữ máy quyết định.

**Release trong ZIP** là `2026-10-14`. Lệnh mặc định kiểm tra manifest hiện hành. Nếu hash còn khớp, dùng các lựa chọn đóng gói. Nếu OpenAlex đã xoay release, runner chọn lại toàn bộ profile từ cùng manifest hiện hành và cùng seed. Runner kiểm tra upstream manifest trước và sau khi lấy hash các shard mới. Dùng `-FrozenRelease` để bắt buộc release cũ hoặc `-RefreshRelease` để luôn chọn từ manifest hiện hành. Giữ cùng release/lock khi đối chiếu benchmark. Pilot ở release mới đối soát Spark/Trino trực tiếp. Hash pilot lưu trong ZIP áp dụng cho release cũ.

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-full.ps1 -Mode Full -RefreshRelease
```

Có thể đặt `-Repeats 3 -ExecutorGiB 3 -DriverGiB 2 -HeavyExecutorGiB 6 -HeavyDriverGiB 3 -Partitions 64 -DownloadWorkers 3 -TimeoutHours 6` (giá trị mặc định). `ExecutorGiB`/`DriverGiB` dùng cho benchmark join, scale-out và fault, với 512 MiB overhead mỗi pod. `HeavyExecutorGiB`/`HeavyDriverGiB` dùng cho bước publish S/M/L và job `variants` (layout và skew), với overhead 2048/1024 MiB. Lượt Full trên server 30 GiB cần mức này, vì 3 GiB không đủ để publish L. Lượt nặng nhất cần khoảng 2 × 8 + 4 = 20 GiB cho Spark. Lượt 4 executor của benchmark cần khoảng 4 × 3,5 + 2,5 = 16,5 GiB cho Spark, cộng khoảng 4 GiB cho Trino, SeaweedFS, Iceberg REST và control plane. Hai node kind cùng báo toàn bộ RAM của host, nên scheduler không chặn được việc xin quá RAM thật. Nếu RAM cấp cho Docker ít hơn khoảng 24 GiB, hãy giảm `-ExecutorGiB` hoặc `-MaxExecutors` thay vì để kube API bị nghẽn. Mỗi ứng dụng Spark có timeout riêng. Dùng cùng tài nguyên, version, SQL và lock khi lặp. Nếu đã setup xong và dùng cùng image trong kind, thêm `-UseLoadedImage`; nếu sửa code hoặc thay image, dùng lệnh chuẩn. Khi đã có run, chạy lại dùng run ID mới (mặc định tự sinh) và giữ bằng chứng cũ.

Mặc định scale-out đo 1, 2 và 4 executor. Trên máy có ít RAM cho Docker, `-MaxExecutors 3` dùng ba mức 1, 2 và 3, còn `-MaxExecutors 2` dùng hai mức 1 và 2. Báo cáo lưu số executor thực sự có task trong từng lượt.

Nếu runner dừng vì gián đoạn kết nối trong khi Spark job còn chạy hoặc đã hoàn thành, dùng `-Resume -UseLoadedImage -RunId <run>` với cùng chế độ và cấu hình. Runner kết nối lại Job cũ hoặc dùng metrics đã lưu. Spark job báo `Failed` cần được chẩn đoán trước khi bắt đầu một lượt mới.

Nếu bước publish của một profile thất bại (ví dụ L hết bộ nhớ), bảng Iceberg viết dở không thể ghi đè. Sau khi chỉnh tài nguyên, chạy tiếp cùng run và cho profile đó một namespace mới:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run-full.ps1 -Mode Full -Resume -UseLoadedImage -RunId <run> -RetryProfile l
```

Profile `l` khi đó dùng namespace `<run>_l_retry1`, các job và thư mục mang hậu tố `retry1` (`plretry1/`, `blretry1/`, `scale1retry1/`…). Thư mục của lần lỗi được giữ lại làm bằng chứng. Nếu phải chạy lại thêm lần nữa, dùng `-RetryProfile l=retry2`. Các profile đã xong vẫn dùng lại kết quả đã lưu.

### Tải riêng phần raw còn thiếu sau S

Với release `2026-10-14`, có thể tải M hoặc L trên mạng khác bằng một lệnh từ thư mục project. `--size 20` tải 42 shard thêm cho M. `--size 40` tải 94 shard thêm cho L, gồm cả M. Dùng `--list-only` để xem URL và dung lượng trước khi tải.

```powershell
python -B -m openalex_lake.benchmark_fetch --size 40 --workers 4
```

Downloader giữ checksum của từng shard đã xong để dùng lại khi chạy tiếp. Nếu tải trên máy khác, chuyển cây `data/openalex/raw/2026-10-14/works/` và lock mới `data/openalex/plans/works-40-gb.lock.json` về đúng đường dẫn tương đối trong workspace. M dùng lock `works-20-gb.lock.json`. Runner xác minh SHA-256 rồi dùng các shard này để nạp Bronze.

## Nhận output và demo

Mở `data/suite/r…/`:

| File | Nội dung |
|---|---|
| `superset.json` | Dashboard Superset dựng tự động trên Gold của profile lớn nhất, kèm lệnh port-forward để mở |
| `dashboard.html` | Dashboard HTML offline, đọc export của Trino từ Gold đã xác minh snapshot. Dùng khi không có cụm. |
| `REPORT.md` | Số liệu thực chạy, median/IQR, data quality, join strategies, scale-out, skew, layout, fault và giới hạn. |
| `presentation.html` | Slides offline điền từ kết quả của run, điều hướng bằng nút hoặc phím mũi tên. |
| `DEMO.md` | Kịch bản trình bày kết quả và đường dẫn bằng chứng. |
| `benchmark.csv`, `results.json` | Từng lần đo, fingerprint, task attempts, snapshot ID, checksum lock và lỗi quan sát. |
| `trino-*/` | Gold CSV, snapshot IDs và đối soát Spark/Trino. |
| `p*/`, `b*/`, `scale*/`, `variants/`, `failure*/` | Job specs, logs, Spark SQL plans, event logs và fault timeline. |

Mở dashboard và SQL Lab (máy cloud thì thêm SSH tunnel cổng 8088 về máy mình, ví dụ `ssh -L 8088:localhost:8088 <vm>`):

```powershell
kubectl --kubeconfig data/runtime/openalex-lake.kubeconfig -n openalex-lake port-forward svc/superset 8088:8088
```

Vào `http://localhost:8088` với user `admin`, mật khẩu là `ADMIN_PASSWORD` trong `data/runtime/superset.env`. Nếu bước Superset ở cuối run báo lỗi, các số đo vẫn đã được lưu. Chạy lại riêng bằng `python -B -m openalex_lake.superset_dashboard --run-dir data/suite/<run>`. Cụm được tạo trước khi có Superset cần chạy lệnh chuẩn một lần (không thêm `-UseLoadedImage`) để build và nạp image Superset.

Tùy mode, `Pilot` chỉ có nhóm publish và Trino. Để chạy SQL tương tác bằng Trino CLI, thay `<run>` bằng run ID trong report:

```powershell
kubectl --kubeconfig data/runtime/openalex-lake.kubeconfig -n openalex-lake exec -it deployment/trino -- trino --catalog lake --schema <run>_l
```

```sql
SHOW TABLES;
SELECT * FROM gold_country_collaboration ORDER BY shared_works DESC LIMIT 10;
SELECT * FROM gold_topic_year WHERE publication_year = 2025 ORDER BY works DESC LIMIT 10;
```

Pipeline kiểm tra cả trạng thái submit Job và driver Pod. Nếu dừng, xem `driver.log`, `submit.log`, `driver.json` và `s3-forward.log` trong thư mục run. Nếu báo Pod Pending, kiểm tra tài nguyên qua `kubectl --kubeconfig data/runtime/openalex-lake.kubeconfig -n openalex-lake get pods`. Fault thử tối đa ba lượt và chỉ nhắm đến executor của app đang chạy fault job trong cụm kind riêng. Full chỉ báo hoàn thành khi Spark event log xác nhận mất executor trong lúc join và fingerprint khớp Gold. Báo cáo vẫn lưu các lượt đo nếu thử nghiệm fault chưa đạt.

Khi gửi lại evidence cho nhóm, gửi `data/suite/<run>/` hoặc các file báo cáo và số liệu cần review. `data/runtime/` chứa kubeconfig và credentials nội bộ của máy đích.

## Kiểm tra ZIP

Cạnh ZIP có file SHA-256. Trên Windows dùng `Get-FileHash -Algorithm SHA256 -LiteralPath .\ScientificKnowledgeLake-remote.zip`. Bên trong ZIP, `SHA256SUMS.txt` lưu hash từng tệp để xác minh sau giải nén. Có thể chạy `python -B scripts/package_remote.py --verify <file.zip>` từ thư mục giải nén.
