"""Write the portable dashboard and a report from collected measurements."""

from collections import defaultdict
from csv import DictReader, DictWriter
from html import escape
from io import StringIO
import json
from pathlib import Path
from statistics import median, quantiles

from openalex_lake.snapshot import json_bytes


DASHBOARD = Path("docs/dashboard.template.html")


def median_iqr(values):
    q1, _, q3 = quantiles(values, n=4, method="inclusive") if len(values) > 1 else (values[0],) * 3
    return median(values), q3 - q1


def slide_findings(largest, published, publication, by_case):
    """One plain-language line per experiment, for the generated slides."""
    def seconds(case, executors=2, profile=largest):
        entries = by_case.get((profile, case, executors))
        return median(row["seconds"] for row in entries) if entries else None

    def task(case, key):
        values = [row["tasks"][key] for row in by_case.get((largest, case, 2), []) if row["tasks"][key] is not None]
        return median(values) if values else None

    lines = []
    joins = [(name.upper(), seconds("merge", profile=name.upper()), seconds("broadcast", profile=name.upper()))
             for name in published]
    joins = [f"{name} {merge / broadcast:.2f}×" for name, merge, broadcast in joins if merge and broadcast]
    if joins:
        lines.append("Broadcast join nhanh hơn sort-merge: " + ", ".join(joins) + ".")
    scale = [(n, seconds("merge", n)) for n in (1, 2, 3, 4)]
    scale = [(n, value) for n, value in scale if value]
    if len(scale) > 1 and scale[0][0] == 1:
        times = " → ".join(f"{value:.1f} s" for _, value in scale)
        gains = ", ".join(f"{n} executor {scale[0][1] / value:.2f}×" for n, value in scale[1:])
        lines.append(f"Scale-out trên {largest}: {times} (speedup {gains}).")
    p95 = [task(case, "successful_task_p95_ms") for case in ("skew-off", "skew-on", "skew-salt")]
    if all(value is not None for value in p95):
        lines.append(f"Data skew: task p95 {p95[0]:.0f} ms khi tắt AQE, {p95[1]:.0f} ms với AQE skew join, "
                     f"{p95[2]:.0f} ms với salting 16 bucket.")
    layout = publication.get("layout") or {}
    year, bucket = seconds("join-year"), seconds("join-bucket")
    if "works_year_bucket" in layout and year and bucket:
        lines.append(f"Layout year + bucket(16) sinh {layout['works_year_bucket']['files']:,} file so với "
                     f"{layout['works_year']['files']:,}; join đa năm {bucket:.1f} s so với {year:.1f} s.")
    fault, base = seconds("fault"), seconds("merge")
    if fault and base:
        lines.append(f"Mất executor giữa lúc join: lượt đo {fault:.1f} s so với {base:.1f} s khi không lỗi.")
    return lines


def build_outputs(folder, published, samples, complete):
    profile = list(published)[-1]
    publication = published[profile]
    analytics = {}
    for file in (folder / f"trino-{profile}").glob("*.csv"):
        analytics[file.stem] = list(DictReader(StringIO(file.read_text(encoding="utf-8"))))
    dashboard_data = json.dumps({
        "profile": profile.upper(), "release": publication["release"],
        "namespace": publication["namespace"], "analytics": analytics,
        "snapshots": {name: str(snapshot) if snapshot is not None else None
                      for name, snapshot in publication["snapshots"].items()},
        "works": publication["quality"]["table_rows"]["works"],
        # Open on the last complete year: OpenAlex has a few records dated in the future (2029, 2050...).
        "default_year": str(publication["last_complete_year"]) if publication.get("last_complete_year") else None,
    }, ensure_ascii=False).replace("<", "\\u003c")
    (folder / "dashboard.html").write_text(
        DASHBOARD.read_text(encoding="utf-8").replace("<!-- DATA -->", dashboard_data), encoding="utf-8"
    )
    (folder / "results.json").write_bytes(json_bytes({
        "completed_requested_suite": complete, "publications": published, "benchmarks": samples,
    }))
    rows = []
    by_case = defaultdict(list)
    for sample in samples:
        for row in sample["results"]:
            tasks = row["tasks"]
            case = (sample["profile"].upper(), row["case"], sample["executors"])
            by_case[case].append(row)
            rows.append({
                "profile": case[0], "case": case[1], "executors_requested": case[2],
                "executors_measured": len(tasks["executor_ids"]), "repeat": row["repeat"],
                "seconds": row["seconds"], "sql_seconds": tasks["sql_elapsed_seconds"],
                "input_bytes": tasks["input_bytes"], "shuffle_read_bytes": tasks["shuffle_read_bytes"],
                "shuffle_write_bytes": tasks["shuffle_write_bytes"], "disk_spill_bytes": tasks["disk_spill_bytes"],
                "memory_spill_bytes": tasks["memory_spill_bytes"], "failed_task_attempts": tasks["unsuccessful_task_attempts"],
                "peak_task_execution_memory_bytes": tasks["max_task_peak_execution_memory_bytes"],
                "task_median_ms": tasks["successful_task_median_ms"], "task_p95_ms": tasks["successful_task_p95_ms"],
                "task_max_ms": tasks["successful_task_max_ms"], "result_rows": row["signature"]["rows"],
                "result_total": row["signature"]["total"], "result_hash_sum": row["signature"]["hash_sum"],
            })
    if rows:
        with (folder / "benchmark.csv").open("w", encoding="utf-8", newline="") as output:
            writer = DictWriter(output, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)

    report = [
        "# Scientific Knowledge Lake — kết quả chạy", "",
        f"- Trạng thái {'đã hoàn thành chế độ được yêu cầu' if complete else 'chưa hoàn thành chế độ được yêu cầu'}.",
        f"- OpenAlex release: `{publication['release']}`",
        "- Pipeline: OpenAlex → SeaweedFS Bronze → Spark trên Kubernetes → Iceberg Silver/Gold → Trino.", "",
        "## Dữ liệu và đối soát", "",
        "| Profile | Bronze nén (GB) | Works | Gold groups | Work-country | Iceberg snapshot Gold |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for name, result in published.items():
        size = sum(entity["compressed_bytes"] for entity in result["bronze"].values()) / 10**9
        report.append(f"| {name.upper()} | {size:.3f} | {result['quality']['table_rows']['works']:,} | "
                      f"{result['gold']['rows']:,} | {int(result['gold']['total']):,} | "
                      f"`{result['snapshots']['gold_topic_country']}` |")
    report += [
        "", "Spark và Trino đối soát snapshot của từng bảng, số nhóm và tổng lượt work-country của Gold. "
        "Pilot đối soát SHA-256 toàn bộ hàng. Các biến thể Spark đối soát count, sum và tổng xxhash64 từng hàng.", "",
        "## Benchmark", "",
    ]
    if not rows:
        report += ["Chế độ pilot chỉ chạy kiểm tra end-to-end. Đo hiệu năng yêu cầu chế độ S hoặc Full.", ""]
    else:
        report += [
            "| Profile | Biến thể | Executors yêu cầu | Executors quan sát | n | Median (s) | IQR (s) | Input MiB | Shuffle read MiB | Spill disk MiB | Peak exec mem/task MiB | Task p95 (ms) |",
            "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for (name, case, executors), entries in sorted(by_case.items()):
            mid, iqr = median_iqr([row["seconds"] for row in entries])
            metric = lambda key: median(row["tasks"][key] for row in entries) / 2**20
            actual = ", ".join(map(str, sorted({len(row["tasks"]["executor_ids"]) for row in entries})))
            p95 = [row["tasks"]["successful_task_p95_ms"] for row in entries]
            displayed_p95 = str(round(median(value for value in p95 if value is not None), 1)) if any(
                value is not None for value in p95
            ) else "—"
            report.append(f"| {name} | {case} | {executors} | {actual} | {len(entries)} | {mid:.2f} | {iqr:.2f} | "
                          f"{metric('input_bytes'):.2f} | {metric('shuffle_read_bytes'):.2f} | "
                          f"{metric('disk_spill_bytes'):.2f} | "
                          f"{metric('max_task_peak_execution_memory_bytes'):.2f} | {displayed_p95} |")
        report += ["", "Input, shuffle và spill là median của tổng task-attempt metrics. Peak exec mem/task là "
                   "median qua các lần lặp của Peak Execution Memory lớn nhất trong một task (bộ nhớ Spark "
                   "dành cho join/aggregate, không phải RSS của process). Thời gian gồm action "
                   "Spark và phần scheduling phát sinh trong action. Các biến thể trong cùng app chạy theo "
                   "thứ tự xáo trộn cố định cho mỗi lần lặp.", "", "### So sánh", ""]
        largest = profile.upper()
        for name in published:
            base = by_case.get((name.upper(), "merge", 2))
            other = by_case.get((name.upper(), "broadcast", 2))
            if base and other:
                ratio = median(x["seconds"] for x in base) / median(x["seconds"] for x in other)
                report.append(f"- {name.upper()} join: median sort-merge / broadcast = **{ratio:.2f}×**.")
        one = by_case.get((largest, "merge", 1))
        if one:
            baseline = median(x["seconds"] for x in one)
            executor_counts = sorted(executors for name, case, executors in by_case
                                     if name == largest and case == "merge" and executors > 1)
            for n in executor_counts:
                entries = by_case[largest, "merge", n]
                speedup = baseline / median(x["seconds"] for x in entries)
                report.append(f"- {largest} scale-out: speedup từ 1 lên {n} executor yêu cầu = **{speedup:.2f}×**.")
        for before, after in (("skew-off", "skew-on"), ("skew-off", "skew-salt"), ("scan-year", "scan-bucket"),
                              ("join-year", "join-bucket")):
            base, other = by_case.get((largest, before, 2)), by_case.get((largest, after, 2))
            if base and other:
                report.append(f"- {largest} `{before}` / `{after}`: median runtime ratio "
                              f"**{median(x['seconds'] for x in base) / median(x['seconds'] for x in other):.2f}×**.")
        skew = by_case.get((largest, "skew-on", 2), [])
        if skew:
            split = sum(bool(row["operators"]["isSkew=true"] or row["operators"]["AQEShuffleRead skewed"]) for row in skew)
            report += [f"- AQE final plan cho thấy split skew ở **{split}/{len(skew)}** lượt bật skew handling.",
                       "- `skew-salt` tắt AQE skew handling, chia mỗi institution key thành 16 bucket theo "
                       "hash của work_id và nhân bản bảng institutions 16 lần. Output được đối soát trùng `skew-off`."]
            salted = by_case.get((largest, "skew-salt", 2), [])
            plain = by_case.get((largest, "skew-off", 2), [])
            if salted and plain:
                tail = lambda rows: median(r["tasks"]["successful_task_max_ms"] or 0 for r in rows)
                report.append(f"- Task dài nhất (median qua lần lặp): skew-off **{tail(plain):.0f} ms**, "
                              f"skew-on **{tail(skew):.0f} ms**, skew-salt **{tail(salted):.0f} ms**.")
            top = publication["skew_keys"]
            if top:
                total = publication["quality"]["table_rows"]["work_institutions"]
                labels = ", ".join(f"`{row['institution_id']}` ({row['works']:,})" for row in top[:3])
                report.append(f"- Ba institution keys có nhiều work–institution edges nhất trong {total:,} edges: {labels}.")
        if publication["layout"]:
            report += ["", "### Bố trí dữ liệu", "",
                       f"| Layout | Data files | Bytes | Candidate files, {publication['last_complete_year']} | "
                       "Candidate bytes | File p10 / p50 / p90 (bytes) | Build (s) |",
                       "|---|---:|---:|---:|---:|---|---:|"]
            for name, data in publication["layout"].items():
                sizes = " / ".join(map(str, data["file_size_p10_p50_p90"] or []))
                report.append(f"| {name} | {data['files']} | {data['bytes']} | {data['year_candidate_files']} | "
                              f"{data['year_candidate_file_bytes']} | {sizes} | "
                              f"{data['build_and_metadata_seconds']:.2f} |")
        fault = by_case.get((largest, "fault", 2), [])
        if fault:
            trial = next((entry for entry in fault if entry["fault"]["confirmed"]), fault[-1])
            status = "Xác nhận mất executor trong cửa sổ đo. Fingerprint khớp Gold." if trial["fault"]["confirmed"] else (
                "Chưa có sự kiện mất executor trong cửa sổ đo. Lượt này chưa xác nhận khả năng recovery."
            )
            folders = ", ".join(f"`failure{n}/`" for n in range(1, len(fault) + 1))
            report += ["", "### Fault recovery", "", status, "",
                       f"Lượt đo {trial['seconds']:.2f} s với {trial['tasks']['unsuccessful_task_attempts']} "
                       f"task attempts chưa hoàn tất thành công. Đã chạy {len(fault)} lượt (dừng ngay khi xác nhận "
                       f"được mất executor, tối đa 3); log nằm ở {folders}.", ""]

    report += [
        "", "## Giới hạn", "",
        "- Works được chọn theo shard. Kết quả analytics chỉ mô tả tập con, không ước lượng toàn OpenAlex.",
        "- Executor chia sẻ CPU, bộ nhớ và disk của một host chạy kind. Số đo phục vụ so sánh trên host đã ghi nhận.",
        "- Caching bên dưới engine, file layout và biến động I/O có thể ảnh hưởng runtime. IQR chỉ mô tả các lượt chạy.",
        "- Dashboard chính là Superset truy vấn trực tiếp Gold qua Trino. `dashboard.html` là bản offline từ CSV "
        "do Trino xuất, giới hạn top N mỗi năm, dùng khi trình bày không có cụm.",
        "", "## Evidence", "",
        "- `results.json` chứa lock hash, snapshot IDs, chất lượng dữ liệu, thông số và kết quả từng lượt.",
        "- `benchmark.csv`, `*.plan.txt` và `spark-events.jsonl` hỗ trợ kiểm tra lại số liệu.",
        "- `superset.json` ghi dashboard Superset của run và lệnh port-forward để mở. SQL Lab trên cùng kết nối "
        "Trino dùng cho truy vấn tương tác.",
        "- `dashboard.html` mở trực tiếp bằng trình duyệt. CSV gốc nằm trong thư mục `trino-<profile>/`.", "",
    ]
    (folder / "REPORT.md").write_text("\n".join(report), encoding="utf-8")
    demo = [
        "# Scientific Knowledge Lake — kịch bản trình bày", "",
        "## 1. Bài toán", "",
        "Đo khả năng xử lý multi-table joins trên metadata học thuật. Minh họa xu hướng topic, "
        "Open Access, trích dẫn và cộng tác quốc tế từ tập con OpenAlex.", "",
        "## 2. Pipeline và entity relationships", "",
        "Mở `docs/SYSTEM_DESIGN.md` ở thư mục giải nén. Giải thích lựa chọn object storage, "
        "Iceberg snapshot, Spark executor, Trino serving và các bảng cạnh authorship.", "",
        "## 3. Ingestion và đối soát", "",
        f"Chọn release `{publication['release']}`, profile `{profile.upper()}`, "
        f"{publication['quality']['table_rows']['works']:,} Works. "
        "Mở lock manifest và `trino-*/verification.json` để chỉ ra hash, row count và snapshot.", "",
        "## 4. Dữ liệu phục vụ phân tích", "",
        "Mở dashboard Superset theo lệnh trong `superset.json`. Dùng bộ lọc năm và topic, chỉ ra phân bố "
        "citation, tỷ lệ OA, sản lượng theo tổ chức/quốc gia, cộng tác giữa hai quốc gia và emerging topics. "
        "Mở SQL Lab để chạy một truy vấn drill-down trên Silver. Nếu không có cụm, dùng `dashboard.html`.", "",
        "## 5. Kết quả thực nghiệm", "",
        "Dùng bảng Benchmark trong `REPORT.md`. So sort-merge và broadcast, S/M/L, 1/2/4 executors, "
        "skew off/on, layout và fault theo evidence đã sinh. Mở final plan cùng `benchmark.csv`.", "",
        "## 6. Giới hạn và kết luận", "",
        "Giải thích phạm vi shard, resource sharing của kind và cache/I/O trên host. "
        "Dựa vào Spark event log và fingerprint để trình bày kết quả fault recovery.", "",
    ]
    (folder / "DEMO.md").write_text("\n".join(demo), encoding="utf-8")
    outcomes = [
        f"{name.upper()} · {result['quality']['table_rows']['works']:,} Works · "
        f"{result['gold']['rows']:,} Gold groups."
        for name, result in published.items()
    ]
    comparisons = slide_findings(profile.upper(), published, publication, by_case)
    comparisons = comparisons or ["Benchmark định lượng sẽ có khi chạy chế độ S hoặc Full."]
    experiment_rows = by_case.get((profile.upper(), "fault", 2), [])
    fault_summary = (
        "Spark event log xác nhận executor bị mất khi chạy query và output fingerprint khớp Gold."
        if any(row["fault"]["confirmed"] for row in experiment_rows) else
        "Lượt chạy hiện tại chưa xác nhận fault recovery."
    )
    slides = [
        ("Scientific Knowledge Lake", [
            "Project 4 · Big Data Storage and Processing",
            f"OpenAlex {publication['release']} · Profile {profile.upper()}",
        ]),
        ("Pipeline trên Kubernetes", [
            "Public S3 → SeaweedFS Bronze → Spark → Iceberg Silver/Gold → Trino → Superset.",
            "Spark vừa phân tán ETL và joins, vừa ghi physical plans và event logs.",
        ]),
        ("Tập con và đối soát", outcomes + [
            "Giữ nguyên dimensions và chọn Works bằng thứ tự shard theo hash seed.",
            "Trino và Spark kiểm tra Iceberg snapshots cùng số nhóm và tổng lượt work-country.",
        ]),
        ("Analytics", [
            "Sản lượng theo topic, tổ chức và quốc gia. Theo dõi tỷ lệ OA và phân bố trích dẫn.",
            "Cộng tác quốc tế đếm work duy nhất theo từng cặp quốc gia và yêu cầu hai tác giả khác nhau.",
        ]),
        ("Kết quả thực nghiệm", comparisons),
        ("Fault recovery và giới hạn", [
            fault_summary,
            "Spark executors của kind dùng chung host. Kết quả mô tả tập con và tài nguyên đã đo.",
        ]),
    ]
    html = []
    for title, points in slides:
        bullets = "".join(f"<li>{escape(point)}</li>" for point in points)
        links = '<p><a href="dashboard.html">Dashboard</a> · <a href="REPORT.md">Báo cáo</a></p>'
        html.append(f"<section><h1>{escape(title)}</h1><ul>{bullets}</ul>{links}</section>")
    template = Path("docs/presentation.template.html").read_text(encoding="utf-8")
    (folder / "presentation.html").write_text(template.replace("<!-- SLIDES -->", "\n".join(html)), encoding="utf-8")
