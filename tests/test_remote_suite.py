"""Offline regression checks for the portable suite, without Docker or Spark."""

import json
from hashlib import sha256
from io import BytesIO
from pathlib import Path
from subprocess import CompletedProcess

import pytest

from openalex_lake import cluster, suite
from openalex_lake.benchmark_fetch import missing_shards
from openalex_lake.snapshot import Selection
from openalex_lake.suite import ANALYTICS, LAUNCH, PROFILES, render_job, validate_benchmarks
from openalex_lake.suite_output import build_outputs
from scripts.spark_event_metrics import grouped_execution_ids, sql_metrics


def test_render_kubernetes_payload():
    yaml = pytest.importorskip("yaml")
    selection = Selection.load(Path(PROFILES["s"]))
    config, job = render_job("rportable01", "lake.rportable_s", "benchmark", selection, 4, "3g", 64,
                             ["--cases", "merge,broadcast"])
    driver = yaml.safe_load(config["data"]["driver.yaml"])
    items = {item["key"]: item["path"] for item in driver["spec"]["volumes"][0]["configMap"]["items"]}
    assert items.keys() == config["data"].keys() - {"driver.yaml"}
    assert items["suite_spark.py"] == "openalex_lake/suite_spark.py"
    assert all(f"{case}.sql" in items for case in ANALYTICS)
    args = job["spec"]["template"]["spec"]["containers"][0]["args"]
    assert args.count("spark.executor.instances=4") == 1
    assert "spark.executor.instances=2" not in args
    assert args[args.index(LAUNCH) + 1:] == [
        "benchmark", "--namespace", "lake.rportable_s", "--cases", "merge,broadcast"
    ]
    assert set(Selection.load(Path(PROFILES["m"])).shards) < set(Selection.load(Path(PROFILES["l"])).shards)
    assert args[args.index("--driver-memory") + 1] == "3g"
    _, split = render_job("rportable02", "lake.rportable_s", "benchmark", selection, 2, "3g", 64, [], "2g")
    split_args = split["spec"]["template"]["spec"]["containers"][0]["args"]
    assert split_args[split_args.index("--driver-memory") + 1] == "2g"
    assert split_args[split_args.index("--executor-memory") + 1] == "3g"
    assert "spark.executor.memoryOverhead=512m" in split_args
    _, heavy = render_job("rportable03", "lake.rportable_l", "publish", selection, 2, "6g", 64, [], "3g",
                          ("2048m", "1024m"))
    heavy_args = heavy["spec"]["template"]["spec"]["containers"][0]["args"]
    assert heavy_args[heavy_args.index("--executor-memory") + 1] == "6g"
    assert "spark.executor.memoryOverhead=2048m" in heavy_args
    assert "spark.driver.memoryOverhead=1024m" in heavy_args
    assert "spark.executor.memoryOverhead=512m" not in heavy_args


def test_superset_dataset_is_virtual_and_reused():
    from openalex_lake.superset_dashboard import dataset_id

    class Fake:
        def __init__(self, existing):
            self.existing, self.posted = existing, []

        def find(self, resource, **equals):
            return self.existing

        def request(self, method, path, body=None, allow=()):
            self.posted.append(body)
            return {"id": 42}

    fresh = Fake(None)
    assert dataset_id(fresh, 1, "r1_l", "gold_topic_year") == 42
    assert fresh.posted[0]["table_name"] == "r1_l__gold_topic_year"
    assert fresh.posted[0]["sql"] == 'SELECT * FROM lake."r1_l"."gold_topic_year"'
    reused = Fake(7)
    assert dataset_id(reused, 1, "r1_l", "gold_topic_year") == 7 and not reused.posted


def test_metrics_are_bound_to_job_group_and_sql_window(tmp_path):
    path = tmp_path / "event-log.jsonl"
    events = [
        {"Event": "SparkListenerSQLExecutionStart", "executionId": 3, "time": 100},
        {"Event": "SparkListenerJobStart", "Job ID": 7, "Stage IDs": [5],
         "Properties": {"spark.jobGroup.id": "openalex-merge-1", "spark.sql.execution.id": "3"}},
        {"Event": "SparkListenerTaskEnd", "Stage ID": 5, "Stage Attempt ID": 0,
         "Task Info": {"Finish Time": 170, "Launch Time": 120, "Executor ID": "1"},
         "Task End Reason": {"Reason": "Success"},
         "Task Metrics": {"Input Metrics": {"Bytes Read": 123}, "Disk Bytes Spilled": 4}},
        {"Event": "SparkListenerSQLExecutionEnd", "executionId": 3, "time": 180},
        {"Event": "SparkListenerTaskEnd", "Stage ID": 5, "Stage Attempt ID": 1,
         "Task Info": {"Finish Time": 190, "Launch Time": 180, "Executor ID": "2"},
         "Task End Reason": {"Reason": "Success"},
         "Task Metrics": {"Input Metrics": {"Bytes Read": 100000}}},
    ]
    path.write_text("".join(json.dumps(event) + "\n" for event in events), encoding="utf-8")
    assert grouped_execution_ids(path) == {"openalex-merge-1": {3}}
    result = sql_metrics(path, 3)
    assert result["executor_ids"] == ["1"]
    assert result["input_bytes"] == 123 and result["disk_spill_bytes"] == 4
    assert result["sql_elapsed_seconds"] == 0.08 and result["successful_task_p95_ms"] == 50


def test_dashboard_preserves_snapshot_precision_and_sanitizes_embedded_rows(tmp_path):
    trino = tmp_path / "trino-pilot"
    trino.mkdir()
    (trino / "topic_year.csv").write_text(
        "publication_year,topic_name,works\n2025,</script><script>alert(1)</script>,123\n", encoding="utf-8"
    )
    snapshot = 8123456789123456789
    run = {"release": "2026-10-14", "namespace": "lake.rtest_pilot", "bronze": {},
           "quality": {"table_rows": {"works": 123}},
           "snapshots": {"gold_topic_country": snapshot},
           "gold": {"rows": 10, "total": "12"}, "last_complete_year": 2025}
    build_outputs(tmp_path, {"pilot": run}, [], True)
    dashboard = (tmp_path / "dashboard.html").read_text(encoding="utf-8")
    assert '"default_year": "2025"' in dashboard
    assert '"gold_topic_country": "8123456789123456789"' in dashboard
    assert "<script>alert(1)</script>" not in dashboard
    assert "Kubernetes" in (tmp_path / "REPORT.md").read_text(encoding="utf-8")
    assert (tmp_path / "presentation.html").read_text(encoding="utf-8").count("<section>") == 6
    assert (tmp_path / "DEMO.md").is_file()


def test_benchmark_rejects_divergent_gold_results():
    published = {"s": {"gold": {"rows": 2, "total": "4", "hash_sum": "50"}}}
    measurement = {"case": "merge", "signature": {"rows": 2, "total": "4", "hash_sum": "49"}}
    with pytest.raises(ValueError, match="Benchmark result differs"):
        validate_benchmarks(published, [{"profile": "s", "results": [measurement]}])


def test_bronze_multipart_commits_conditionally_and_verifies_readback(monkeypatch):
    boto3 = pytest.importorskip("boto3")
    from botocore.stub import Stubber

    monkeypatch.setattr(cluster, "MULTIPART_BYTES", 5)
    client = boto3.client("s3", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")
    body = b"test-shard"
    digest = sha256(body).hexdigest()
    target = {"Bucket": cluster.BUCKET, "Key": "raw/test.gz"}
    upload = {**target, "UploadId": "test-upload"}
    parts = [{"PartNumber": 1, "ETag": '"part-1"'}, {"PartNumber": 2, "ETag": '"part-2"'}]
    with Stubber(client) as stub:
        stub.add_client_error("get_object", "NoSuchKey", http_status_code=404, expected_params=target)
        stub.add_response("create_multipart_upload", {"UploadId": upload["UploadId"]},
                          {**target, "Metadata": {"sha256": digest}})
        for part, block in zip(parts, (body[:5], body[5:]), strict=True):
            stub.add_response("upload_part", {"ETag": part["ETag"]},
                              {**upload, "PartNumber": part["PartNumber"], "Body": block})
        stub.add_response("complete_multipart_upload", {},
                          {**upload, "IfNoneMatch": "*", "MultipartUpload": {"Parts": parts}})
        stub.add_response("get_object", {"ContentLength": len(body), "Body": BytesIO(body)}, target)
        cluster.store_and_verify(client, target["Key"], BytesIO(body), len(body), digest)
        stub.assert_no_pending_responses()


def test_transient_kubernetes_read_is_retried(monkeypatch):
    responses = iter((CompletedProcess([], 1, "", "net/http: TLS handshake timeout"),
                      CompletedProcess([], 0, '{"status": {"succeeded": 1}}', "")))
    monkeypatch.setattr(suite.subprocess, "run", lambda *args, **kwargs: next(responses))
    waits = []
    monkeypatch.setattr(suite, "sleep", waits.append)

    response = suite.call(Path("kubeconfig"), "get", "job", "spark-submit-test", "-o", "json")

    assert json.loads(response)["status"]["succeeded"] == 1
    assert waits == [1]


def test_superset_layout_and_filters_cover_every_chart():
    from openalex_lake.superset_dashboard import TABLES, chart_specs, layout, native_filter

    specs = chart_specs(2025)
    assert len(specs) == 8 and {table for _, table, _, _, _ in specs} == set(TABLES)
    charts = [(key, number, width, name) for number, (key, _, name, width, _) in enumerate(specs, 1)]
    position = layout("t", "md", charts)
    rows = [position[row] for row in position["GRID_ID"]["children"]]
    assert all(sum(position[item]["meta"]["width"] for item in row["children"]) <= 12 for row in rows)
    placed = {item["meta"]["chartId"] for item in position.values()
              if isinstance(item, dict) and item.get("type") == "CHART"}
    assert placed == set(range(1, 9))
    year = native_filter("f", "n", "filter_range", 1, "publication_year", list(range(1, 9)), [8])
    assert year["chartsInScope"] == list(range(1, 8)) and year["scope"]["excluded"] == [8]


def test_benchmark_fetch_only_selects_shards_beyond_locked_s():
    base = Selection.load(Path(PROFILES["s"]))
    medium = Selection.load(Path(PROFILES["m"]))
    large = Selection.load(Path(PROFILES["l"]))
    known, remaining_m = missing_shards(medium, base)
    _, remaining_l = missing_shards(large, base)

    assert len(known) == 107
    assert len(remaining_m) == 42
    assert len(remaining_l) == 94
    assert set(remaining_m) < set(remaining_l)
    assert all(shard.entity == "works" and shard.key not in known for shard in remaining_l)
