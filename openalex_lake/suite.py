"""Run Scientific Knowledge Lake on the isolated Project 4 Kubernetes cluster."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re
import subprocess
from time import monotonic, sleep
from urllib.error import URLError
from urllib.request import urlopen

from openalex_lake.cluster import BUCKET, kube, object_store_forward, store_and_verify
from openalex_lake.snapshot import (
    Selection, download_shard, fetch_manifest, json_bytes, select_shards, validate_local, write_immutable,
)
from openalex_lake.suite_output import build_outputs
from openalex_lake.superset_dashboard import provision_run
from scripts.spark_event_metrics import events, grouped_execution_ids, sql_metrics


PROFILES = {
    "pilot": "evidence/w1/openalex_smoke.lock.json",
    "s": "evidence/day1/openalex_s.lock.json",
    "m": "manifests/works-20-gb.json",
    "l": "manifests/works-40-gb.json",
}
ANALYTICS = {
    "topic_year": ("publication_year DESC, works DESC, topic_id", 30),
    "institution_year": ("publication_year DESC, works DESC, institution_id", 20),
    "country_year": ("publication_year DESC, works DESC, country_code", 30),
    "citation_bins": ("publication_year DESC, citation_bin", 10),
    "country_collaboration": ("publication_year DESC, shared_works DESC, country_a, country_b", 20),
    "emerging_topics": ("change_percentage_points DESC, topic_id", 50),
}
EXPECTED_CONTEXT = "kind-openalex-lake"
# SHA-256 of the sorted pilot Gold rows, agreed by the SQLite/Python reference (evidence/day1).
EXPECTED = "36cf187f1ae440a54198d146fc3237282bc48a6f514cf3d9a1d56ab75239982d"
LAUNCH = "local:///opt/openalex-payload/launch.py"


class KubeError(RuntimeError):
    """A kubectl command failed; `transient` marks API-server unavailability rather than a job error."""

    def __init__(self, message, transient=False):
        super().__init__(message)
        self.transient = transient


TRANSIENT_KUBE = ("tls handshake timeout", "i/o timeout", "connection reset", "connection refused",
                  "context deadline exceeded", "temporarily unable to handle the request",
                  "unable to connect to the server", "http2: client connection lost", "unexpected eof",
                  "etcdserver: request timed out", "server is currently unable to handle the request",
                  "the server was unable to return a response")
API_OUTAGE_SECONDS = 15 * 60


def call(config, *command, body=None, timeout=120):
    read_only = command[0] in {"get", "logs", "version", "config"} or command[:3] == (
        "exec", "-i", "deployment/trino",
    )
    # Read-only calls ride out about 1.5 minutes of API-server stalls (1+2+4+8+16+30+30 s).
    attempts = 8 if read_only else 1
    for attempt in range(attempts):
        try:
            response = subprocess.run(
                kube(config, *command), input=body, capture_output=True, encoding="utf-8",
                errors="replace", check=False, timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            if attempt + 1 == attempts:
                raise
        else:
            if not response.returncode:
                return response.stdout
            transient = any(message in response.stderr.lower() for message in TRANSIENT_KUBE)
            if attempt + 1 == attempts or not transient:
                raise KubeError(f"{' '.join(command[:4])}: {response.stderr.strip()}", transient)
        sleep(min(2 ** attempt, 30))


def create(config, resource):
    call(config, "create", "-f", "-", body=json.dumps(resource))


def s3_client(credentials, endpoint):
    import boto3
    from botocore.config import Config

    settings = dict(line.split("=", 1) for line in credentials.read_text(encoding="utf-8").splitlines())
    return boto3.client(
        "s3", endpoint_url=endpoint, region_name="us-east-1",
        aws_access_key_id=settings["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=settings["AWS_SECRET_ACCESS_KEY"],
        config=Config(s3={"addressing_style": "path"}, connect_timeout=10, read_timeout=120,
                      request_checksum_calculation="when_required"),
    )


def stage_sources(args, names, client):
    from botocore.exceptions import BotoCoreError, ClientError

    frozen = args.current_manifest
    local_root = Path("data/openalex")
    # Downloads stay under the run folder until Bronze verifies them, so -Resume continues
    # partially fetched ranges instead of starting multi-GB shards again.
    raw_root = args.work / "staging"
    raw_root.mkdir(exist_ok=True)
    checksums = raw_root / "checksums"
    checksums.mkdir(exist_ok=True)
    lock_cache = args.credentials.parent / "source-locks"
    lock_cache.mkdir(exist_ok=True)
    known = {}
    verified = set()
    local_locks = {}
    for budget in (20, 40):
        lock_file = local_root / "plans" / f"works-{budget}-gb.lock.json"
        if lock_file.is_file():
            local = Selection.load(lock_file)
            if not local.locked:
                raise ValueError(f"Missing shard checksum in {lock_file}")
            for shard in local.shards:
                signature = (local.release, local.upstream_sha256, shard.key)
                if local_locks.setdefault(signature, shard) != shard:
                    raise ValueError(f"Incompatible local locks for {shard.key}")
    for name in names:
        path = args.work / f"{name}.lock.json"
        if frozen is not None:
            budget = {"s": 5, "m": 20, "l": 40}.get(name)
            selection = select_shards(
                frozen, "smoke" if name == "pilot" else "benchmark",
                works_budget_bytes=None if budget is None else budget * 10**9,
            )
        else:
            selection = Selection.load(Path(PROFILES[name]))
        unsigned = replace(selection, shards=tuple(replace(shard, sha256=None) for shard in selection.shards))
        cached = lock_cache / f"{sha256(unsigned.to_bytes()).hexdigest()}.json"
        if cached.exists():
            previous = Selection.load(cached)
            previous_unsigned = replace(previous, shards=tuple(
                replace(shard, sha256=None) for shard in previous.shards
            ))
            if not previous.locked or previous_unsigned != unsigned or (selection.locked and selection != previous):
                raise ValueError(f"Saved lock belongs to another selection: {cached}")
            selection = previous

        items = []
        for shard in selection.shards:
            signature = (selection.release, shard.key)
            retained = known.get(signature) or local_locks.get((selection.release, selection.upstream_sha256, shard.key))
            if retained:
                if replace(retained, sha256=shard.sha256) != shard:
                    raise ValueError(f"Incompatible shard metadata: {shard.key}")
                if shard.sha256 and shard.sha256 != retained.sha256:
                    raise ValueError(f"Incompatible shard hashes: {shard.key}")
                shard = retained
            items.append(shard)
        unresolved = any(shard.sha256 is None for shard in items)

        def verify_manifest():
            if sha256(fetch_manifest()).hexdigest() != selection.upstream_sha256:
                raise ValueError("OpenAlex upstream manifest changed. See docs/RUNBOOK.md about --refresh-release.")

        if unresolved:
            verify_manifest()

        def stage(shard):
            key = shard.raw_key(selection.release)
            if key in verified:
                return shard
            checkpoint = checksums / f"{sha256(key.encode()).hexdigest()}.sha256"
            if shard.sha256 is None and checkpoint.is_file():
                shard = replace(shard, sha256=checkpoint.read_text(encoding="ascii").strip())
            if shard.sha256:
                try:
                    client.head_object(Bucket=BUCKET, Key=key)
                except ClientError as error:
                    if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
                        raise
                else:
                    store_and_verify(client, key, BytesIO(), shard.compressed_bytes, shard.sha256)
                    return shard
                local_path = shard.raw_path(local_root, selection.release)
                if local_path.is_file():
                    validate_local(shard, local_path)
                    with local_path.open("rb") as source:
                        store_and_verify(client, key, source, shard.compressed_bytes, shard.sha256)
                    return shard
            locked = download_shard(shard, raw_root, selection.release)
            write_immutable(checkpoint, (locked.sha256 + "\n").encode("ascii"))
            staged = locked.raw_path(raw_root, selection.release)
            with staged.open("rb") as source:
                store_and_verify(client, key, source, locked.compressed_bytes, locked.sha256)
            staged.unlink()
            return locked

        def stage_with_retry(shard):
            # Each step is idempotent: Bronze writes are conditional and downloads are checkpointed.
            for attempt in range(6):
                try:
                    return stage(shard)
                except BotoCoreError as error:
                    if attempt == 5:
                        raise
                    print(f"{shard.key}: object store connection failed ({error}); retrying", flush=True)
                    sleep(min(5 * 2 ** attempt, 60))

        print(f"{name.upper()} Bronze: {len(items)} shards", flush=True)
        with ThreadPoolExecutor(max_workers=args.download_workers) as pool:
            locked_items = tuple(pool.map(stage_with_retry, items))
        if unresolved:
            verify_manifest()
        selection = replace(selection, shards=locked_items)
        payload = selection.to_bytes()
        write_immutable(cached, payload)
        write_immutable(path, payload)
        digest = sha256(payload).hexdigest()
        store_and_verify(client, f"manifests/{digest}.json", BytesIO(payload), len(payload), digest)
        for shard in locked_items:
            known[(selection.release, shard.key)] = shard
            verified.add(shard.raw_key(selection.release))
        store_and_verify(client, "spark-events/.keep", BytesIO(), 0, sha256(b"").hexdigest())
        yield name, selection


def render_job(run, namespace, mode, selection, executors, memory, partitions, arguments, driver_memory=None,
               overhead=None):
    """overhead: optional (executor, driver) off-heap sizes such as ("2048m", "1024m")."""
    import yaml

    replacements = {"spark.executor.instances": str(executors), "spark.sql.shuffle.partitions": str(partitions),
                    "spark.kubernetes.executor.deleteOnTermination": "true",
                    "spark.sql.ansi.enabled": "true",
                    "spark.scheduler.minRegisteredResourcesRatio": "1.0",
                    "spark.scheduler.maxRegisteredResourcesWaitingTime": "120s"}
    if overhead:
        replacements["spark.executor.memoryOverhead"], replacements["spark.driver.memoryOverhead"] = overhead
    if mode == "publish":
        replacements["spark.kubernetes.allocation.batch.size"] = str(executors)
    driver = yaml.safe_load(Path("infra/kubernetes/driver.yaml").read_text().replace("@RUN@", run))
    mounted = {
        "__init__.py": "openalex_lake/__init__.py", "snapshot.py": "openalex_lake/snapshot.py",
        "profile.py": "openalex_lake/profile.py", "spark_pipeline.py": "openalex_lake/spark_pipeline.py",
        "suite_spark.py": "openalex_lake/suite_spark.py", "topic_country_join.sql": "sql/topic_country_join.sql",
        **{f"{name}.sql": f"sql/analytics/{name}.sql" for name in ANALYTICS},
    }
    data = {key: Path(path).read_text(encoding="utf-8") for key, path in mounted.items()}
    data["launch.py"] = "from openalex_lake.suite_spark import main\n\nmain()\n"
    data["selection.json"] = selection.to_bytes().decode()
    files = [*mounted, "launch.py", "selection.json"]
    driver["spec"]["volumes"][0]["configMap"]["items"] = [
        {"key": key, "path": mounted[key] if key.endswith(".py") and key != "launch.py" else key}
        for key in files
    ]
    data["driver.yaml"] = yaml.safe_dump(driver)
    payload = {"apiVersion": "v1", "kind": "ConfigMap",
               "metadata": {"name": f"openalex-payload-{run}"}, "data": data}
    if len(json.dumps(payload).encode()) >= 1_000_000:
        raise ValueError("Driver payload exceeds the Kubernetes ConfigMap size limit")

    job = yaml.safe_load(Path("infra/kubernetes/pilot-job.yaml").read_text().replace("@RUN@", run))
    container = job["spec"]["template"]["spec"]["containers"][0]
    spark = container["args"][:container["args"].index(LAUNCH)]
    spark[spark.index("--executor-memory") + 1] = memory
    spark[spark.index("--driver-memory") + 1] = driver_memory or memory
    spark[spark.index("--name") + 1] = f"openalex-{run}"
    retained = []
    for name, val in zip(spark[::2], spark[1::2]):
        if name != "--conf" or val.split("=", 1)[0] not in replacements:
            retained.extend((name, val))
    for key, value in replacements.items():
        retained.extend(("--conf", f"{key}={value}"))
    container["args"] = [*retained, LAUNCH, mode, "--namespace", namespace, *arguments]
    return payload, job


def phase(config, driver):
    output = call(config, "get", "pod", driver, "--ignore-not-found", "-o", "json")
    return json.loads(output) if output.strip() else {}


def inspect_and_inject(config, driver, pod, folder, deadline):
    def read_ui(endpoint, path):
        with urlopen(f"{endpoint}/api/v1/{path}", timeout=5) as response:
            return json.load(response)

    selector = pod["metadata"]["labels"]["spark-app-selector"]
    with object_store_forward(config, folder / "ui-forward.log", f"pod/{driver}", 4040) as endpoint:
        while monotonic() < deadline:
            if phase(config, driver).get("status", {}).get("phase") != "Running":
                break
            try:
                apps = read_ui(endpoint, "applications")
                if not apps:
                    sleep(0.25)
                    continue
                app = apps[0]["id"]
                jobs = read_ui(endpoint, f"applications/{app}/jobs?status=running")
                stages = {stage for job in jobs if job.get("jobGroup") == "openalex-fault-1"
                          and job["status"] == "RUNNING" for stage in job["stageIds"]}
                active = read_ui(endpoint, f"applications/{app}/stages?status=active")
                for stage in active:
                    if stage["stageId"] not in stages or stage["status"] != "ACTIVE":
                        continue
                    path = f"applications/{app}/stages/{stage['stageId']}/{stage['attemptId']}/taskList"
                    tasks = read_ui(endpoint, path + "?status=RUNNING&length=100")
                    ids = {task["executorId"] for task in tasks if task["status"] == "RUNNING"}
                    pods = json.loads(call(config, "get", "pods", "-l",
                                           f"spark-app-selector={selector},spark-role=executor", "-o", "json"))
                    for candidate in pods["items"]:
                        labels = candidate["metadata"]["labels"]
                        if (labels.get("spark-exec-id") not in ids
                                or labels.get("spark-app-selector") != selector
                                or labels.get("spark-role") != "executor"
                                or candidate["status"]["phase"] != "Running"
                                or candidate["metadata"].get("deletionTimestamp")):
                            continue
                        name = candidate["metadata"]["name"]
                        event = {"pod": name, "executor": labels["spark-exec-id"], "stage": stage["stageId"],
                                 "stage_attempt": stage["attemptId"], "observed_utc": datetime.now(timezone.utc).isoformat()}
                        event["pod_uid"] = candidate["metadata"]["uid"]
                        # Persist the target before sending the deletion request so a resumed run won't inject twice.
                        (folder / "fault.json").write_bytes(json_bytes(event))
                        call(config, "delete", "pod", name, "--wait=false")
                        event["deletion_requested_utc"] = datetime.now(timezone.utc).isoformat()
                        (folder / "fault.json").write_bytes(json_bytes(event))
                        return event
            except (URLError, TimeoutError):
                pass
            sleep(0.25)
    return None


def get_event_log(client, app_id, path):
    prefix = f"spark-events/{app_id}"
    deadline = monotonic() + 120
    while monotonic() < deadline:
        keys = client.list_objects_v2(Bucket=BUCKET, Prefix=prefix).get("Contents", [])
        if any(item["Key"] == prefix for item in keys):
            client.download_file(BUCKET, prefix, str(path))
            return
        sleep(2)
    raise RuntimeError(f"Completed Spark event log unavailable: {prefix}")


HEAVY_OVERHEAD = ("2048m", "1024m")


def run_job(args, client, name, profile, mode, selection, executors, arguments, fault=False):
    # A retried profile gets a fresh Iceberg namespace (publish uses CREATE, so a half-written attempt
    # cannot be reused) and fresh job/folder names; the failed attempt stays on disk as evidence.
    retry = args.retry.get(profile, "")
    name = f"{name}{retry}"
    run = f"{args.run}{name}"
    namespace = f"lake.{args.run}_{profile}" + (f"_{retry}" if retry else "")
    folder = args.work / name
    folder.mkdir(exist_ok=args.resume)
    pilot = profile == "pilot"
    # Publishing Silver/Gold and the layout/skew variants hold the most state per task; the
    # join/scale/fault benchmarks keep the standard size so their numbers stay comparable.
    heavy = not pilot and (mode == "publish" or name.startswith("variants"))
    if pilot:
        memory, driver_memory, overhead = "1g", "1g", None
    elif heavy:
        memory, driver_memory, overhead = args.heavy_memory, args.heavy_driver_memory, HEAVY_OVERHEAD
    else:
        memory, driver_memory, overhead = args.memory, args.driver_memory, None
    payload, job = render_job(run, namespace, mode, selection, executors, memory, args.partitions, arguments,
                              driver_memory, overhead)
    write_immutable(folder / "job.json", json_bytes(job))
    metrics = folder / "metrics.json"
    if args.resume and metrics.is_file():
        print(f"{name}: reusing recorded Spark result", flush=True)
        return json.loads(metrics.read_bytes())
    submit_name = f"spark-submit-{run}"
    current_job = args.resume and call(args.kubeconfig, "get", "job", submit_name, "--ignore-not-found", "-o", "name").strip()
    if current_job:
        print(f"{name}: reconnecting to {submit_name}", flush=True)
    else:
        current_payload = args.resume and call(
            args.kubeconfig, "get", "configmap", payload["metadata"]["name"], "--ignore-not-found", "-o", "json"
        ).strip()
        if current_payload:
            if json.loads(current_payload)["data"] != payload["data"]:
                raise ValueError(f"Existing payload differs from the requested run: {run}")
        else:
            create(args.kubeconfig, payload)
        create(args.kubeconfig, job)
        print(f"{name}: Spark {mode}, {executors} executors, namespace {namespace}", flush=True)
    driver = f"openalex-{run}-driver"
    deadline = monotonic() + args.timeout_hours * 3600
    fault_record = folder / "fault.json"
    injected = json.loads(fault_record.read_bytes()) if fault_record.is_file() else None
    failure = None
    outage_since = None
    try:
        while monotonic() < deadline:
            if fault and injected is None and fault_record.is_file():
                # An earlier attempt chose its target before an API error: never inject twice.
                injected = json.loads(fault_record.read_bytes())
                fault = False
            try:
                pod = phase(args.kubeconfig, driver)
                status = pod.get("status", {}).get("phase")
                if status == "Failed":
                    raise RuntimeError(f"Spark driver failed: {driver}")
                if fault and injected is None and status == "Running":
                    logs = call(args.kubeconfig, "logs", f"pod/{driver}")
                    if "OPENALEX_FAULT_UI_READY" in logs.splitlines():
                        injected = inspect_and_inject(args.kubeconfig, driver, pod, folder, deadline)
                        fault = False
                submit = json.loads(call(args.kubeconfig, "get", "job", submit_name, "-o", "json"))
            except (KubeError, subprocess.TimeoutExpired) as error:
                # Spark keeps running while the API server is saturated; only a long outage is fatal.
                if isinstance(error, KubeError) and not error.transient:
                    raise
                outage_since = outage_since or monotonic()
                if monotonic() - outage_since > API_OUTAGE_SECONDS:
                    raise
                print(f"{name}: Kubernetes API unavailable, still waiting ({error})", flush=True)
                sleep(10)
                continue
            outage_since = None
            if submit.get("status", {}).get("failed", 0):
                raise RuntimeError(f"Spark submit job failed: {run}")
            if status == "Succeeded" and submit.get("status", {}).get("succeeded", 0):
                break
            sleep(2)
        else:
            raise TimeoutError(f"Spark job exceeded the time limit: {driver}")
    except Exception as error:
        failure = error
    finally:
        for info, command in {
            "driver.log": ("logs", f"pod/{driver}"),
            "submit.log": ("logs", f"job/spark-submit-{run}"),
            "driver.json": ("get", "pod", driver, "-o", "json"),
        }.items():
            try:
                (folder / info).write_text(call(args.kubeconfig, *command), encoding="utf-8")
            except (KubeError, subprocess.TimeoutExpired):
                pass
    if failure is not None:
        raise failure
    logs = (folder / "driver.log").read_text(encoding="utf-8")
    results = [line.partition("=")[2] for line in logs.splitlines() if line.startswith("OPENALEX_SUITE=")]
    if len(results) != 1:
        raise RuntimeError(f"Expected one Spark result in {folder}")
    result = json.loads(results[0])
    result.update(profile=profile, namespace=namespace, executors=executors)
    event_log = folder / "spark-events.jsonl"
    get_event_log(client, result["application_id"], event_log)
    grouped = grouped_execution_ids(event_log)
    for row in result.get("results", []):
        group = row["group"]
        plan = logs.split(f"OPENALEX_PLAN_BEGIN {group}\n", 1)[1].split(f"OPENALEX_PLAN_END {group}\n", 1)[0]
        (folder / f"{group}.plan.txt").write_text(plan, encoding="utf-8")
        final_plan = plan.partition("== Initial Plan ==")[0]
        row["operators"] = {op: final_plan.count(op) for op in ("BroadcastHashJoin", "SortMergeJoin", "isSkew=true",
                                                           "AQEShuffleRead skewed", "Exchange")}
        ids = grouped.get(group, set())
        if len(ids) != 1:
            raise ValueError(f"Expected one SQL execution ID for {group}, found {ids}")
        row["tasks"] = sql_metrics(event_log, ids.pop())
        if row["case"] == "fault":
            removed = [ev for ev in events(event_log)
                       if ev["Event"] == "SparkListenerExecutorRemoved" and injected
                       and ev["Executor ID"] == injected["executor"]]
            window = row["tasks"]
            confirmed = any(window["sql_start_ms"] <= ev["Timestamp"] <= window["sql_end_ms"] for ev in removed)
            row["fault"] = {"injection": injected, "executor_removed": removed, "confirmed": confirmed}
    write_immutable(metrics, json_bytes(result))
    return result


def trino(config, sql):
    return call(config, "exec", "-i", "deployment/trino", "--", "trino",
                "--server", "http://127.0.0.1:8080", "--output-format", "CSV_HEADER",
                "--file", "/dev/stdin", body=sql.rstrip() + ";\n", timeout=1200)


def verify_and_export(args, result):
    from csv import DictReader
    from io import StringIO

    namespace = result["namespace"]
    gold = result["gold"]
    for table, expected in result["snapshots"].items():
        snapshot = list(DictReader(StringIO(trino(args.kubeconfig,
            f'SELECT snapshot_id FROM {namespace}."{table}$snapshots" ORDER BY committed_at DESC LIMIT 1'
        ))))
        observed = int(snapshot[0]["snapshot_id"]) if len(snapshot) == 1 else None
        if len(snapshot) > 1 or observed != expected:
            raise ValueError(f"Spark and Trino reported different snapshots for {table}")
    summary = list(DictReader(StringIO(trino(args.kubeconfig,
        f"SELECT count(*) AS row_count, coalesce(sum(publication_count),0) AS total FROM {namespace}.gold_topic_country"
    ))))[0]
    if (int(summary["row_count"]), int(summary["total"])) != (gold["rows"], int(gold["total"])):
        raise ValueError("Trino Gold counts differ from Spark")
    if result["profile"] == "pilot":
        rows = list(DictReader(StringIO(trino(args.kubeconfig,
            f"SELECT publication_year,topic_id,country_code,publication_count FROM {namespace}.gold_topic_country"
        ))))
        sorted_rows = sorted((int(r["publication_year"]), r["topic_id"], r["country_code"],
                              int(r["publication_count"])) for r in rows)
        digest = sha256(json.dumps(sorted_rows, separators=(",", ":")).encode()).hexdigest()
        if digest != gold["exact_sha256"] or (args.current_manifest is None and digest != EXPECTED):
            raise ValueError("Pilot Gold output differs from the expected SHA-256")
    output = args.work / f"trino-{result['profile']}"
    output.mkdir(exist_ok=args.resume)
    summary.update(namespace=namespace, snapshots=result["snapshots"])
    (output / "verification.json").write_bytes(json_bytes(summary))
    for name, (order, limit) in ANALYTICS.items():
        source = f"{namespace}.gold_{name}"
        if name == "emerging_topics":
            query = f"SELECT * FROM {source} ORDER BY {order} LIMIT {limit}"
        else:
            tie_break = order.partition(", ")[2]
            query = (f"SELECT * FROM (SELECT g.*, row_number() OVER "
                     f"(PARTITION BY publication_year ORDER BY {tie_break}) AS display_rank "
                     f"FROM {source} g) WHERE display_rank <= {limit} ORDER BY {order}")
        (output / f"{name}.csv").write_text(trino(args.kubeconfig, query), encoding="utf-8")


def validate_benchmarks(published, samples):
    signatures = {}
    for result in samples:
        profile = result["profile"]
        gold = {k: v for k, v in published[profile]["gold"].items() if k != "exact_sha256"}
        for row in result["results"]:
            case, signature = row["case"], row["signature"]
            if case.startswith("scan"):
                category = "scan"
            elif case.startswith("skew"):
                category = "skew"
            else:
                category = "join"
            expected = signatures.setdefault((profile, category), gold if category == "join" else signature)
            if expected != signature:
                raise ValueError(f"Benchmark result differs for {profile}/{case}")
            if case in {"merge", "broadcast"}:
                operator = "SortMergeJoin" if case == "merge" else "BroadcastHashJoin"
                if not row["operators"][operator]:
                    raise ValueError(f"Executed plan does not contain {operator} for {profile}/{case}")
            if case == "fault" and not row["fault"]["confirmed"]:
                print("Fault was not confirmed in the Spark event log. See report for applicability.", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("pilot", "s", "full"), default="full")
    parser.add_argument("--kubeconfig", type=Path, required=True)
    parser.add_argument("--credentials", type=Path, required=True)
    parser.add_argument("--run", default=datetime.now(timezone.utc).strftime("r%y%m%d%H%M%S"))
    parser.add_argument("--out", type=Path, default=Path("data/suite"))
    parser.add_argument("--resume", action="store_true", help="Reconnect to Spark jobs from the same run")
    parser.add_argument("--repeats", type=int, choices=range(1, 11), default=3)
    parser.add_argument("--executor-gib", type=int, choices=range(1, 17), default=3)
    parser.add_argument("--driver-gib", type=int, choices=range(1, 17), default=2,
                        help="Driver heap; it only collects small results, so it can stay below executor memory")
    parser.add_argument("--heavy-executor-gib", type=int, choices=range(1, 17), default=6,
                        help="Executor heap for publishing S/M/L and for the layout/skew variants")
    parser.add_argument("--heavy-driver-gib", type=int, choices=range(1, 17), default=3)
    parser.add_argument("--retry-profile", action="append", default=[], metavar="PROFILE[=TAG]",
                        help="Rerun a profile whose publish failed into a fresh namespace and folders "
                             "(TAG defaults to retry1); use with --resume")
    parser.add_argument("--max-executors", type=int, choices=(2, 3, 4), default=4)
    parser.add_argument("--partitions", type=int, metavar="8–1024", default=64)
    parser.add_argument("--download-workers", type=int, choices=range(1, 9), default=3)
    parser.add_argument("--timeout-hours", type=float, default=6)
    source_policy = parser.add_mutually_exclusive_group()
    source_policy.add_argument("--refresh-release", action="store_true")
    source_policy.add_argument("--frozen-release", action="store_true")
    args = parser.parse_args()
    if not re.fullmatch(r"r[a-z0-9]{2,17}", args.run) or args.timeout_hours <= 0:
        parser.error("Use an r-prefixed run ID of 3–18 lowercase letters/digits and a positive timeout")
    if not 8 <= args.partitions <= 1024:
        parser.error("--partitions must be in 8–1024")
    if call(args.kubeconfig, "config", "current-context").strip() != EXPECTED_CONTEXT:
        raise ValueError(f"Required isolated cluster context: {EXPECTED_CONTEXT}")
    args.retry = {}
    for item in args.retry_profile:
        profile, _, tag = item.partition("=")
        tag = tag or "retry1"
        if profile not in ("s", "m", "l") or not re.fullmatch(r"[a-z][a-z0-9]{0,7}", tag):
            parser.error("--retry-profile takes s, m or l, optionally =TAG of 1-8 lowercase letters/digits")
        args.retry[profile] = tag
    args.memory = f"{args.executor_gib}g"
    args.driver_memory = f"{args.driver_gib}g"
    args.heavy_memory = f"{args.heavy_executor_gib}g"
    args.heavy_driver_memory = f"{args.heavy_driver_gib}g"
    args.work = args.out / args.run
    if args.resume and not args.work.is_dir():
        parser.error("--resume requires an existing run directory")
    args.work.mkdir(parents=True, exist_ok=args.resume)
    pinned = Selection.load(Path(PROFILES["pilot"]))
    upstream = None if args.frozen_release else fetch_manifest()
    args.current_manifest = upstream if upstream and (
        args.refresh_release or sha256(upstream).hexdigest() != pinned.upstream_sha256
    ) else None
    if args.current_manifest is None:
        print(f"Using the packaged selection for OpenAlex {pinned.release}", flush=True)
    else:
        write_immutable(args.work / "upstream.json", args.current_manifest)
        print("Selecting all profiles from the current OpenAlex release", flush=True)
    names = {"pilot": ["pilot"], "s": ["pilot", "s"], "full": ["pilot", "s", "m", "l"]}[args.mode]
    for filename, command in (("nodes.json", ("get", "nodes")), ("kubernetes-version.json", ("version",))):
        path = args.work / filename
        if not path.is_file():
            path.write_text(call(args.kubeconfig, *command, "-o", "json"), encoding="utf-8")
    published = {}
    samples = []
    fault_confirmed = False
    with object_store_forward(args.kubeconfig, args.work / "s3-forward.log") as endpoint:
        client = s3_client(args.credentials, endpoint)
        client.head_bucket(Bucket=BUCKET)
        # Finish and verify the small pilot before acquiring benchmark shards.
        selections = {}
        for profile, selection in stage_sources(args, names, client):
            selections[profile] = selection
            layout = profile == names[-1] and profile != "pilot"
            published[profile] = run_job(args, client, f"p{profile}", profile, "publish",
                                         selections[profile], 2, ["--layout"] if layout else [])
            verify_and_export(args, published[profile])
            if profile == "pilot":
                build_outputs(args.work, published, samples, complete=args.mode == "pilot")
                continue
            arguments = ["--cases", "merge,broadcast", "--repeats", str(args.repeats)]
            samples.append(run_job(args, client, f"b{profile}", profile, "benchmark",
                                   selections[profile], 2, arguments))
            validate_benchmarks(published, samples)
            build_outputs(args.work, published, samples, complete=False)

        if args.mode != "pilot":
            profile = names[-1]
            selection = selections[profile]
            arguments = ["--cases", "merge", "--repeats", str(args.repeats)]
            for executors in (1, args.max_executors):
                if executors == 2:
                    continue
                samples.append(run_job(args, client, f"scale{executors}", profile, "benchmark",
                                       selection, executors, arguments))
            year = published[profile]["last_complete_year"]
            cases = "skew-off,skew-on,skew-salt,scan-year,scan-bucket,join-year,join-bucket"
            samples.append(run_job(args, client, "variants", profile, "benchmark", selection, 2,
                                   ["--cases", cases, "--repeats", str(args.repeats), "--year", str(year)]))
            for attempt in range(1, 4):
                failure_trial = run_job(args, client, f"failure{attempt}", profile, "benchmark",
                                        selection, 2, ["--cases", "fault"], fault=True)
                samples.append(failure_trial)
                if failure_trial["results"][0]["fault"]["confirmed"]:
                    fault_confirmed = True
                    break
    validate_benchmarks(published, samples)
    complete = args.mode != "full" or fault_confirmed
    build_outputs(args.work, published, samples, complete=complete)
    try:
        dashboard = provision_run(args.kubeconfig, args.work, args.credentials.parent / "superset.env")
        print(f"Superset dashboard: {dashboard['open']}", flush=True)
    except Exception as error:  # the measurements above are already saved; the dashboard can be rebuilt
        print(f"Superset dashboard was not provisioned ({error}). Retry with: python -B -m "
              f"openalex_lake.superset_dashboard --run-dir {args.work}", flush=True)
    print(f"Suite evidence: {args.work.resolve()}", flush=True)
    if not complete:
        raise RuntimeError("Full requires a confirmed executor loss during the measured join. See REPORT.md.")


if __name__ == "__main__":
    main()
