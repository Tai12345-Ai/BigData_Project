"""Upload the locked pilot and verify it through the Kubernetes Trino service."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import re
import socket
import subprocess
import threading
from time import monotonic, sleep

from openalex_lake.snapshot import CHUNK_BYTES, Selection, json_bytes, validate_local


BUCKET = "lakehouse"
EXPECTED = "36cf187f1ae440a54198d146fc3237282bc48a6f514cf3d9a1d56ab75239982d"
MULTIPART_BYTES = 16 * CHUNK_BYTES


def kube(kubeconfig, *args):
    return ["kubectl", "--kubeconfig", str(kubeconfig), "-n", "openalex-lake", *args]


@contextmanager
def object_store_forward(kubeconfig, log_path, resource="svc/object-store", port=9000):
    """Keep a kubectl port-forward on one fixed local port, restarting it if kubectl exits.

    Multi-GB Bronze uploads outlive a single port-forward when the API server is busy, so the
    endpoint must survive a reconnect. Callers retry the request that was in flight.
    """
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        local = probe.getsockname()[1]
    command = kube(kubeconfig, "port-forward", resource, f"{local}:{port}", "--address=127.0.0.1")
    stop = threading.Event()
    with log_path.open("ab") as log:
        state = {"proc": subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)}

        def supervise():
            while not stop.wait(2):
                if state["proc"].poll() is not None and not stop.is_set():
                    log.write(f"port-forward exited with {state['proc'].returncode}; restarting\n".encode())
                    log.flush()
                    state["proc"] = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)

        def reachable():
            try:
                with socket.create_connection(("127.0.0.1", local), timeout=1):
                    return True
            except OSError:
                return False

        watcher = threading.Thread(target=supervise, daemon=True)
        try:
            deadline = monotonic() + 30
            while monotonic() < deadline and state["proc"].poll() is None:
                if reachable():
                    watcher.start()
                    yield f"http://127.0.0.1:{local}"
                    return
                sleep(0.25)
            raise RuntimeError(f"Port-forward for {resource} did not start. See {log_path}")
        finally:
            stop.set()
            if watcher.is_alive():
                watcher.join(timeout=5)
            proc = state["proc"]
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)


def upload_parts(client, object_ref, source, length, metadata):
    from botocore.exceptions import BotoCoreError, ClientError

    upload = client.create_multipart_upload(**object_ref, Metadata=metadata)
    upload_ref = {**object_ref, "UploadId": upload["UploadId"]}
    parts = []
    try:
        for number, offset in enumerate(range(0, length, MULTIPART_BYTES), 1):
            size = min(MULTIPART_BYTES, length - offset)
            block = source.read(size)
            if len(block) != size:
                raise ValueError(f"Incomplete upload source: {object_ref['Key']}")
            result = client.upload_part(**upload_ref, PartNumber=number, Body=block)
            parts.append({"PartNumber": number, "ETag": result["ETag"]})
        client.complete_multipart_upload(**upload_ref, IfNoneMatch="*", MultipartUpload={"Parts": parts})
    except BaseException:
        try:
            client.abort_multipart_upload(**upload_ref)
        except (BotoCoreError, ClientError):
            pass
        raise


def store_and_verify(client, key, source, length, expected_sha256):
    from botocore.exceptions import ClientError

    object_ref = {"Bucket": BUCKET, "Key": key}
    try:
        stored = client.get_object(**object_ref)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        try:
            metadata = {"sha256": expected_sha256}
            if length > MULTIPART_BYTES:
                upload_parts(client, object_ref, source, length, metadata)
            else:
                client.put_object(**object_ref, Body=source, ContentLength=length,
                                  IfNoneMatch="*", Metadata=metadata)
        except ClientError as conflict:
            if conflict.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
                raise
        stored = client.get_object(**object_ref)
    with stored["Body"] as body:
        digest = sha256()
        while block := body.read(CHUNK_BYTES):
            digest.update(block)
    if stored["ContentLength"] != length or digest.hexdigest() != expected_sha256:
        raise ValueError(f"Bronze object does not match its content lock: {key}")


def upload_pilot(options):
    import boto3
    from botocore.config import Config

    selection = Selection.load(options.plan)
    if not selection.locked:
        raise ValueError("A checksum lock is required for Bronze upload")
    settings = dict(line.split("=", 1) for line in options.credentials.read_text(encoding="utf-8").splitlines())
    with object_store_forward(options.kubeconfig, options.credentials.parent / "s3-port-forward.log") as endpoint:
        client = boto3.client(
            "s3", endpoint_url=endpoint, region_name="us-east-1",
            aws_access_key_id=settings["AWS_ACCESS_KEY_ID"],
            aws_secret_access_key=settings["AWS_SECRET_ACCESS_KEY"],
            config=Config(
                s3={"addressing_style": "path"}, connect_timeout=5, read_timeout=45,
                request_checksum_calculation="when_required",
            ),
        )
        client.head_bucket(Bucket=BUCKET)

        def upload(shard):
            path = shard.raw_path(options.root, selection.release)
            validate_local(shard, path)
            with path.open("rb") as data:
                store_and_verify(
                    client, shard.raw_key(selection.release), data, shard.compressed_bytes, shard.sha256
                )

        with ThreadPoolExecutor(max_workers=6) as pool:
            for _ in pool.map(upload, selection.shards):
                pass
        lock = selection.to_bytes()
        lock_digest = sha256(lock).hexdigest()
        store_and_verify(client, f"manifests/{lock_digest}.json", BytesIO(lock), len(lock), lock_digest)
        store_and_verify(client, "spark-events/.keep", BytesIO(), 0, sha256(b"").hexdigest())
    print(f"Bronze verified by read-back SHA-256 for {len(selection.shards)} objects")


def verify_pilot(options):
    run = options.run
    if not re.fullmatch(r"[a-z][a-z0-9]{0,31}", run):
        raise ValueError("Invalid pilot run identifier")

    def call(*args, query=None):
        return subprocess.run(
            kube(options.kubeconfig, *args), input=query, capture_output=True, text=True,
            encoding="utf-8", check=False, timeout=120,
        )

    def trino(sql):
        response = call(
            "exec", "-i", "deployment/trino", "--", "trino", "--server", "http://127.0.0.1:8080",
            "--output-format", "TSV", "--file", "/dev/stdin", query=sql + ";\n",
        )
        if response.returncode:
            raise RuntimeError(response.stderr.strip() or "Trino query failed")
        return response.stdout.strip()

    driver = f"openalex-{run}-driver"
    driver_logs = call("logs", f"pod/{driver}")
    driver_logs.check_returncode()
    options.output.mkdir(parents=True, exist_ok=True)
    (options.output / "spark-driver.log").write_text(driver_logs.stdout, encoding="utf-8")
    marker = "OPENALEX_METRICS="
    matches = [line.removeprefix(marker) for line in driver_logs.stdout.splitlines() if line.startswith(marker)]
    if len(matches) != 1:
        raise RuntimeError("Spark driver did not publish one metrics record")
    spark = json.loads(matches[0])
    if spark["join"]["output_sha256"] != EXPECTED:
        raise ValueError("Spark Gold hash is different from the pilot reference")
    plan = driver_logs.stdout.split("OPENALEX_EXECUTED_PLAN\n", 1)[1].split("OPENALEX_END_PLAN\n", 1)[0]
    (options.output / "join.executed.txt").write_text(plan, encoding="utf-8")

    table = f"lake.pilot_{run}.gold_topic_country"
    result = trino(f"SELECT publication_year, topic_id, country_code, publication_count FROM {table}")
    rows = sorted(
        (int(year), topic, country, int(count))
        for year, topic, country, count in (line.split("\t") for line in result.splitlines())
    )
    trino_digest = sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()
    snapshot = int(trino(
        f'SELECT snapshot_id FROM lake.pilot_{run}."gold_topic_country$snapshots" ORDER BY committed_at DESC LIMIT 1'
    ))
    if trino_digest != EXPECTED or snapshot != spark["iceberg_snapshot_ids"]["gold_topic_country"]:
        raise ValueError("Trino did not read the same Gold output and Iceberg snapshot as Spark")
    driver_status = call("get", "pod", driver, "-o", "json")
    driver_status.check_returncode()
    selector = json.loads(driver_status.stdout)["metadata"]["labels"]["spark-app-selector"]
    executor_status = call("get", "pods", "-l", f"spark-app-selector={selector},spark-role=executor", "-o", "json")
    executor_status.check_returncode()
    nodes = subprocess.run(
        ["kubectl", "--kubeconfig", str(options.kubeconfig), "get", "nodes", "-o", "json"],
        capture_output=True, check=True, text=True, encoding="utf-8", timeout=20,
    )
    metrics = {
        "spark": spark,
        "trino": {"version": trino("SELECT version()"), "snapshot_id": snapshot,
                  "groups": len(rows), "work_country_counts": sum(row[-1] for row in rows),
                  "output_sha256": trino_digest},
        "kubernetes_nodes": [
            {"name": node["metadata"]["name"], "kubelet_version": node["status"]["nodeInfo"]["kubeletVersion"]}
            for node in json.loads(nodes.stdout)["items"]
        ],
        "executor_pods": [
            {"name": pod["metadata"]["name"], "node": pod["spec"].get("nodeName"),
             "phase": pod["status"]["phase"]}
            for pod in json.loads(executor_status.stdout)["items"]
        ],
    }
    (options.output / "metrics.json").write_bytes(json_bytes(metrics))
    print(json_bytes(metrics).decode().rstrip())


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--kubeconfig", type=Path, required=True)
    steps = cli.add_subparsers(dest="step", required=True)
    upload = steps.add_parser("upload")
    upload.add_argument("--plan", type=Path, required=True)
    upload.add_argument("--root", type=Path, default=Path("data/openalex"))
    upload.add_argument("--credentials", type=Path, required=True)
    verify = steps.add_parser("verify")
    verify.add_argument("--run", required=True)
    verify.add_argument("--output", type=Path, required=True)
    options = cli.parse_args()
    if options.step == "upload":
        upload_pilot(options)
    else:
        verify_pilot(options)


if __name__ == "__main__":
    main()
