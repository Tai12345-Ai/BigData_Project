"""Helpers for the kind cluster: kubectl commands, a self-healing port-forward and verified Bronze writes."""

from contextlib import contextmanager
from hashlib import sha256
import socket
import subprocess
import threading
from time import monotonic, sleep

from openalex_lake.snapshot import CHUNK_BYTES


BUCKET = "lakehouse"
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

