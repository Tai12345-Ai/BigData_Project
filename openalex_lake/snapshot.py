"""Select shards from one release and verify immutable local copies."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, replace
from datetime import date
from hashlib import sha256
from http.client import IncompleteRead
import json
import os
from pathlib import Path
import re
import shutil
from threading import Lock
from time import sleep
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4


BUCKET = "https://openalex.s3.amazonaws.com/"
MANIFEST_KEY = "data/jsonl/manifest.json"
ENTITIES = ("works", "institutions", "topics")
DEFAULT_SEED = "bdsp-project-4-v1"
SHARD_KEY = re.compile(
    r"data/jsonl/(works|institutions|topics)/updated_date=(\d{4}-\d{2}-\d{2})/part_\d+\.gz"
)
HASH = re.compile(r"[0-9a-f]{64}")
CHUNK_BYTES = 1024 * 1024
# Public S3 throttles each connection (about 0.1 MB/s was measured from Vietnam), so large
# shards are fetched as independent 16 MiB ranges over several connections and resumed per range.
RANGE_BYTES = 16 * CHUNK_BYTES
RANGE_CONNECTIONS = max(1, int(os.environ.get("OPENALEX_RANGE_CONNECTIONS", "8")))
TRANSFER_ATTEMPTS = 8


@dataclass(frozen=True)
class Shard:
    key: str
    compressed_bytes: int
    records: int
    sha256: str | None = None

    def __post_init__(self):
        match = SHARD_KEY.fullmatch(self.key)
        if match is None:
            raise ValueError(f"Invalid OpenAlex object key: {self.key!r}")
        date.fromisoformat(match[2])
        for value in (self.compressed_bytes, self.records):
            if type(value) is not int or value <= 0:
                raise ValueError(f"Invalid shard size or record count: {self.key}")
        if self.sha256 is not None and HASH.fullmatch(self.sha256) is None:
            raise ValueError(f"Invalid SHA-256: {self.key}")

    @property
    def entity(self):
        return self.key.split("/")[2]

    def raw_key(self, release):
        return f"raw/{release}/{self.key.removeprefix('data/jsonl/')}"

    def raw_path(self, root, release):
        return root / self.raw_key(release)


@dataclass(frozen=True)
class Selection:
    release: str
    upstream_sha256: str
    profile: str
    seed: str
    works_budget_bytes: int | None
    shards: tuple[Shard, ...]

    def __post_init__(self):
        if date.fromisoformat(self.release).isoformat() != self.release:
            raise ValueError("Release must be in YYYY-MM-DD format")
        if HASH.fullmatch(self.upstream_sha256) is None:
            raise ValueError("Invalid upstream manifest SHA-256")
        if self.profile not in ("smoke", "benchmark"):
            raise ValueError(f"Unknown profile: {self.profile}")
        if set(shard.entity for shard in self.shards) != set(ENTITIES):
            raise ValueError("Selection must include Works, Institutions and Topics")
        if len({shard.key for shard in self.shards}) != len(self.shards):
            raise ValueError("Selection lists the same shard more than once")
        if any(shard.sha256 is None for shard in self.shards) and any(
            shard.sha256 is not None for shard in self.shards
        ):
            raise ValueError("Lock must include a SHA-256 for every shard")
        if self.profile == "smoke" and self.works_budget_bytes is not None:
            raise ValueError("Smoke selection uses the fixed shard rule")
        if self.profile == "benchmark":
            selected_bytes = sum(s.compressed_bytes for s in self.shards if s.entity == "works")
            if type(self.works_budget_bytes) is not int or selected_bytes > self.works_budget_bytes:
                raise ValueError("Selected Works exceed the declared budget")

    @property
    def locked(self):
        return all(shard.sha256 is not None for shard in self.shards)

    def totals(self):
        totals = {entity: {"shards": 0, "records": 0, "compressed_bytes": 0} for entity in ENTITIES}
        for shard in self.shards:
            row = totals[shard.entity]
            row["shards"] += 1
            row["records"] += shard.records
            row["compressed_bytes"] += shard.compressed_bytes
        return totals

    def to_bytes(self):
        doc = asdict(self)
        return json_bytes({"version": 1, "source_manifest": BUCKET + MANIFEST_KEY, **doc})

    @classmethod
    def load(cls, path):
        doc = json.loads(path.read_bytes())
        if doc.pop("version", None) != 1 or doc.pop("source_manifest", None) != BUCKET + MANIFEST_KEY:
            raise ValueError(f"Unsupported selection format: {path}")
        shards = tuple(Shard(**item) for item in doc.pop("shards"))
        return cls(shards=shards, **doc)


def json_bytes(doc):
    return (json.dumps(doc, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


def content_hash(path):
    digest = sha256()
    with path.open("rb") as source:
        while block := source.read(CHUNK_BYTES):
            digest.update(block)
    return digest.hexdigest()


def apply_retry(action, attempts=4):
    for attempt in range(attempts):
        try:
            return action()
        except HTTPError as error:
            error.close()
            if error.code not in (408, 429, 500, 502, 503, 504) or attempt == attempts - 1:
                raise
        except (URLError, TimeoutError, ConnectionError, IncompleteRead) as error:
            if attempt == attempts - 1:
                raise
        sleep(min(2**attempt, 30))


def open_object(key, headers=None, method=None):
    request = Request(BUCKET + key, headers={"User-Agent": "bdsp-openalex-project-4/1", **(headers or {})},
                      method=method)
    return urlopen(request, timeout=35)


def fetch_manifest():
    def read_manifest():
        with open_object(MANIFEST_KEY) as response:
            return response.read()

    return apply_retry(read_manifest)


def select_shards(manifest_bytes, profile, seed=DEFAULT_SEED, works_budget_bytes=None):
    manifest = json.loads(manifest_bytes)
    if manifest["format"] != "jsonl":
        raise ValueError("Expected the OpenAlex combined JSONL manifest")
    available = {}
    for entity in manifest["entities"]:
        name = entity["entity"]
        if name not in ENTITIES:
            continue
        if name in available:
            raise ValueError(f"Duplicate entity in upstream manifest: {name}")
        shards = []
        for file in entity["files"]:
            url, meta = file["url"], file["meta"]
            if not url.startswith("s3://openalex/"):
                raise ValueError(f"Unexpected S3 URL: {url}")
            shard = Shard(url.removeprefix("s3://openalex/"), meta["content_length"], meta["record_count"])
            if shard.entity != name:
                raise ValueError(f"Shard entity disagrees with manifest: {url}")
            shards.append(shard)
        if len(shards) != len({shard.key for shard in shards}):
            raise ValueError(f"Duplicate objects for {name}")
        for field, total in (("records", "record_count"), ("compressed_bytes", "content_length")):
            if sum(getattr(shard, field) for shard in shards) != entity[total]:
                raise ValueError(f"Manifest totals disagree with listed {name} objects for {total}")
        available[name] = shards

    works = available["works"]
    if profile == "smoke":
        selected_works = sorted(
            (shard for shard in works if shard.records >= 1000),
            key=lambda shard: (shard.compressed_bytes, shard.key),
        )[:4]
        if len(selected_works) != 4:
            raise ValueError("The smoke profile requires four Works shards with at least 1,000 records")
    else:
        if profile != "benchmark" or type(works_budget_bytes) is not int or works_budget_bytes <= 0:
            raise ValueError("Benchmark selection requires a positive Works byte budget")
        selected_works = []
        used = 0
        for shard in sorted(works, key=lambda s: (sha256(f"{seed}\n{BUCKET}{s.key}".encode()).hexdigest(), s.key)):
            if used + shard.compressed_bytes > works_budget_bytes:
                break
            selected_works.append(shard)
            used += shard.compressed_bytes
        if not selected_works:
            raise ValueError("Works budget is below the first shard size in the seeded order")

    dimensions = [shard for entity in ENTITIES[1:] for shard in sorted(available[entity], key=lambda s: s.key)]
    return Selection(
        manifest["date"], sha256(manifest_bytes).hexdigest(), profile, seed, works_budget_bytes,
        tuple(selected_works + dimensions),
    )


def publish_file(staged, target, digest):
    """Publish a file in its final directory without replacing a different copy."""
    try:
        os.link(staged, target)
    except FileExistsError:
        if target.stat().st_size != staged.stat().st_size or content_hash(target) != digest:
            raise ValueError(f"Existing file has different contents: {target}") from None


def write_immutable(path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.with_name(f"{path.name}.partial-{uuid4().hex}")
    try:
        staged.write_bytes(data)
        publish_file(staged, path, sha256(data).hexdigest())
    finally:
        staged.unlink(missing_ok=True)


def validate_local(shard, path):
    if path.stat().st_size != shard.compressed_bytes or content_hash(path) != shard.sha256:
        raise ValueError(f"Local size or SHA-256 disagrees with lock: {path}")


def copy_stream(source, sink, expected, key, digest=None):
    size = 0
    while block := source.read(CHUNK_BYTES):
        size += len(block)
        if size > expected:
            raise ValueError(f"Object exceeds size specified by manifest: {key}")
        if digest is not None:
            digest.update(block)
        sink.write(block)
    if size != expected:
        raise IncompleteRead(b"", expected - size)


def object_etag(shard):
    def head():
        with open_object(shard.key, method="HEAD") as response:
            length = int(response.headers.get("Content-Length", -1))
            etag = response.headers.get("ETag")
        if length != shard.compressed_bytes or not etag:
            raise ValueError(f"Remote object size or ETag disagrees with manifest: {shard.key}")
        return etag

    return apply_retry(head, TRANSFER_ATTEMPTS)


def fetch_ranges(shard, path, connections):
    """Download fixed ranges into a resumable parts folder. Return the folder and its part sizes."""
    parts = path.with_name(f"{path.name}.parts")
    parts.mkdir(exist_ok=True)
    etag = object_etag(shard)
    marker = parts / "etag"
    if marker.is_file() and marker.read_text(encoding="ascii") != etag:
        shutil.rmtree(parts)
        parts.mkdir()
    marker.write_text(etag, encoding="ascii")
    total = shard.compressed_bytes
    ranges = [(index, start, min(start + RANGE_BYTES, total) - 1)
              for index, start in enumerate(range(0, total, RANGE_BYTES))]
    progress = Lock()
    done = [0]

    def fetch(item):
        index, start, end = item
        part, expected = parts / f"{index:05d}", end - start + 1
        if not (part.is_file() and part.stat().st_size == expected):
            staged = parts / f"{index:05d}.tmp-{uuid4().hex}"

            def transfer():
                headers = {"Range": f"bytes={start}-{end}", "If-Match": etag}
                with open_object(shard.key, headers) as source, staged.open("wb") as sink:
                    if source.status != 206 or source.headers.get("Content-Range") != f"bytes {start}-{end}/{total}":
                        raise ValueError(f"Server ignored the byte range for {shard.key}")
                    copy_stream(source, sink, expected, shard.key)

            try:
                apply_retry(transfer, TRANSFER_ATTEMPTS)
                os.replace(staged, part)
            finally:
                staged.unlink(missing_ok=True)
        with progress:
            done[0] += 1
            if done[0] % 8 == 0 or done[0] == len(ranges):
                print(f"  {shard.key}: {done[0]}/{len(ranges)} ranges", flush=True)

    with ThreadPoolExecutor(max_workers=connections) as pool:
        for _ in pool.map(fetch, ranges):
            pass
    return parts, len(ranges)


def download_shard(shard, root, release, connections=None):
    path = shard.raw_path(root, release)
    if path.is_file():
        # A file at the final path is only ever published after a complete, size-checked transfer.
        if shard.sha256 is not None:
            validate_local(shard, path)
            return shard
        if path.stat().st_size == shard.compressed_bytes:
            return replace(shard, sha256=content_hash(path))

    path.parent.mkdir(parents=True, exist_ok=True)
    staged = path.with_name(f"{path.name}.partial-{uuid4().hex}")
    parts = None
    try:
        if shard.compressed_bytes <= RANGE_BYTES:
            def transfer():
                fresh = sha256()  # every retry restarts the small object from byte 0
                with open_object(shard.key) as source, staged.open("wb") as sink:
                    copy_stream(source, sink, shard.compressed_bytes, shard.key, fresh)
                return fresh

            digest = apply_retry(transfer, TRANSFER_ATTEMPTS)
        else:
            digest = sha256()
            parts, count = fetch_ranges(shard, path, connections or RANGE_CONNECTIONS)
            with staged.open("wb") as sink:
                for index in range(count):
                    with (parts / f"{index:05d}").open("rb") as source:
                        while block := source.read(CHUNK_BYTES):
                            digest.update(block)
                            sink.write(block)
            if staged.stat().st_size != shard.compressed_bytes:
                raise ValueError(f"Assembled ranges have the wrong size: {shard.key}")
        digest = digest.hexdigest()
        if shard.sha256 is not None and digest != shard.sha256:
            if parts is not None:
                shutil.rmtree(parts, ignore_errors=True)
            raise ValueError(f"Remote SHA-256 disagrees with lock: {shard.key}")
        publish_file(staged, path, digest)
        if parts is not None:
            shutil.rmtree(parts, ignore_errors=True)
        return replace(shard, sha256=digest)
    finally:
        staged.unlink(missing_ok=True)


def download_selection(selection, root: Path, workers):
    def verify_manifest():
        if sha256(fetch_manifest()).hexdigest() != selection.upstream_sha256:
            raise ValueError("Upstream manifest has changed. Use an existing content lock or select the new release.")

    if not selection.locked:
        verify_manifest()

    def fetch(shard):
        return download_shard(shard, root, selection.release)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        locked_shards = tuple(pool.map(fetch, selection.shards))
    if not selection.locked:
        verify_manifest()
    return replace(selection, shards=locked_shards)
