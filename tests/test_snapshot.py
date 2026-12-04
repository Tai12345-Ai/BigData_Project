from hashlib import sha256
from io import BytesIO
import json

import pytest

from openalex_lake import snapshot


class FakeResponse(BytesIO):
    def __init__(self, data, status, headers):
        super().__init__(data)
        self.status, self.headers = status, headers


def fake_bucket(monkeypatch, body, honour_range=True):
    requested = []

    def fake_open(key, headers=None, method=None):
        headers = headers or {}
        if method == "HEAD":
            return FakeResponse(b"", 200, {"Content-Length": str(len(body)), "ETag": '"v1"'})
        if "Range" not in headers or not honour_range:
            return FakeResponse(body, 200, {})
        assert headers["If-Match"] == '"v1"'
        start, end = map(int, headers["Range"].removeprefix("bytes=").split("-"))
        requested.append(start)
        return FakeResponse(body[start:end + 1], 206, {"Content-Range": f"bytes {start}-{end}/{len(body)}"})

    monkeypatch.setattr(snapshot, "open_object", fake_open)
    monkeypatch.setattr(snapshot, "RANGE_BYTES", 10)
    return requested


SHARD_KEY = "data/jsonl/works/updated_date=2026-09-21/part_0006.gz"


def test_large_shard_is_fetched_by_ranges_and_assembled(monkeypatch, tmp_path):
    body = bytes(range(35))
    requested = fake_bucket(monkeypatch, body)
    shard = snapshot.Shard(SHARD_KEY, len(body), 10)
    locked = snapshot.download_shard(shard, tmp_path, "2026-10-14", connections=2)
    path = shard.raw_path(tmp_path, "2026-10-14")
    assert path.read_bytes() == body and locked.sha256 == sha256(body).hexdigest()
    assert sorted(requested) == [0, 10, 20, 30]
    assert not path.with_name(path.name + ".parts").exists()


def test_range_download_resumes_completed_parts(monkeypatch, tmp_path):
    body = bytes(range(35))
    requested = fake_bucket(monkeypatch, body)
    shard = snapshot.Shard(SHARD_KEY, len(body), 10, sha256(body).hexdigest())
    parts = shard.raw_path(tmp_path, "2026-10-14").with_name("part_0006.gz.parts")
    parts.mkdir(parents=True)
    (parts / "etag").write_text('"v1"', encoding="ascii")
    (parts / "00000").write_bytes(body[:10])
    (parts / "00002").write_bytes(body[20:30])
    snapshot.download_shard(shard, tmp_path, "2026-10-14", connections=1)
    assert sorted(requested) == [10, 30]


def test_range_download_rejects_server_ignoring_range(monkeypatch, tmp_path):
    body = bytes(range(35))
    fake_bucket(monkeypatch, body, honour_range=False)
    with pytest.raises(ValueError, match="ignored the byte range"):
        snapshot.download_shard(snapshot.Shard(SHARD_KEY, len(body), 10), tmp_path, "2026-10-14")


def synthetic_manifest():
    entities = []
    for entity, sizes in (("works", (105, 206, 306, 409, 501)), ("institutions", (300,)), ("topics", (25,))):
        files = [
            {
                "url": f"s3://openalex/data/jsonl/{entity}/updated_date=2026-10-12/part_{part:04d}.gz",
                "meta": {"content_length": size, "record_count": 1200},
            }
            for part, size in enumerate(sizes)
        ]
        entities.append({"entity": entity, "files": files, "content_length": sum(sizes), "record_count": len(files) * 1200})
    return {"date": "2026-10-14", "format": "jsonl", "entities": entities}


def test_data_scale_uses_nested_works_prefix_and_fixed_dimensions():
    manifest = json.dumps(synthetic_manifest()).encode()
    small = snapshot.select_shards(manifest, "benchmark", works_budget_bytes=600)
    large = snapshot.select_shards(manifest, "benchmark", works_budget_bytes=1300)
    small_works = [shard for shard in small.shards if shard.entity == "works"]
    large_works = [shard for shard in large.shards if shard.entity == "works"]
    assert small_works == large_works[:len(small_works)]
    assert len(small_works) < len(large_works)
    assert small.shards[len(small_works):] == large.shards[len(large_works):]
    assert small.totals()["works"]["compressed_bytes"] <= 600
    assert large.totals()["works"]["compressed_bytes"] <= 1300
    assert small.to_bytes() == snapshot.select_shards(manifest, "benchmark", works_budget_bytes=600).to_bytes()


def test_smoke_rule_selects_smallest_eligible_shards():
    manifest = synthetic_manifest()
    manifest["entities"][0]["files"][0]["meta"]["record_count"] = 999
    manifest["entities"][0]["record_count"] -= 201
    selected = snapshot.select_shards(json.dumps(manifest).encode(), "smoke")
    assert [s.compressed_bytes for s in selected.shards if s.entity == "works"] == [206, 306, 409, 501]


def test_manifest_totals_and_entity_paths_are_validated():
    manifest = synthetic_manifest()
    manifest["entities"][0]["content_length"] -= 1
    with pytest.raises(ValueError, match="Manifest totals disagree"):
        snapshot.select_shards(json.dumps(manifest).encode(), "smoke")
    with pytest.raises(ValueError, match="Invalid OpenAlex object key"):
        snapshot.Shard("data/jsonl/works/updated_date=2026-10-12/../part_0000.gz", 100, 1)


def test_changed_manifest_blocks_unlocked_download(monkeypatch):
    manifest = json.dumps(synthetic_manifest()).encode()
    selection = snapshot.select_shards(manifest, "smoke")
    monkeypatch.setattr(snapshot, "fetch_manifest", lambda: manifest + b"\n")

    def fail_if_called(*args):
        pytest.fail("shards were requested from an unverified release")

    monkeypatch.setattr(snapshot, "download_shard", fail_if_called)
    with pytest.raises(ValueError, match="Upstream manifest has changed"):
        snapshot.download_selection(selection, root=None, workers=1)
