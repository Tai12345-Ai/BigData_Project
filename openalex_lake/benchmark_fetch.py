"""Fetch the remaining benchmark Works shards and save a portable checksum lock."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from hashlib import sha256
from pathlib import Path

from openalex_lake.snapshot import BUCKET, Selection, download_shard, fetch_manifest, write_immutable


def missing_shards(selection, base):
    if not base.locked or (base.release, base.upstream_sha256) != (selection.release, selection.upstream_sha256):
        raise ValueError("The S lock and benchmark plan must use the same OpenAlex release")
    known = {shard.key: shard for shard in base.shards}
    planned = {shard.key: shard for shard in selection.shards}
    if any(replace(shard, sha256=None) != planned.get(shard.key) for shard in base.shards):
        raise ValueError("The benchmark selection must include every S shard")
    return known, [shard for shard in selection.shards if shard.key not in known]


def fetch_benchmark(selection, base, root, workers):
    known, remaining = missing_shards(selection, base)

    def verify_release():
        if sha256(fetch_manifest()).hexdigest() != selection.upstream_sha256:
            raise ValueError("The public OpenAlex manifest no longer matches the pinned release")

    verify_release()
    checksums = root / "plans" / "download-checksums" / selection.upstream_sha256

    def fetch(shard):
        checkpoint = checksums / f"{sha256(shard.key.encode()).hexdigest()}.sha256"
        if checkpoint.is_file():
            shard = replace(shard, sha256=checkpoint.read_text(encoding="ascii").strip())
        if not shard.sha256 or not shard.raw_path(root, selection.release).is_file():
            print(f"Downloading {shard.key} ({shard.compressed_bytes / 10**6:.1f} MB)", flush=True)
        locked = download_shard(shard, root, selection.release)
        write_immutable(checkpoint, (locked.sha256 + "\n").encode("ascii"))
        return locked

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for number, shard in enumerate(pool.map(fetch, remaining), 1):
            known[shard.key] = shard
            print(f"{number}/{len(remaining)} verified: {shard.key}", flush=True)
    verify_release()
    return replace(selection, shards=tuple(known[shard.key] for shard in selection.shards))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size", type=int, choices=(20, 40), default=40)
    parser.add_argument("--root", type=Path, default=Path("data/openalex"))
    parser.add_argument("--workers", type=int, choices=range(1, 9), default=4)
    parser.add_argument("--list-only", action="store_true")
    options = parser.parse_args()
    selection = Selection.load(Path(f"manifests/works-{options.size}-gb.json"))
    base = Selection.load(Path("evidence/day1/openalex_s.lock.json"))
    _, remaining = missing_shards(selection, base)
    size = sum(shard.compressed_bytes for shard in remaining)
    print(f"{len(remaining)} additional shards, {size / 10**9:.2f} GB, release {selection.release}", flush=True)
    if options.list_only:
        for shard in remaining:
            print(BUCKET + shard.key)
        return
    locked = fetch_benchmark(selection, base, options.root, options.workers)
    lock = options.root / "plans" / f"works-{options.size}-gb.lock.json"
    write_immutable(lock, locked.to_bytes())
    print(f"Checksum lock: {lock}", flush=True)


if __name__ == "__main__":
    main()
