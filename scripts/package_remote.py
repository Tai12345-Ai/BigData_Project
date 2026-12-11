"""Build and verify the explicitly allowlisted remote-run ZIP.

The ZIP carries the code, manifests, evidence and the whole _reference folder (course brief and
lecture material) as context for whoever runs it. Raw data, credentials and images are never included.
"""

import argparse
from hashlib import sha256
from pathlib import Path, PurePosixPath
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo


ROOT = Path(__file__).resolve().parents[1]
DEFAULT = ROOT / "dist" / "ScientificKnowledgeLake-remote.zip"
CHECKSUMS = "SHA256SUMS.txt"
TEXT = {".html", ".md", ".ps1", ".py", ".sh", ".sql", ".txt", ".yaml", ".Dockerfile"}
FILES = (
    ".dockerignore", ".gitignore", "README.md",
    "infra/spark.Dockerfile", "infra/superset.Dockerfile",
    "data/openalex/upstream/2026-10-14.json",
)
# Reference material may be large (lecture PDFs, lab archive); only this folder is exempt from the size cap.
REFERENCE = "_reference"
# Large enough for the offline dashboard of the Full run (~3.2 MB); raw shards and event logs stay out.
MAX_BYTES = 4_000_000
GROUPS = {
    "docs": ("*.md", "*.html", "*.png"),
    "infra/kubernetes": ("*.yaml",),
    "openalex_lake": ("*.py",),
    "scripts": ("*.py", "*.ps1"),
    "sql": ("*.sql",),
    "sql/analytics": ("*.sql",),
    "manifests": ("works-20-gb.json", "works-40-gb.json"),
    "evidence/w1": ("openalex_smoke.lock.json", "openalex_smoke.profile.json"),
    "evidence/day1": (
        "openalex_s.lock.json", "kubernetes-pilot.join.executed.txt", "kubernetes-pilot.metrics.json",
        "spark-kubernetes.join.tasks.json", "spark-local.join.executed.txt",
        "spark-local.join.tasks.json", "spark-local.metrics.json", "trino-analytics.json",
    ),
    "evidence/s": ("*.md", "*.csv", "*.json", "*.png"),
    "evidence/s/trino-s": ("*.csv", "*.json"),
    "evidence/s/plans": ("*.txt", "*.json"),
    "evidence/s/skew-check": ("*.md", "*.txt", "*.json"),
    "evidence/full": ("**/*.md", "**/*.csv", "**/*.json", "**/*.txt", "**/*.html", "**/*.log", "**/*.patch"),
    "tests": ("test_*.py",),
    "report": ("*.docx", "*.pdf"),
    "report/src": ("*.py", "*.sh", "Dockerfile"),
    "report/src/diagrams": ("*.tex",),
    "report/src/guide": ("*.tex",),
    "report/src/slides": ("*.tex",),
}


def sources():
    paths = {ROOT / name for name in FILES}
    for folder, patterns in GROUPS.items():
        for pattern in patterns:
            matched = set((ROOT / folder).glob(pattern))
            if not matched:
                raise FileNotFoundError(f"Archive input missing: {folder}/{pattern}")
            paths.update(matched)
    reference = ROOT / REFERENCE
    if not reference.is_dir():
        raise FileNotFoundError(f"Archive input missing: {REFERENCE}/")
    references = {path for path in reference.rglob("*") if path.is_file()}
    for path in sorted(paths | references):
        too_large = path not in references and path.stat().st_size > MAX_BYTES
        if not path.is_file() or path.resolve() != path or too_large:
            raise ValueError(f"Unexpected archive input: {path}")
        yield path.relative_to(ROOT).as_posix(), path


def insert(archive, name, data):
    item = ZipInfo(name, date_time=(2026, 1, 1, 0, 0, 0))
    item.compress_type = ZIP_DEFLATED
    item.external_attr = ((0o100755 if name.endswith(".sh") else 0o100644) << 16)
    archive.writestr(item, data)


def verify(path):
    with ZipFile(path) as archive:
        names = archive.namelist()
        if len(names) != len(set(names)) or names.count(CHECKSUMS) != 1:
            raise ValueError("ZIP has duplicate file names or a missing checksum manifest")
        for name in names:
            entry = PurePosixPath(name)
            if name != entry.as_posix() or entry.is_absolute() or any(
                part in {".", ".."} or ":" in part or "\\" in part for part in entry.parts
            ):
                raise ValueError(f"Unsafe archive path: {name}")
        expected = {}
        for line in archive.read(CHECKSUMS).decode("utf-8").splitlines():
            digest, name = line.split("  ", 1)
            if name in expected or len(digest) != 64:
                raise ValueError(f"Invalid checksum manifest row: {name}")
            expected[name] = digest
        if set(expected) != set(names) - {CHECKSUMS}:
            raise ValueError("ZIP files differ from the checksum manifest")
        for name, digest in expected.items():
            if sha256(archive.read(name)).hexdigest() != digest:
                raise ValueError(f"Checksum mismatch: {name}")
    print(f"Verified {len(expected)} payload files in {path.name}")


def build(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(path, "x", compression=ZIP_DEFLATED) as archive:
        hashes = []
        for name, file in sources():
            data = file.read_bytes()
            if file.suffix in TEXT or name.startswith("."):
                data = data.replace(b"\r\n", b"\n")
            insert(archive, name, data)
            hashes.append(f"{sha256(data).hexdigest()}  {name}\n")
        insert(archive, CHECKSUMS, "".join(hashes).encode("utf-8"))
    verify(path)
    digest = sha256(path.read_bytes()).hexdigest()
    path.with_suffix(".zip.sha256").write_text(f"{digest}  {path.name}\n", encoding="ascii")
    print(f"{path} ({path.stat().st_size:,} bytes) SHA-256 {digest}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DEFAULT)
    parser.add_argument("--verify", type=Path)
    options = parser.parse_args()
    if options.verify:
        verify(options.verify)
    else:
        build(options.output)


if __name__ == "__main__":
    main()
