"""Download the pinned Maven dependencies used by the Spark image."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha1
from http.client import IncompleteRead
from pathlib import Path
import re
from time import sleep
from urllib.error import URLError
from urllib.request import Request, urlopen


REPO = "https://repo.maven.apache.org/maven2/"
ARTIFACTS = (
    "org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar",
    "com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar",
    "org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.10.1/iceberg-spark-runtime-3.5_2.12-1.10.1.jar",
    "org/apache/iceberg/iceberg-aws-bundle/1.10.1/iceberg-aws-bundle-1.10.1.jar",
)
ROOT = Path("data/runtime/spark-jars")


def digest(path):
    checksum = sha1()
    with path.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            checksum.update(block)
    return checksum.hexdigest()


def fetch(artifact):
    url = REPO + artifact
    path = ROOT / artifact.rsplit("/", 1)[1]
    with urlopen(url + ".sha1", timeout=30) as response:
        expected = response.read().decode("ascii").strip().split()[0]
    if re.fullmatch(r"[0-9a-f]{40}", expected) is None:
        raise ValueError(f"Invalid Maven checksum for {path.name}")
    if path.exists():
        if digest(path) != expected:
            raise ValueError(f"Cached JAR checksum mismatch for {path.name}")
        return path.name

    stage = path.with_suffix(".part")
    for attempt in range(6):
        count = stage.stat().st_size if stage.exists() else 0
        if count and digest(stage) == expected:
            stage.rename(path)
            return path.name
        request = Request(url, headers={"Range": f"bytes={count}-"} if count else {})
        try:
            with urlopen(request, timeout=35) as response:
                partial = response.status == 206
                if partial and not response.headers["Content-Range"].startswith(f"bytes {count}-"):
                    raise ValueError(f"Incorrect resumed range for {path.name}")
                with stage.open("ab" if partial else "wb") as sink:
                    while block := response.read(1024 * 1024):
                        sink.write(block)
            if digest(stage) == expected:
                stage.rename(path)
                return path.name
        except (OSError, URLError, IncompleteRead):
            if attempt == 5:
                raise
        sleep(min(2**attempt, 8))
    raise ValueError(f"Download did not match the Maven checksum for {path.name}")


if __name__ == "__main__":
    ROOT.mkdir(parents=True, exist_ok=True)
    with ThreadPoolExecutor(max_workers=4) as pool:
        for filename in pool.map(fetch, ARTIFACTS):
            print(f"Verified {filename}", flush=True)
