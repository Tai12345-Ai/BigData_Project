"""Provenance only: the one-off script that produced evidence/s on 2026-12-02 (1 GiB executors).

It ran against the suite code of that day. Current runs use scripts/run-full.ps1 -Mode S or Full.
"""
import json
from pathlib import Path
from shutil import copytree
from types import SimpleNamespace
import sys

from openalex_lake.kubernetes_pilot import object_store_forward
from openalex_lake.snapshot import Selection
from openalex_lake.suite import run_job, s3_client, validate_benchmarks
from openalex_lake.suite_output import build_outputs


run = "rfull261202114508"
root = Path("data/suite") / run
work = root / "s-evaluation"
runtime = Path("data/runtime")
args = SimpleNamespace(run=run, work=work, kubeconfig=runtime / "openalex-lake.kubeconfig",
                       memory="1g", partitions=256, timeout_hours=6, resume=True)
work.mkdir(exist_ok=True)
copytree(root / "trino-s", work / "trino-s", dirs_exist_ok=True)
existing = json.loads((root / "results.json").read_bytes())
publication = existing["publications"]["s"]
published = {"s": publication}
samples = existing["benchmarks"]
manifest = Selection.load(root / "s.lock.json")
year = str(publication["last_complete_year"])
layout_options = ["--year", year, "--layout-suffix", "_clustered"]
max_executors = int(sys.argv[1]) if len(sys.argv) > 1 else 3

with object_store_forward(args.kubeconfig, work / "s3-forward.log") as endpoint:
    client = s3_client(runtime / "lake-s3.env", endpoint)
    layout_metrics = run_job(args, client, "slayoutclustered", "s", "layout", manifest, 2, layout_options)
    publication.update({name: layout_metrics[name] for name in ("layout", "skew_keys")})
    scale_case = ["--cases", "merge", "--repeats", "3"]
    samples.append(run_job(args, client, "sscale1", "s", "benchmark", manifest, 1, scale_case))
    validate_benchmarks(published, samples)
    build_outputs(work, published, samples, complete=False)
    cases = "skew-off,skew-on,scan-year,scan-bucket,join-year,join-bucket"
    samples.append(run_job(args, client, "svariantsstable", "s", "benchmark", manifest, 2,
                           ["--cases", cases, "--repeats", "3", *layout_options]))
    validate_benchmarks(published, samples)
    build_outputs(work, published, samples, complete=False)
    confirmed = False
    for attempt in range(1, 4):
        trial = run_job(args, client, f"sfailure{attempt}", "s", "benchmark", manifest, 2,
                        ["--cases", "fault"], fault=True)
        samples.append(trial)
        if trial["results"][0]["fault"]["confirmed"]:
            confirmed = True
            break
    validate_benchmarks(published, samples)
    build_outputs(work, published, samples, complete=False)
    if max_executors > 2:
        samples.append(run_job(args, client, f"sscale{max_executors}", "s", "benchmark", manifest,
                               max_executors, scale_case))

validate_benchmarks(published, samples)
build_outputs(work, published, samples, complete=False)
print(f"S evidence: {work.resolve()}; executor loss confirmed: {confirmed}", flush=True)
