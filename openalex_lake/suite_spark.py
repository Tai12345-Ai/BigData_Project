"""Spark driver for immutable publication and controlled benchmark applications."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import random
import re
from time import perf_counter

from pyspark.sql import SparkSession, functions as F

from openalex_lake.snapshot import Selection
from openalex_lake.spark_pipeline import load_inputs, make_silver, publish_tables, quality_report


ROOT = Path("/opt/openalex-payload")
SALT_BUCKETS = 16
ANALYTICS = (
    "topic_year", "institution_year", "country_year", "citation_bins", "country_collaboration", "emerging_topics",
)


def join_sql(works="works", strategy="merge"):
    query = (ROOT / "topic_country_join.sql").read_text(encoding="utf-8")
    hint = {
        "merge": "MERGE(w, wi, i, t)",
        "broadcast": "BROADCAST(i, t) MERGE(w, wi)",
    }[strategy]
    return query.replace("SELECT", f"SELECT /*+ {hint} */", 1).replace("FROM works AS", f"FROM {works} AS")


def fingerprint(frame, measure):
    return frame.agg(
        F.count("*").alias("rows"),
        F.coalesce(F.sum(F.col(measure).cast("decimal(38,0)")), F.lit(0)).alias("total"),
        F.coalesce(
            F.sum(F.xxhash64(*frame.columns).cast("decimal(38,0)")), F.lit(0)
        ).alias("hash_sum"),
    )


def publish(spark, args):
    selection = Selection.load(ROOT / "selection.json")
    if not selection.locked:
        raise ValueError("Bronze selection requires a checksum lock")
    silver = make_silver(load_inputs(spark, selection, "s3a://lakehouse"))
    snapshots = publish_tables(spark, silver, None, args.namespace)
    spark.catalog.clearCache()
    silver = {name: spark.table(f"{args.namespace}.{name}") for name in silver}
    quality = quality_report(silver, selection)

    gold = {"gold_topic_country": spark.sql(join_sql())}
    year = int(selection.release[:4]) - 1
    for name in ANALYTICS:
        query = (ROOT / f"{name}.sql").read_text(encoding="utf-8")
        gold[f"gold_{name}"] = spark.sql(query.replace("@LAST_COMPLETE_YEAR@", str(year)))
    snapshots.update(publish_tables(spark, gold, None, args.namespace))
    signature = fingerprint(spark.table("gold_topic_country"), "publication_count").first().asDict()
    if selection.profile == "smoke":
        rows = sorted(tuple(row) for row in spark.table("gold_topic_country").collect())
        signature["exact_sha256"] = sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest()

    variants = (prepare_layouts(spark, args.namespace, year, args.layout_suffix)
                if args.layout else {"layout": {}, "skew_keys": []})
    return {
        "quality": quality, "snapshots": snapshots, "gold": signature, **variants,
        "release": selection.release, "selection_sha256": sha256(selection.to_bytes()).hexdigest(),
        "bronze": selection.totals(), "last_complete_year": year,
    }


def prepare_layouts(spark, namespace, year, suffix=""):
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
    skew_keys = [row.asDict() for row in spark.sql("""
        SELECT institution_id, COUNT(*) AS works
        FROM work_institutions
        GROUP BY institution_id
        ORDER BY works DESC, institution_id LIMIT 10
    """).collect()]
    layout = {}
    for name, partition in (
        ("works_year", "publication_year"),
        ("works_year_bucket", "publication_year, bucket(16, work_id)"),
    ):
        table = f"{namespace}.{name}{suffix}"
        started = perf_counter()
        spark.sql(f"""CREATE TABLE {table} USING iceberg
            PARTITIONED BY ({partition}) TBLPROPERTIES (
                'format-version'='2', 'write.target-file-size-bytes'='134217728',
                'write.parquet.compression-codec'='zstd', 'write.parquet.row-group-size-bytes'='16777216',
                'write.distribution-mode'='hash', 'write.spark.fanout.enabled'='false')
            AS SELECT * FROM {namespace}.works""")
        files = spark.sql(f"""SELECT COUNT(*) AS files, SUM(file_size_in_bytes) AS bytes,
            COUNT_IF(partition.publication_year = {year}) AS year_candidate_files,
            SUM(CASE WHEN partition.publication_year = {year} THEN file_size_in_bytes ELSE 0 END)
                AS year_candidate_file_bytes,
            percentile_approx(file_size_in_bytes, array(0.1D, 0.5D, 0.9D)) AS file_size_p10_p50_p90
            FROM {table}.files WHERE content = 0""").first().asDict()
        layout[name] = {**files, "build_and_metadata_seconds": perf_counter() - started}
    return {"layout": layout, "skew_keys": skew_keys}


def measure(spark, case, repeat, year, layout_suffix):
    settings = {
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": str(case == "skew-on").lower(),
        "spark.sql.adaptive.forceOptimizeSkewedJoin": str(case == "skew-on").lower(),
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.coalescePartitions.enabled": "false",
        "spark.sql.adaptive.localShuffleReader.enabled": "false",
        # The hottest institution holds ~40% of work-institution edges, but on S the whole skew query
        # shuffles only ~10 MiB. AQE splits a partition only above this threshold and into chunks of the
        # advisory size (default 64 MiB), so both must sit below the hot partition for any split to occur.
        # Coalescing is disabled, so the advisory size affects nothing except skew splitting.
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "2097152",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "3",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "1048576",
    }
    for key, value in settings.items():
        spark.conf.set(key, value)

    if case.startswith("scan-"):
        table = ("works_year_bucket" if case.endswith("bucket") else "works_year") + layout_suffix
        frame = spark.sql(f"""
            SELECT work_id, COALESCE(cited_by_count, 0) AS citations
            FROM {table} WHERE publication_year = {year}""")
        value = "citations"
    elif case in {"skew-on", "skew-off"}:
        # Real institution-key skew. This isolates the dimension join from
        # the distinct-work aggregation and joins on work/topic in the main query.
        # MAX(work_id) makes the shuffle carry a payload column: with the key alone, the hot partition
        # (one repeated ID) compresses so well that byte-based AQE skew detection cannot see it.
        frame = spark.sql("""
            SELECT /*+ MERGE(a, i) */ i.institution_id, COUNT(*) AS affiliations, MAX(a.work_id) AS last_work
            FROM work_institutions a JOIN institutions i
              ON a.institution_id = i.institution_id
            GROUP BY i.institution_id""")
        value = "affiliations"
    elif case == "skew-salt":
        # Manual mitigation with AQE skew handling off: spread every institution key over
        # SALT_BUCKETS join partitions by a deterministic hash of work_id and replicate the small
        # dimension once per bucket. Each edge still matches exactly one row, so output equals skew-off.
        frame = spark.sql(f"""
            SELECT /*+ MERGE(a, i) */ i.institution_id, COUNT(*) AS affiliations, MAX(a.work_id) AS last_work
            FROM (SELECT institution_id, work_id, CAST(pmod(xxhash64(work_id), {SALT_BUCKETS}) AS INT) AS salt
                  FROM work_institutions) a
            JOIN (SELECT institution_id, salt FROM institutions
                  LATERAL VIEW explode(sequence(0, {SALT_BUCKETS - 1})) buckets AS salt) i
              ON a.institution_id = i.institution_id AND a.salt = i.salt
            GROUP BY i.institution_id""")
        value = "affiliations"
    else:
        table = {"join-year": "works_year" + layout_suffix,
                 "join-bucket": "works_year_bucket" + layout_suffix}.get(case, "works")
        frame = spark.sql(join_sql(table, "broadcast" if case == "broadcast" else "merge"))
        value = "publication_count"

    grouped = fingerprint(frame, value)
    group = f"openalex-{case}-{repeat}"
    context = spark.sparkContext
    group_properties = ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel")
    previous = {key: context.getLocalProperty(key) for key in group_properties}
    context.setJobGroup(group, group)
    try:
        started = perf_counter()
        result = grouped.collect()[0].asDict()
        elapsed = perf_counter() - started
        plan = grouped._jdf.queryExecution().executedPlan().toString()
    finally:
        for key, value in previous.items():
            context.setLocalProperty(key, value)
    print(f"OPENALEX_PLAN_BEGIN {group}", flush=True)
    print(plan, flush=True)
    print(f"OPENALEX_PLAN_END {group}", flush=True)
    return {"case": case, "repeat": repeat, "group": group, "seconds": elapsed,
            "signature": result, "settings": settings}


def benchmark(spark, args):
    cases = args.cases.split(",")
    results = []
    for repeat in range(1, args.repeats + 1):
        order = list(cases)
        random.Random(args.seed + repeat).shuffle(order)
        for case in order:
            results.append(measure(spark, case, repeat, args.year, args.layout_suffix))
    return {"results": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("publish", "layout", "benchmark"))
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--layout", action="store_true")
    parser.add_argument("--layout-suffix", default="")
    parser.add_argument("--cases", default="merge")
    parser.add_argument("--repeats", type=int, default=1)
    parser.add_argument("--seed", type=int, default=421)
    parser.add_argument("--year", type=int, default=2025)
    args = parser.parse_args()
    if args.layout_suffix and re.fullmatch(r"_[a-z][a-z0-9_]*", args.layout_suffix) is None:
        parser.error("--layout-suffix must start with an underscore followed by a lowercase identifier")
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        if args.mode == "publish":
            spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {args.namespace}")
        elif args.cases == "fault":
            print("OPENALEX_FAULT_UI_READY", flush=True)
        spark.catalog.setCurrentCatalog("lake")
        spark.catalog.setCurrentDatabase(args.namespace.split(".")[1])
        if args.mode == "publish":
            result = publish(spark, args)
        elif args.mode == "layout":
            result = prepare_layouts(spark, args.namespace, args.year, args.layout_suffix)
        else:
            result = benchmark(spark, args)
        result.update(spark_version=spark.version, application_id=spark.sparkContext.applicationId)
        print("OPENALEX_SUITE=" + json.dumps(result, default=str, separators=(",", ":")), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
