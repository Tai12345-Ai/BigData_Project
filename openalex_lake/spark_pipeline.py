"""Build project Silver tables and the reference Gold query from a locked subset."""

import argparse
from contextlib import redirect_stdout
from hashlib import sha256
from io import StringIO
import json
from pathlib import Path
import re
from time import perf_counter
from urllib.parse import unquote

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

from openalex_lake.profile import ENTITY_ID, count_ratio
from openalex_lake.snapshot import ENTITIES, HASH, Selection, json_bytes, validate_local


SCHEMAS = {
    "works": """
        id STRING, publication_year INT, type STRING, cited_by_count BIGINT,
        primary_topic STRUCT<id: STRING>,
        topics ARRAY<STRUCT<id: STRING>>,
        open_access STRUCT<is_oa: BOOLEAN, oa_status: STRING>,
        authorships ARRAY<STRUCT<author: STRUCT<id: STRING>,
            institutions: ARRAY<STRUCT<id: STRING>>>>
    """,
    "institutions": "id STRING, display_name STRING, country_code STRING, type STRING",
    "topics": """
        id STRING, display_name STRING, subfield STRUCT<id: STRING>,
        field STRUCT<id: STRING>, domain STRUCT<id: STRING>
    """,
}
PRIMARY_KEYS = {"works": "work_id", "institutions": "institution_id", "topics": "topic_id"}
GOLD = "gold_topic_country"


def canonical_id(column, prefix):
    value = F.regexp_extract(F.col(column), r"\A" + ENTITY_ID.pattern + r"\z", 1)
    return F.when(value.startswith(prefix), value)


def load_inputs(spark, selection, source_root):
    local_root = None if source_root.startswith("s3a://") else Path(source_root).resolve()
    if local_root is not None:
        for shard in selection.shards:
            validate_local(shard, shard.raw_path(local_root, selection.release))

    raw = {}
    for entity in ENTITIES:
        shards = [shard for shard in selection.shards if shard.entity == entity]
        keys = {shard.raw_key(selection.release): shard.records for shard in shards}
        root_uri = local_root.as_uri() if local_root is not None else source_root.rstrip("/")
        paths = [f"{root_uri}/{key}" for key in keys]
        source = (
            spark.read.schema(SCHEMAS[entity]).option("mode", "FAILFAST")
            .option("recursiveFileLookup", "true").json(paths)
            .withColumn("_source_file", F.input_file_name()).persist(StorageLevel.DISK_ONLY)
        )
        counts = source.groupBy("_source_file").count().collect()
        observed = {
            "/".join(unquote(row["_source_file"]).split("/")[-5:]): row["count"]
            for row in counts
        }
        if len(counts) != len(keys) or observed != keys:
            raise ValueError(f"Spark record counts differ from the lock for {entity}")
        raw[entity] = source.drop("_source_file")
    return raw


def make_silver(raw):
    works_nested = raw["works"].select(
        canonical_id("id", "W").alias("work_id"),
        F.when(F.col("publication_year") > 0, F.col("publication_year")).alias("publication_year"),
        F.col("type").alias("work_type"),
        canonical_id("primary_topic.id", "T").alias("primary_topic_id"),
        F.when(F.col("cited_by_count") >= 0, F.col("cited_by_count")).alias("cited_by_count"),
        F.col("open_access.is_oa").alias("is_oa"),
        F.col("open_access.oa_status").alias("oa_status"),
        F.col("primary_topic.id").alias("primary_topic_source_id"),
        "topics",
        "authorships",
    )
    affiliates = (
        works_nested.select("work_id", F.explode("authorships").alias("authorship"))
        .select(
            "work_id", canonical_id("authorship.author.id", "A").alias("author_id"),
            F.explode("authorship.institutions").alias("institution"),
        )
        .select("work_id", "author_id", canonical_id("institution.id", "I").alias("institution_id"))
        .where(F.col("institution_id").isNotNull())
    )
    topic_source_ids = F.concat(
        F.coalesce(F.col("topics.id"), F.array().cast("array<string>")),
        F.array("primary_topic_source_id"),
    )
    work_topics = (
        works_nested.select("work_id", "primary_topic_id", F.explode(topic_source_ids).alias("tag"))
        .select("work_id", "primary_topic_id", canonical_id("tag", "T").alias("topic_id"))
        .where(F.col("topic_id").isNotNull())
        .select("work_id", "topic_id", F.col("topic_id").eqNullSafe(F.col("primary_topic_id")).alias("is_primary"))
        .dropDuplicates(["work_id", "topic_id"])
    )
    return {
        "works": works_nested.drop("topics", "authorships", "primary_topic_source_id"),
        "institutions": raw["institutions"].select(
            canonical_id("id", "I").alias("institution_id"),
            "display_name", "country_code", F.col("type").alias("institution_type"),
        ),
        "topics": raw["topics"].select(
            canonical_id("id", "T").alias("topic_id"),
            "display_name", F.col("subfield.id").alias("subfield_id"),
            F.col("field.id").alias("field_id"), F.col("domain.id").alias("domain_id"),
        ),
        "work_topics": work_topics,
        "work_institutions": affiliates.select("work_id", "institution_id").distinct(),
        "work_author_institutions": affiliates.where(F.col("author_id").isNotNull()).distinct(),
    }


def quality_report(tables, selection):
    row_counts = {}
    totals = selection.totals()
    for name, frame in tables.items():
        key = PRIMARY_KEYS.get(name)
        if key is None:
            row_counts[name] = frame.count()
            continue
        check = frame.agg(
            F.count("*").alias("rows"), F.count(key).alias("non_null"),
            F.count_distinct(key).alias("unique"),
        ).first()
        if any(value != totals[name]["records"] for value in check):
            raise ValueError(f"Invalid or duplicate {key} at locked {name} grain: {check.asDict()}")
        row_counts[name] = check["rows"]

    works = tables["works"]
    primary = works.where(F.col("primary_topic_id").isNotNull())
    primary_count = primary.count()
    resolved_primary = primary.join(
        tables["topics"].select(F.col("topic_id").alias("primary_topic_id")),
        "primary_topic_id", "left_semi",
    )
    affiliations = tables["work_institutions"]
    resolved_affiliations = affiliations.join(tables["institutions"], "institution_id", "left_semi")
    return {
        "table_rows": row_counts,
        "works_missing_year": works.where(F.col("publication_year").isNull()).count(),
        "works_missing_oa": works.where(F.col("is_oa").isNull()).count(),
        "works_missing_citation_count": works.where(F.col("cited_by_count").isNull()).count(),
        "works_with_primary_topic": primary_count,
        "primary_topic_resolution": count_ratio(resolved_primary.count(), primary_count),
        "work_institution_resolution": count_ratio(
            resolved_affiliations.count(), row_counts["work_institutions"]
        ),
        "works_with_institution": affiliations.select("work_id").distinct().count(),
        "works_with_resolved_institution_and_topic": resolved_primary.join(
            resolved_affiliations.select("work_id"), "work_id", "left_semi"
        ).count(),
    }


def save_explain(frame, path):
    output = StringIO()
    with redirect_stdout(output):
        frame.explain(mode="formatted")
    path.write_text(output.getvalue(), encoding="utf-8")


def publish_tables(spark, tables, run_dir, namespace):
    if namespace is None:
        for name, frame in tables.items():
            frame.write.mode("errorifexists").parquet(str(run_dir / "tables" / name))
        return {}

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    existing = [name for name in tables if spark.catalog.tableExists(f"{namespace}.{name}")]
    if existing:
        raise ValueError(f"Choose a fresh output namespace. Tables already present: {existing}")
    snapshots = {}
    for name, frame in tables.items():
        identifier = f"{namespace}.{name}"
        frame.writeTo(identifier).using("iceberg").tableProperty("format-version", "2").create()
        row = spark.table(f"{identifier}.snapshots").orderBy(F.desc("committed_at")).first()
        snapshots[name] = row["snapshot_id"] if row else None
    return snapshots


def run_pipeline(spark, selection, options):
    raw = load_inputs(spark, selection, options.source_root)
    tables = make_silver(raw)
    for name, frame in tables.items():
        frame.persist(StorageLevel.DISK_ONLY)
        frame.createOrReplaceTempView(name)

    quality = quality_report(tables, selection)
    query = options.join_sql.read_text(encoding="utf-8")
    result = spark.sql(query)
    save_explain(result, options.run_dir / "join.initial.txt")
    join_metrics = {}
    if selection.profile == "smoke":
        started = perf_counter()
        rows = sorted(tuple(row) for row in result.collect())
        join_metrics = {
            "groups": len(rows),
            "work_country_counts": sum(row[-1] for row in rows),
            "output_sha256": sha256(json.dumps(rows, separators=(",", ":")).encode()).hexdigest(),
            "collect_seconds": round(perf_counter() - started, 3),
        }
        if options.expect_join_sha256 and join_metrics["output_sha256"] != options.expect_join_sha256:
            raise ValueError(f"Gold result did not match the expected digest: {join_metrics['output_sha256']}")
        (options.run_dir / "join.rows.json").write_bytes(json_bytes(rows))
        save_explain(result, options.run_dir / "join.executed.txt")

    snapshots = publish_tables(spark, {**tables, GOLD: result}, options.run_dir, options.iceberg_namespace)
    report = {
        "release": selection.release,
        "selection_sha256": sha256(selection.to_bytes()).hexdigest(),
        "spark_version": spark.version,
        "master": spark.sparkContext.master,
        "spark_application_id": spark.sparkContext.applicationId,
        "quality": quality,
        "join": join_metrics,
        "iceberg_snapshot_ids": snapshots,
    }
    (options.run_dir / "metrics.json").write_bytes(json_bytes(report))
    if options.iceberg_namespace and selection.profile == "smoke":
        print("OPENALEX_EXECUTED_PLAN")
        print((options.run_dir / "join.executed.txt").read_text(encoding="utf-8"))
        print("OPENALEX_END_PLAN")
    print("OPENALEX_METRICS=" + json.dumps(report, separators=(",", ":")))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--plan", type=Path, required=True, help="Locked OpenAlex selection")
    parser.add_argument("--source-root", default="data/openalex", help="Local directory or s3a://bucket/prefix")
    parser.add_argument("--run-dir", type=Path, required=True, help="Fresh driver directory for run artifacts")
    parser.add_argument("--join-sql", type=Path, default=Path("sql/topic_country_join.sql"))
    parser.add_argument("--expect-join-sha256", help="Check the Spark smoke result against its reference")
    parser.add_argument("--iceberg-namespace", help="Write to an Iceberg catalog namespace, e.g. lake.pilot")
    options = parser.parse_args()

    selection = Selection.load(options.plan)
    if not selection.locked:
        parser.error("--plan must include every shard checksum")
    if options.iceberg_namespace and re.fullmatch(
        r"[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*", options.iceberg_namespace
    ) is None:
        parser.error("--iceberg-namespace must be a catalog and a namespace")
    if options.expect_join_sha256 and (
        selection.profile != "smoke" or not HASH.fullmatch(options.expect_join_sha256)
    ):
        parser.error("--expect-join-sha256 requires a smoke selection and a SHA-256 digest")

    options.run_dir = options.run_dir.resolve()
    options.run_dir.mkdir(parents=True, exist_ok=False)
    spark = SparkSession.builder.appName("OpenAlex Scientific Knowledge Lake").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run_pipeline(spark, selection, options)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
