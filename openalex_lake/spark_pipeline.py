"""Spark ETL shared by the suite driver: read a locked subset, build Silver, report quality, publish Iceberg."""

from pathlib import Path
from urllib.parse import unquote

from pyspark import StorageLevel
from pyspark.sql import functions as F

from openalex_lake.profile import ENTITY_ID, count_ratio
from openalex_lake.snapshot import ENTITIES, validate_local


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


def publish_tables(spark, tables, namespace):
    """Create each table once in a fresh Iceberg namespace and return its snapshot IDs."""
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
