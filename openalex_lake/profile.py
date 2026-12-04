"""Reconcile the small pilot with its source lock and assess join coverage."""

from collections import Counter
import gzip
from hashlib import sha256
import json
import re

from .snapshot import ENTITIES, validate_local


ENTITY_ID = re.compile(r"(?:https://openalex\.org/)?([WITA][0-9]+)")


def canonical_id(value, prefix):
    match = ENTITY_ID.fullmatch(value) if isinstance(value, str) else None
    if match and match[1].startswith(prefix):
        return match[1]
    return None


def scan_entity(selection, root, entity, prefix):
    seen = set()
    for shard in selection.shards:
        if shard.entity != entity:
            continue
        path = shard.raw_path(root, selection.release)
        validate_local(shard, path)
        count = 0
        with gzip.open(path, "rt", encoding="utf-8") as data:
            for count, line in enumerate(data, 1):
                row = json.loads(line)
                entity_id = canonical_id(row.get("id"), prefix) if isinstance(row, dict) else None
                if entity_id is None or entity_id in seen:
                    raise ValueError(f"Invalid or duplicate {entity} ID at {path}:{count}")
                seen.add(entity_id)
                yield entity_id, row
        if count != shard.records:
            raise ValueError(f"Manifest has {shard.records} records, found {count} in {path}")


def count_ratio(matched, total):
    return {"matched": matched, "total": total, "fraction": matched / total if total else None}


def profile_smoke(selection, root):
    if not selection.locked or selection.profile != "smoke":
        raise ValueError("The local profile requires a locked smoke selection")

    institutions = {
        entity_id: row.get("country_code")
        for entity_id, row in scan_entity(selection, root, "institutions", "I")
    }
    topics = {entity_id for entity_id, _ in scan_entity(selection, root, "topics", "T")}
    counts = Counter()
    years = Counter()
    country_works = Counter()
    citations = Counter({"0": 0, "1-9": 0, "10-99": 0, "100+": 0, "missing_or_invalid": 0})
    for _, row in scan_entity(selection, root, "works", "W"):
        counts["works"] += 1
        year = row.get("publication_year")
        if type(year) is int and year > 0:
            years[year] += 1
        topic = canonical_id((row.get("primary_topic") or {}).get("id"), "T")
        matched_topic = topic in topics
        counts["with_primary_topic"] += topic is not None
        counts["with_resolved_primary_topic"] += matched_topic

        affiliated = set()
        for authorship in row.get("authorships") or []:
            for institution in authorship.get("institutions") or []:
                institution_id = canonical_id(institution.get("id"), "I")
                if institution_id:
                    affiliated.add(institution_id)
        resolved = affiliated & institutions.keys()
        counts["with_institutions"] += bool(affiliated)
        counts["with_resolved_institutions"] += bool(resolved)
        counts["work_institution_edges"] += len(affiliated)
        counts["resolved_work_institution_edges"] += len(resolved)
        counts["with_both_dimensions"] += matched_topic and bool(resolved)
        countries = {institutions[key] for key in resolved if institutions[key]}
        country_works.update(countries)

        oa = (row.get("open_access") or {}).get("is_oa")
        counts["oa_known"] += type(oa) is bool
        counts["oa_true"] += oa is True
        citation_count = row.get("cited_by_count")
        if type(citation_count) is not int or citation_count < 0:
            citations["missing_or_invalid"] += 1
        elif citation_count == 0:
            citations["0"] += 1
        elif citation_count < 10:
            citations["1-9"] += 1
        elif citation_count < 100:
            citations["10-99"] += 1
        else:
            citations["100+"] += 1

    actual_counts = dict(zip(ENTITIES, (counts["works"], len(institutions), len(topics)), strict=True))
    totals = selection.totals()
    for entity, count in actual_counts.items():
        if totals[entity]["records"] != count:
            raise ValueError(f"Entity count does not reconcile: {entity}")
    return {
        "release": selection.release,
        "selection_sha256": sha256(selection.to_bytes()).hexdigest(),
        "scope": "Local smoke subset, selected for small Works shards",
        "entities": totals,
        "verified_distinct_ids": actual_counts,
        "works_with_primary_topic": counts["with_primary_topic"],
        "primary_topic_resolution": count_ratio(counts["with_resolved_primary_topic"], counts["with_primary_topic"]),
        "works_with_institutions": counts["with_institutions"],
        "works_with_resolved_institutions": counts["with_resolved_institutions"],
        "work_institution_resolution": count_ratio(
            counts["resolved_work_institution_edges"], counts["work_institution_edges"]
        ),
        "works_joined_to_both_dimensions": counts["with_both_dimensions"],
        "works_by_publication_year": {str(year): years[year] for year in sorted(years)},
        "works_missing_publication_year": counts["works"] - sum(years.values()),
        "works_by_resolved_institution_country": dict(sorted(country_works.items())),
        "open_access": count_ratio(counts["oa_true"], counts["oa_known"]),
        "citation_bins": dict(citations),
    }
