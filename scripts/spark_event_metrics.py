"""Extract task-level metrics for one SQL execution from a Spark JSON event log."""

import argparse
from collections import Counter
import json
from math import ceil
from pathlib import Path
from statistics import median


def events(path):
    with path.open(encoding="utf-8") as source:
        for line in source:
            yield json.loads(line)


def grouped_execution_ids(path):
    groups = {}
    for event in events(path):
        if event["Event"] != "SparkListenerJobStart":
            continue
        properties = event.get("Properties") or {}
        group = properties.get("spark.jobGroup.id", "")
        execution = properties.get("spark.sql.execution.id")
        if group.startswith("openalex-") and execution is not None:
            groups.setdefault(group, set()).add(int(execution))
    return groups


def sql_metrics(path, execution):
    start = end = None
    stages = set()
    jobs = set()
    for event in events(path):
        kind = event["Event"].rsplit(".", 1)[-1]
        if event.get("executionId") == execution:
            if kind == "SparkListenerSQLExecutionStart":
                start = event["time"]
            elif kind == "SparkListenerSQLExecutionEnd":
                end = event["time"]
        if kind == "SparkListenerJobStart":
            properties = event.get("Properties") or {}
            if properties.get("spark.sql.execution.id") == str(execution):
                jobs.add(event["Job ID"])
                stages.update(event["Stage IDs"])

    if start is None or end is None or end < start or not jobs:
        raise ValueError(f"Could not find the complete SQL execution {execution}")

    counters = Counter()
    durations = []
    executors = set()
    executed_stages = set()
    for event in events(path):
        if event["Event"] != "SparkListenerTaskEnd" or event["Stage ID"] not in stages:
            continue
        task = event["Task Info"]
        if not start <= task["Finish Time"] <= end:
            continue
        metrics = event.get("Task Metrics") or {}
        reads = metrics.get("Shuffle Read Metrics") or {}
        writes = metrics.get("Shuffle Write Metrics") or {}
        counters["input_bytes"] += (metrics.get("Input Metrics") or {}).get("Bytes Read", 0)
        counters["shuffle_read_bytes"] += reads.get("Local Bytes Read", 0) + reads.get("Remote Bytes Read", 0)
        counters["shuffle_write_bytes"] += writes.get("Shuffle Bytes Written", 0)
        counters["disk_spill_bytes"] += metrics.get("Disk Bytes Spilled", 0)
        counters["memory_spill_bytes"] += metrics.get("Memory Bytes Spilled", 0)
        counters["executor_cpu_ns"] += metrics.get("Executor CPU Time", 0)
        counters["max_task_peak_execution_memory_bytes"] = max(
            counters["max_task_peak_execution_memory_bytes"], metrics.get("Peak Execution Memory", 0)
        )
        executors.add(task["Executor ID"])
        executed_stages.add((event["Stage ID"], event["Stage Attempt ID"]))
        if event["Task End Reason"]["Reason"] == "Success":
            durations.append(task["Finish Time"] - task["Launch Time"])
        else:
            counters["unsuccessful_task_attempts"] += 1

    durations.sort()
    return {
        "event_log": path.name,
        "sql_execution_id": execution,
        "sql_start_ms": start,
        "sql_end_ms": end,
        "sql_elapsed_seconds": (end - start) / 1000,
        "jobs": len(jobs),
        "executed_stage_attempts": len(executed_stages),
        "executor_ids": sorted(executors),
        "successful_tasks": len(durations),
        "unsuccessful_task_attempts": counters.pop("unsuccessful_task_attempts", 0),
        "successful_task_median_ms": median(durations) if durations else None,
        "successful_task_p95_ms": durations[ceil(len(durations) * 0.95) - 1] if durations else None,
        "successful_task_max_ms": max(durations, default=None),
        **counters,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("event_log", type=Path)
    parser.add_argument("execution_id", type=int)
    parser.add_argument("--output", type=Path)
    options = parser.parse_args()
    body = json.dumps(sql_metrics(options.event_log, options.execution_id), indent=2) + "\n"
    if options.output:
        options.output.write_text(body, encoding="utf-8")
    print(body, end="")


if __name__ == "__main__":
    main()
