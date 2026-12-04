"""Command line entry point for planning, downloading and profiling the pilot."""

import argparse
from dataclasses import replace
from http.client import HTTPException
from pathlib import Path

from .profile import profile_smoke
from .snapshot import DEFAULT_SEED, Selection, download_selection, fetch_manifest, json_bytes, select_shards, write_immutable


def parser():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--root", type=Path, default=Path("data/openalex"), help="Local raw/manifest root")
    commands = cli.add_subparsers(dest="command", required=True)

    plan = commands.add_parser("plan", help="Select shards from the combined OpenAlex manifest")
    plan.add_argument("--profile", choices=("smoke", "benchmark"), default="smoke")
    plan.add_argument("--works-budget-gb", type=int, help="Works compressed byte budget in decimal GB")
    plan.add_argument("--seed", default=DEFAULT_SEED)
    plan.add_argument("--release", help="Fail if the source has a different release date")
    plan.add_argument("--source-manifest", type=Path, help="Read a previously saved upstream manifest")
    plan.add_argument("--output", type=Path, required=True)

    fetch = commands.add_parser("fetch", help="Download or verify selected gzip shards")
    fetch.add_argument("--plan", type=Path, required=True)
    fetch.add_argument("--lock", type=Path, help="Output locked plan, required when input has no checksums")
    fetch.add_argument("--workers", type=int, choices=range(1, 17), default=6)

    profile = commands.add_parser("profile", help="Verify row counts and assess local smoke join coverage")
    profile.add_argument("--plan", type=Path, required=True, help="Locked plan with SHA-256 for every shard")
    profile.add_argument("--output", type=Path, required=True)
    return cli


def main():
    cli = parser()
    args = cli.parse_args()
    try:
        if args.command == "plan":
            manifest = args.source_manifest.read_bytes() if args.source_manifest else fetch_manifest()
            budget = args.works_budget_gb * 10**9 if args.works_budget_gb is not None else None
            selection = select_shards(manifest, args.profile, args.seed, budget)
            if args.release is not None and args.release != selection.release:
                raise ValueError(f"Expected release {args.release}, found {selection.release}")
            write_immutable(args.root / "upstream" / f"{selection.release}.json", manifest)
            write_immutable(args.output, selection.to_bytes())
            print(f"Selected {len(selection.shards)} shards from {selection.release}: {args.output}")
            print(json_bytes(selection.totals()).decode().rstrip())
        elif args.command == "fetch":
            selection = Selection.load(args.plan)
            if not selection.locked and args.lock is None:
                raise ValueError("Pass --lock to save checksums for the selected shards")
            if args.lock and args.lock.is_file():
                lock = Selection.load(args.lock)
                unlocked = replace(lock, shards=tuple(replace(shard, sha256=None) for shard in lock.shards))
                if not lock.locked or selection not in (lock, unlocked):
                    raise ValueError("Existing lock belongs to a different selection")
                selection = lock
            locked = download_selection(selection, args.root, args.workers)
            if args.lock:
                write_immutable(args.lock, locked.to_bytes())
            print(f"Verified {len(locked.shards)} shards for release {locked.release}")
        else:
            selection = Selection.load(args.plan)
            report = profile_smoke(selection, args.root)
            write_immutable(args.output, json_bytes(report))
            print(f"Profile saved to {args.output}")
            print(f"Works joined to both dimensions: {report['works_joined_to_both_dimensions']}")
    except (OSError, HTTPException, KeyError, TypeError, ValueError) as error:
        cli.exit(1, f"OpenAlex: {error}\n")


if __name__ == "__main__":
    main()
