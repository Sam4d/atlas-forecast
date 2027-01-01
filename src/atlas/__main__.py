"""Repository CLI. Heavy engines are only imported by their own commands."""

import argparse
import json
import os
import subprocess
import sys
from dataclasses import asdict
from pathlib import Path

from atlas.config import settings


def main():
    parser = argparse.ArgumentParser(prog="atlas")
    cmd = parser.add_subparsers(required=True, dest="action")
    for action in (
        "validate",
        "doctor",
        "status",
        "init",
        "replay",
        "forecast",
        "benchmark",
        "test",
    ):
        cmd.add_parser(action)
    dataset = cmd.add_parser("dataset").add_subparsers(required=True, dest="operation")
    dataset.add_parser("list")
    reg = dataset.add_parser("register")
    reg.add_argument("name")
    reg.add_argument("file", type=Path)
    reg.add_argument("--owner", required=True)
    ingest = cmd.add_parser("ingest")
    ingest.add_argument("name", nargs="?", default="yellow")
    ingest.add_argument("--start", default=settings.month)
    ingest.add_argument("--end")
    ingest.add_argument("--refresh", action="store_true")
    cmd.add_parser("month", help=argparse.SUPPRESS).add_argument(
        "--refresh", action="store_true"
    )
    args = parser.parse_args()
    root = Path(settings.root)
    if args.action == "init":
        root.mkdir(parents=True, exist_ok=True)
    elif args.action == "validate":
        print(json.dumps(asdict(settings)))
    elif args.action == "doctor":
        import importlib.util

        for module in (
            "pyarrow",
            "duckdb",
            "lightgbm",
            "psycopg",
            "confluent_kafka",
            "pyiceberg",
            "pyspark",
        ):
            print(module, "installed" if importlib.util.find_spec(module) else "absent")
    elif args.action == "status":
        for manifest in sorted(root.glob("*/*/manifest.json")):
            record = json.loads(manifest.read_text())
            print(manifest.parent, record["snapshot"], record["accepted"])
    elif args.action == "dataset":
        from atlas.ingestion import register

        if args.operation == "register":
            if args.name == "yellow":
                parser.error("yellow is reserved for the TLC connector")
            print(json.dumps(register(args.name, args.file, args.owner)))
        else:
            print("yellow")
            for path in sorted((root / "registry").glob("*.json")):
                print(path.stem)
    elif args.action == "ingest":
        from atlas.ingestion import ingest_registered, months

        if args.name != "yellow":
            ingest_registered(args.name)
        else:
            for month in months(args.start, args.end or args.start):
                subprocess.run(
                    [sys.executable, "-m", "atlas", "month"]
                    + (["--refresh"] if args.refresh else []),
                    env={**os.environ, "ATLAS_MONTH": month},
                    check=True,
                )
    elif args.action == "month":
        from atlas.ingestion import monthly

        monthly(args.refresh)
    else:
        subprocess.run(
            ["make", {"benchmark": "compare"}.get(args.action, args.action)], check=True
        )


if __name__ == "__main__":
    main()
