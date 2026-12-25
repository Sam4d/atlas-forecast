"""First query and three warm trials, including collection into Python."""

import json
import resource
import statistics
import sys
import time
from pathlib import Path

import pyarrow.parquet as pq

from atlas.batch import publish
from atlas.jobs.lake import SQL, prepare, relation


def benchmark(name, root):
    jvm = None
    if name == "spark":
        import os

        from atlas.jobs.java import java_home

        os.environ["JAVA_HOME"] = str(java_home())
        from pyspark.sql import SparkSession

        engine = (
            SparkSession.builder.master("local[2]")
            .appName("atlas")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
            .config("spark.driver.memory", "1g")
            .getOrCreate()
        )
        jvm = engine.sparkContext._gateway.proc.pid
        engine.read.parquet(str(root / "compact")).createOrReplaceTempView("trips")
        version = engine.version

        def query():
            return engine.sql(SQL).collect()
    else:
        import duckdb

        from atlas.jobs.lake import connect

        engine = connect()
        version = duckdb.__version__
        engine.execute(f"CREATE VIEW trips AS FROM {relation(root)}")

        def query():
            return engine.execute(SQL).fetchall()

    expected = list(
        zip(*pq.ParquetFile(root / "truth.parquet").read().to_pydict().values())
    )
    times = []
    try:
        for _ in range(4):
            start = time.perf_counter()
            rows = query()
            times.append(time.perf_counter() - start)
            if rows != expected:
                raise ValueError("Sorted results differ. Refusing comparison.")
            del rows
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        jvm_peak = None
        if jvm:
            jvm_peak = int(
                Path(f"/proc/{jvm}/status").read_text().split("VmHWM:")[1].split()[0]
            )
        return {
            "engine": name,
            "version": version,
            "first_s": times[0],
            "warm_s": times[1:],
            "median_s": statistics.median(times[1:]),
            "python_peak_kib": peak,
            "jvm_peak_kib": jvm_peak,
            "bytes_scanned": None,
            "groups": len(expected),
            "pickups": sum(row[2] for row in expected),
            "snapshot": root.name,
        }
    finally:
        engine.stop() if jvm else engine.close()


if __name__ == "__main__":
    root = prepare()
    name = sys.argv[1]
    report = benchmark(name, root)
    publish(root / f"{name}.json", report)
    print(json.dumps(report, indent=2))
    if name == "spark":
        duck = json.loads((root / "duckdb.json").read_text())
        print(
            "Faster warm median",
            min((duck, report), key=lambda x: x["median_s"])["engine"],
        )
