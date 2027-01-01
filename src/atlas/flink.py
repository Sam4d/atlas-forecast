"""Run a bounded Flink job on a completed Kafka drill and compare every output key."""

import argparse
import json
import shutil
import subprocess
import time
import uuid
from pathlib import Path
from urllib.request import urlopen

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from atlas.batch import ROOT, digest, publish
from atlas.config import settings
from atlas.jobs.lake import connect
from atlas.stream import topic

JAR = "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar"
SHA = "1086f3eee73d727e234860fcd03adafc0d76f2fc70a25d39c36427693fff749d"


def run_job(run):
    topic(run)
    folder = ROOT / "stream" / run
    incident = json.loads((folder / "incident.json").read_text())
    if digest(folder / "source.parquet") != incident["source_sha256"]:
        raise ValueError("Source mismatch")
    jar = (ROOT / "flink/kafka.jar").resolve()
    jar.parent.mkdir(exist_ok=True)
    if not jar.exists():
        with urlopen(JAR, timeout=90) as response, jar.open("wb") as out:
            shutil.copyfileobj(response, out)
    if digest(jar) != SHA:
        raise ValueError("Kafka SQL connector digest mismatch")
    destination = "atlas.flink.counts." + uuid.uuid4().hex
    admin = AdminClient({"bootstrap.servers": settings.broker})
    admin.create_topics([NewTopic(destination, 1, 1)])[destination].result(timeout=15)
    sql = (folder / "counts.sql").resolve()
    sql.write_text(
        Path("flink/counts.sql").read_text().format(run=run, destination=destination)
    )
    start = time.monotonic()
    with (folder / "flink.log").open("w") as log:
        subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--network",
                "atlas-local_default",
                "--memory",
                "2g",
                "--cpus",
                "2",
                "-v",
                f"{jar}:/opt/flink/lib/kafka.jar:ro",
                "-v",
                f"{sql}:/tmp/counts.sql:ro",
                "flink:1.20.2-scala_2.12-java17",
                "/opt/flink/bin/sql-client.sh",
                "-f",
                "/tmp/counts.sql",
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
            check=True,
            timeout=600,
        )
    elapsed = time.monotonic() - start
    client = Consumer(
        {
            "bootstrap.servers": settings.broker,
            "group.id": destination,
            "enable.auto.commit": False,
        }
    )
    actual = {}
    try:
        part = TopicPartition(destination, 0, 0)
        _, end = client.get_watermark_offsets(part, timeout=10)
        if not end:
            raise ValueError(f"No output, inspect {folder}/flink.log")
        client.assign([part])
        while True:
            message = client.poll(10)
            if message is None or message.error():
                raise RuntimeError("Could not read Flink output")
            key = json.loads(message.key())
            pair = key["zone_id"], key["window_s"]
            if message.value() is None:
                actual.pop(pair, None)
            else:
                actual[pair] = json.loads(message.value())["pickups"]
            if message.offset() + 1 == end:
                break
    finally:
        client.close()
    with connect() as db:
        expected = {
            (z, w): n
            for z, w, n in db.execute(
                "SELECT zone_id,pickup_s-pickup_s%900 AS w,count(*) FROM read_parquet(?) GROUP BY ALL",
                [str(folder / "source.parquet")],
            ).fetchall()
        }
    if actual != expected:
        raise ValueError("Corrected counts differ from batch")
    result = {
        "run": run,
        "groups": len(actual),
        "events": sum(actual.values()),
        "elapsed_s": elapsed,
        "updates": end,
        "different_rows": 0,
    }
    publish(folder / "flink.json", result)
    print(result)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("run")
    run_job(parser.parse_args().run)
