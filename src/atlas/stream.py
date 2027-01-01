"""One ordered Kafka partition per experiment. PostgreSQL is the durable sink."""

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from atlas.batch import ROOT, digest, publish
from atlas.config import settings
from atlas.contracts import decode, envelope
from atlas.jobs.lake import connect, prepare, relation

APPLY = Path("sql/apply.sql").read_text()
BATCH = min(settings.batch_size, 5000)


def database():
    dsn = os.getenv(settings.dsn_env)
    if dsn:
        return psycopg.connect(dsn, autocommit=True, connect_timeout=10)
    return psycopg.connect(
        host="127.0.0.1",
        port=15432,
        user="atlas",
        dbname="atlas",
        password=os.environ["ATLAS_PASSWORD"],
        autocommit=True,
        connect_timeout=10,
    )


def topic(run):
    if not re.fullmatch("[a-z0-9-]{1,64}", run):
        raise ValueError("Invalid run ID")
    return "atlas.trips.raw.v1." + run


def apply(db, run, messages, crash):
    with db.transaction():
        high, offset = db.execute(
            "SELECT high_s,next_offset FROM stream_runs WHERE run=%s FOR UPDATE", (run,)
        ).fetchone()
        if messages[0].offset() > offset:
            raise RuntimeError("Missing Kafka offsets, refusing to advance")
        invalid = []
        with db.cursor().copy("COPY incoming FROM STDIN") as copy:
            for m in messages:
                try:
                    row = decode(m.value(), run)
                except (KeyError, TypeError, ValueError, RecursionError) as exc:
                    invalid.append((run, m.offset(), type(exc).__name__, m.value()))
                else:
                    copy.write_row((m.offset(), *row))
        with db.cursor() as cur:
            if invalid:
                cur.executemany(
                    "INSERT INTO stream_dlq VALUES (%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                    invalid,
                )
            cur.execute(
                APPLY,
                {
                    "run": run,
                    "high": high,
                    "lateness": settings.lateness_s,
                    "size": len(messages),
                    "rejects": len(invalid),
                    "end": messages[-1].offset() + 1,
                },
            )
        if crash == "before-db":
            os.kill(os.getpid(), signal.SIGKILL)


def consume(run, stop, crash=None):
    name = topic(run)
    c = Consumer(
        {
            "bootstrap.servers": settings.broker,
            "group.id": name + ".sink",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "session.timeout.ms": 10000,
        }
    )
    try:
        c.subscribe([name])
        with database() as db:
            db.execute(
                "CREATE TEMP TABLE incoming(position bigint,event_id text,zone_id smallint,pickup_s bigint,available_s bigint) ON COMMIT DELETE ROWS"
            )
            last = time.monotonic()
            while True:
                messages = c.consume(BATCH, timeout=1)
                if not messages:
                    if stop and c.assignment():
                        saved = c.committed([TopicPartition(name, 0)], timeout=5)[
                            0
                        ].offset
                        if saved >= stop:
                            return
                    if stop and time.monotonic() - last > settings.timeout_s:
                        raise TimeoutError("No messages before deadline")
                    continue
                for m in messages:
                    if m.error():
                        raise RuntimeError(str(m.error()))
                apply(db, run, messages, crash)
                if crash == "after-db":
                    os.kill(os.getpid(), signal.SIGKILL)
                end = messages[-1].offset() + 1
                c.commit(offsets=[TopicPartition(name, 0, end)], asynchronous=False)
                if crash == "after-offset":
                    os.kill(os.getpid(), signal.SIGKILL)
                if stop and end >= stop:
                    break
                last = time.monotonic()
    finally:
        c.close()


def send(p, run, snapshot, rows, rate=0):
    errors = []

    def delivered(err, msg):
        if err and not errors:
            errors.append(str(err))

    started = time.monotonic()
    for i, row in enumerate(rows):
        payload = envelope(run, snapshot, row)
        if rate and i % 100 == 0:
            time.sleep(max(0, i / rate - (time.monotonic() - started)))
        deadline = time.monotonic() + settings.timeout_s
        while not errors:
            try:
                p.produce(
                    topic(run),
                    key=str(row[1]),
                    value=json.dumps(payload, separators=(",", ":")),
                    on_delivery=delivered,
                )
                break
            except BufferError:
                if time.monotonic() > deadline:
                    raise TimeoutError("Kafka queue full")
                p.poll(0.1)
        p.poll(0)
        if errors:
            raise RuntimeError(errors[0])
    if p.flush(settings.timeout_s) or errors:
        raise RuntimeError(errors or "Delivery deadline exceeded")


def reconcile(run, path):
    with database() as db, connect() as batch:
        batch.execute(
            "CREATE TABLE actual(zone_id INTEGER,window_s BIGINT,pickups BIGINT)"
        )
        with db.cursor(name="counts") as cur, db.transaction():
            cur.execute(
                "SELECT zone_id,window_s,pickups FROM stream_counts WHERE run=%s",
                (run,),
            )
            import pyarrow as pa

            while rows := cur.fetchmany(10000):
                block = pa.table(
                    dict(zip(["zone_id", "window_s", "pickups"], zip(*rows)))
                )
                batch.register("block", block)
                batch.execute("INSERT INTO actual FROM block")
        batch.execute(
            "CREATE TABLE expected AS SELECT zone_id,pickup_s-pickup_s%900 AS window_s,count(*) AS pickups FROM read_parquet(?) GROUP BY ALL",
            [str(path)],
        )
        delta = batch.execute(
            "SELECT count(*) FROM ((FROM actual EXCEPT ALL FROM expected) UNION ALL (FROM expected EXCEPT ALL FROM actual))"
        ).fetchone()[0]
        count = db.execute(
            "SELECT count(*) FROM stream_events WHERE run=%s", (run,)
        ).fetchone()[0]
        fields = ["deliveries", "duplicates", "late", "rejected", "next_offset"]
        result = dict(
            zip(
                fields,
                db.execute(
                    "SELECT deliveries,duplicates,late,rejected,next_offset FROM stream_runs WHERE run=%s",
                    (run,),
                ).fetchone(),
            )
        )
        if (
            delta
            or count != batch.execute("SELECT sum(pickups) FROM expected").fetchone()[0]
        ):
            raise ValueError(
                f"Reconciliation failed for {count} events and {delta} windows"
            )
        return dict(result, events=count, different_rows=delta)


def drill(n, crash, rate, fixture=False, overlap=False):
    import pyarrow.parquet as pq

    if n < 2 or rate < 0:
        raise ValueError("Need at least two records")
    run = uuid.uuid4().hex
    folder = ROOT / "stream" / run
    folder.mkdir(parents=True)
    path = folder / "source.parquet"
    if fixture:
        from atlas.batch import demo

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            manifest, _ = demo(root)
            snapshot = manifest["snapshot"]
            events = (
                root
                / "yellow_fixture"
                / manifest["partition"]
                / snapshot
                / "events.parquet"
            )
            with connect() as db:
                db.execute(
                    "COPY (SELECT row_number,zone_id,epoch(pickup_utc)::BIGINT pickup_s,epoch(available_utc)::BIGINT available_s FROM read_parquet(?) ORDER BY available_s,row_number LIMIT ?) TO ? (FORMAT PARQUET)",
                    [str(events), n, str(path)],
                )
    else:
        root = prepare()
        snapshot = root.name
        with connect() as db:
            db.execute(f"""COPY (SELECT row_number,zone_id,pickup_s,available_s
              FROM {relation(root)} WHERE pickup_month='{settings.month}' ORDER BY available_s,row_number LIMIT {n})
              TO '{path}' (FORMAT PARQUET)""")

    def forecasts():
        return {str(p): digest(p) for p in root.glob("forecast-*/*") if p.is_file()}

    before = forecasts()
    if pq.read_metadata(path).num_rows != n:
        raise ValueError("Not enough source rows")
    with database() as db:
        db.execute(Path("sql/sink.sql").read_text())
        db.execute("INSERT INTO stream_runs(run) VALUES (%s)", (run,))
    name = topic(run)
    admin = AdminClient({"bootstrap.servers": settings.broker})
    admin.create_topics([NewTopic(name, 1, 1)])[name].result(timeout=30)
    p = Producer(
        {
            "bootstrap.servers": settings.broker,
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "lz4",
            "linger.ms": 10,
            "delivery.timeout.ms": settings.timeout_s * 1000,
        }
    )

    def rows():
        for chunk in pq.ParquetFile(path).iter_batches(BATCH):
            yield from zip(*chunk.to_pydict().values())

    import itertools

    source = rows()
    split = min(BATCH, n // 2)
    start = time.monotonic()
    print("Run", run, flush=True)
    send(p, run, snapshot, itertools.islice(source, split), rate)
    command = [sys.executable, "-m", "atlas.stream", "consume", run, "--stop", str(n)]
    killed = subprocess.run(
        command + ["--crash", crash], timeout=settings.timeout_s, check=False
    )
    if killed.returncode != -signal.SIGKILL:
        raise RuntimeError("Crash injection failed")
    with database() as db:
        committed = db.execute(
            "SELECT next_offset FROM stream_runs WHERE run=%s", (run,)
        ).fetchone()[0]
    # Optional live recovery keeps the producer active while the new member joins.
    if not overlap:
        send(p, run, snapshot, source, rate)
    restart = time.monotonic()
    with subprocess.Popen(command) as worker:
        try:
            if overlap:
                send(p, run, snapshot, source, rate)
            if worker.wait(timeout=max(settings.timeout_s, n // 500)):
                raise RuntimeError("Restarted consumer failed")
        finally:
            if worker.poll() is None:
                worker.kill()
    seconds = time.monotonic() - restart
    from confluent_kafka import ConsumerGroupTopicPartitions

    group = name + ".sink"
    request = ConsumerGroupTopicPartitions(group, [TopicPartition(name, 0)])
    final = (
        admin.list_consumer_group_offsets([request])[group]
        .result(timeout=10)
        .topic_partitions[0]
    )
    if final.error or final.offset != n:
        raise RuntimeError("Kafka offset did not reach the end")
    report = reconcile(run, path)
    report["kafka_offset"] = final.offset
    if (
        (crash != "before-db" and committed == 0)
        or report["next_offset"] != n
        or report["duplicates"] != (committed if crash == "after-db" else 0)
        or before != forecasts()
    ):
        raise ValueError("Recovery invariant failed")
    report.update(
        run=run,
        snapshot=snapshot,
        source_sha256=digest(path),
        crash=crash,
        overlapping_production=overlap,
        recovery_s=seconds,
        elapsed_s=time.monotonic() - start,
        forecast_files=len(before),
        completed_utc=datetime.now(UTC).isoformat(),
    )
    publish(folder / "incident.json", report)
    print(json.dumps(report, indent=2))
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(required=True, dest="action")
    for action in ("drill", "consume", "reconcile"):
        sub = commands.add_parser(action)
        if action != "drill":
            sub.add_argument("run")
        if action == "consume":
            sub.add_argument("--stop", type=int, default=0)
        if action == "drill":
            sub.add_argument("--events", type=int, default=10000)
            sub.add_argument("--fixture", action="store_true")
            sub.add_argument("--overlap", action="store_true")
            sub.add_argument("--rate", type=int, default=0)
        sub.add_argument(
            "--crash",
            choices=["before-db", "after-db", "after-offset"],
            default="after-db" if action == "drill" else None,
        )
    args = parser.parse_args()
    if args.action == "drill":
        drill(args.events, args.crash, args.rate, args.fixture, args.overlap)
    elif args.action == "consume":
        consume(args.run, args.stop, args.crash)
    else:
        topic(args.run)
        print(reconcile(args.run, ROOT / "stream" / args.run / "source.parquet"))
