"""Local Debezium integration and a repeatable booking lifecycle drill."""

import hashlib
import json
import os
import time
import uuid
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen

import duckdb
from confluent_kafka import Consumer
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql

from atlas.batch import ROOT, publish
from atlas.config import settings
from atlas.stream import database

CONNECT = "http://127.0.0.1:18083/connectors/atlas-bookings"
TABLES = ["atlas.ops.bookings", "atlas.ops.outbox_events"]


def configure(db):
    password = hashlib.sha256(
        ("atlas-cdc-" + os.environ["ATLAS_PASSWORD"]).encode()
    ).hexdigest()
    with db.transaction():
        db.execute(Path("sql/operations.sql").read_text())
        if not db.execute(
            "SELECT 1 FROM pg_roles WHERE rolname='atlas_cdc'"
        ).fetchone():
            db.execute(
                sql.SQL("CREATE ROLE atlas_cdc LOGIN REPLICATION PASSWORD {}").format(
                    sql.Literal(password)
                )
            )
        db.execute("GRANT USAGE ON SCHEMA ops TO atlas_cdc")
        db.execute("GRANT SELECT ON ops.bookings,ops.outbox_events TO atlas_cdc")
    admin = AdminClient({"bootstrap.servers": settings.broker})
    existing = admin.list_topics(timeout=10).topics
    for name in TABLES:
        if name not in existing:
            admin.create_topics([NewTopic(name, 1, 1)])[name].result(timeout=20)
    config = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "database.hostname": "db",
        "database.port": "5432",
        "database.dbname": "atlas",
        "database.user": "atlas_cdc",
        "database.password": password,
        "plugin.name": "pgoutput",
        "slot.name": "atlas_ops",
        "publication.name": "atlas_ops",
        "publication.autocreate.mode": "disabled",
        "topic.prefix": "atlas",
        "table.include.list": "ops.bookings,ops.outbox_events",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter.schemas.enable": "false",
    }
    request = Request(
        CONNECT + "/config",
        data=json.dumps(config).encode(),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    for _ in range(45):
        try:
            with urlopen(request, timeout=8):
                break
        except (URLError, ConnectionError, TimeoutError):
            time.sleep(2)
    else:
        raise TimeoutError("Kafka Connect unavailable")
    for _ in range(45):
        try:
            with urlopen(CONNECT + "/status", timeout=10) as response:
                status = json.load(response)
        except (URLError, ConnectionError, TimeoutError):
            time.sleep(1)
            continue
        states = [row["state"] for row in status["tasks"]]
        if "FAILED" in states:
            raise RuntimeError("Debezium task failed. Inspect Connect logs")
        if states == ["RUNNING"]:
            return
        time.sleep(1)
    raise TimeoutError("Connector did not start")


def mirror(warehouse, message):
    raw = message.value()
    change = json.loads(raw) if raw else {}
    row = change.get("after") or change.get("before") or json.loads(message.key())
    key = row.get("booking_id", row["id"])
    op = change.get("op", "tombstone")
    warehouse.execute(
        "INSERT INTO history VALUES (?,?,?,?,?) ON CONFLICT DO NOTHING",
        [message.topic(), message.offset(), key, op, raw.decode() if raw else None],
    )
    return key, op, row


def drill():
    customer, booking = uuid.uuid4(), uuid.uuid4()
    ROOT.mkdir(exist_ok=True, parents=True)
    with database() as db, duckdb.connect(str(ROOT / "changes.duckdb")) as warehouse:
        configure(db)
        warehouse.execute(
            "CREATE TABLE IF NOT EXISTS history(topic VARCHAR,position BIGINT,booking UUID,op VARCHAR,envelope JSON,PRIMARY KEY(topic,position))"
        )
        warehouse.execute("""CREATE OR REPLACE VIEW active_bookings AS SELECT booking,envelope->'after' AS state FROM
          (FROM history WHERE topic='atlas.ops.bookings' AND op!='tombstone' QUALIFY row_number() OVER(PARTITION BY booking ORDER BY position DESC)=1)
          WHERE op!='d'""")
        with db.transaction():
            db.execute("INSERT INTO ops.customers(id) VALUES(%s)", (customer,))
            db.execute(
                "INSERT INTO ops.bookings(id,customer_id,zone_id,status) VALUES(%s,%s,42,'requested')",
                (booking, customer),
            )
        c = Consumer(
            {
                "bootstrap.servers": settings.broker,
                "group.id": "atlas.cdc.mirror",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        records = []
        outbox = []
        try:
            c.subscribe(TABLES)
            deadline = time.monotonic() + settings.timeout_s
            while time.monotonic() < deadline:
                msg = c.poll(1)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                key, op, row = mirror(warehouse, msg)
                c.commit(message=msg, asynchronous=False)
                if str(key) != str(booking):
                    continue
                if msg.topic() == TABLES[0]:
                    records.append(op)
                    if op in ("c", "r"):
                        db.execute(
                            "UPDATE ops.bookings SET status='cancelled' WHERE id=%s",
                            (booking,),
                        )
                    if op == "u":
                        if row["status"] != "cancelled":
                            raise ValueError("Unexpected booking status")
                        db.execute("DELETE FROM ops.bookings WHERE id=%s", (booking,))
                else:
                    outbox.append(row["operation"])
                if len(records) >= 4 and len(outbox) >= 3:
                    break
        finally:
            c.close()
        if records not in (
            ["r", "u", "d", "tombstone"],
            ["c", "u", "d", "tombstone"],
        ) or outbox != ["INSERT", "UPDATE", "DELETE"]:
            raise RuntimeError((records, outbox))
        if (
            warehouse.execute(
                "FROM active_bookings WHERE booking=?", [booking]
            ).fetchall()
            or db.execute(
                "SELECT id FROM ops.bookings WHERE id=%s", (booking,)
            ).fetchall()
        ):
            raise RuntimeError("Deleted booking still present")
        lag = db.execute(
            "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),confirmed_flush_lsn) FROM pg_replication_slots WHERE slot_name='atlas_ops'"
        ).fetchone()
        report = {
            "booking": str(booking),
            "changes": records,
            "outbox": outbox,
            "slot_lag_bytes": int(lag[0]),
        }
        publish(ROOT / "cdc.json", report)
        print(report)


if __name__ == "__main__":
    drill()
