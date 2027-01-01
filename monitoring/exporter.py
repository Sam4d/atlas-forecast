"""Expose actual broker lag and PostgreSQL counters for recent experiments."""

import os
from http.server import BaseHTTPRequestHandler, HTTPServer

import psycopg
from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec

admin = AdminClient({"bootstrap.servers": "kafka:9092"})


def collect():
    with psycopg.connect(
        host="db",
        user="atlas",
        password=os.environ["ATLAS_PASSWORD"],
        connect_timeout=3,
    ) as db:
        runs = db.execute(
            "SELECT run,deliveries,duplicates,late,rejected FROM stream_runs ORDER BY updated_at DESC LIMIT 8"
        ).fetchall()
    for run, *counts in runs:
        name = "atlas.trips.raw.v1." + run
        group = name + ".sink"
        tp = TopicPartition(name, 0)
        end = admin.list_offsets({tp: OffsetSpec.latest()})[tp].result(timeout=3).offset
        request = ConsumerGroupTopicPartitions(group, [tp])
        offset = (
            admin.list_consumer_group_offsets([request])[group]
            .result(timeout=3)
            .topic_partitions[0]
        )
        if offset.error:
            raise RuntimeError(offset.error)
        for key, value in zip(
            ("deliveries", "duplicates", "late", "rejected", "lag"),
            [*counts, end - max(0, offset.offset)],
        ):
            yield f'atlas_{key}{{run="{run}"}} {value}\n'


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/metrics":
            return self.send_error(404)
        try:
            body = "".join(collect()).encode()
        except (psycopg.Error, RuntimeError, TimeoutError, KafkaException) as exc:
            self.log_error("%s", type(exc).__name__)
            return self.send_error(503)
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        self.wfile.write(body)


HTTPServer(("", 9100), Handler).serve_forever()
