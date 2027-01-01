SET 'execution.target' = 'local';
SET 'execution.checkpointing.storage' = 'filesystem';
SET 'execution.checkpointing.dir' = 'file:///tmp/atlas-checkpoints';
SET 'state.checkpoints.dir' = 'file:///tmp/atlas-checkpoints';
SET 'restart-strategy.type' = 'fixed-delay';
SET 'restart-strategy.fixed-delay.attempts' = '2';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '15 s';
SET 'table.dml-sync' = 'true';
SET 'table.local-time-zone' = 'UTC';

CREATE TABLE arrivals (
  event_id STRING,
  event_time BIGINT,
  payload ROW<zone_id INT>,
  schema_version INT,
  correlation_id STRING,
  event_ts AS TO_TIMESTAMP_LTZ(event_time * 1000, 3),
  WATERMARK FOR event_ts AS event_ts - INTERVAL '30' MINUTE
) WITH (
  'connector'='kafka',
  'topic'='atlas.trips.raw.v1.{run}',
  'properties.bootstrap.servers'='kafka:9092',
  'properties.group.id'='atlas.flink.{run}',
  'scan.startup.mode'='earliest-offset',
  'scan.bounded.mode'='latest-offset',
  'format'='json'
);

CREATE TABLE corrected (
  zone_id INT,
  window_s BIGINT,
  pickups BIGINT,
  PRIMARY KEY (zone_id,window_s) NOT ENFORCED
) WITH (
  'connector'='upsert-kafka',
  'topic'='{destination}',
  'properties.bootstrap.servers'='kafka:9092',
  'key.format'='json',
  'value.format'='json'
);

-- Keep historical buckets open for the entire replay, even behind the watermark.
INSERT INTO corrected
SELECT payload.zone_id, event_time - MOD(event_time,900), COUNT(DISTINCT event_id)
FROM arrivals
WHERE schema_version=1 AND correlation_id='{run}' AND payload.zone_id BETWEEN 1 AND 263
GROUP BY payload.zone_id, event_time - MOD(event_time,900);
