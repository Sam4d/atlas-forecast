CREATE TABLE IF NOT EXISTS stream_runs (
 run text PRIMARY KEY, high_s bigint, deliveries bigint NOT NULL DEFAULT 0,
 duplicates bigint NOT NULL DEFAULT 0, rejected bigint NOT NULL DEFAULT 0,
 late bigint NOT NULL DEFAULT 0, next_offset bigint NOT NULL DEFAULT 0,
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS stream_events (
 run text REFERENCES stream_runs, event_id text, zone_id smallint NOT NULL CHECK (zone_id BETWEEN 1 AND 263),
 pickup_s bigint NOT NULL, available_s bigint NOT NULL CHECK (available_s >= pickup_s),
 late boolean NOT NULL, PRIMARY KEY (run,event_id)
);
CREATE TABLE IF NOT EXISTS stream_counts (
 run text REFERENCES stream_runs, zone_id smallint, window_s bigint, pickups bigint NOT NULL,
 PRIMARY KEY(run,zone_id,window_s)
);
CREATE TABLE IF NOT EXISTS stream_dlq (
 run text REFERENCES stream_runs, position bigint, reason text NOT NULL, raw bytea,
 PRIMARY KEY(run,position)
);
