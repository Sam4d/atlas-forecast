-- The stream_runs row is locked by the caller. Order matters for the watermark.
WITH ordered AS (
 SELECT *, max(pickup_s) OVER (ORDER BY position) AS batch_high FROM incoming
), fresh AS (
 INSERT INTO stream_events
 SELECT %(run)s,event_id,zone_id,pickup_s,available_s,
 pickup_s < greatest(batch_high,%(high)s::bigint) - %(lateness)s
 FROM ordered ORDER BY position
 ON CONFLICT DO NOTHING RETURNING *
), aggregate_updates AS (
 INSERT INTO stream_counts
 SELECT run,zone_id,pickup_s-pickup_s%%900,count(*) FROM fresh
 GROUP BY 1,2,3
 ON CONFLICT(run,zone_id,window_s) DO UPDATE SET pickups=stream_counts.pickups+excluded.pickups
)
UPDATE stream_runs SET high_s=greatest(high_s,(SELECT max(pickup_s) FROM fresh)),
 deliveries=deliveries+%(size)s, duplicates=duplicates+(SELECT count(*) FROM incoming)-(SELECT count(*) FROM fresh),
 rejected=rejected+%(rejects)s, late=late+(SELECT count(*) FROM fresh WHERE late),
 next_offset=greatest(next_offset,%(end)s), updated_at=now() WHERE run=%(run)s
