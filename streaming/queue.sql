-- A source row is unique within the snapshot's file hash namespace.
-- Compute the high-water mark in arrival order, never from a future batch.
WITH ranked AS (
    SELECT row_number AS id, zone_id, pickup_s, available_s,
           row_number() OVER (ORDER BY available_s,row_number) AS seq,
           max(pickup_s) OVER (ORDER BY available_s,row_number
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS high
    FROM trips WHERE pickup_month='{month}'
)
SELECT seq,id,zone_id,pickup_s - pickup_s%900 AS window_s,
       available_s, pickup_s < high-{lateness} AS late
FROM ranked ORDER BY seq
