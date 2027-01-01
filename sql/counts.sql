-- UTC epoch seconds make the same left-closed bucket unambiguous in both engines.
SELECT zone_id, pickup_s - (pickup_s % 900) AS window_s, count(*) AS pickups
FROM trips
WHERE pickup_month = '{month}'
GROUP BY zone_id, pickup_s - (pickup_s % 900)
ORDER BY zone_id, window_s
