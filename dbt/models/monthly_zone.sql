select source_month, zone_id, sum(pickups) as pickups,
       sum(booked_fare_cents) / 100.0 as booked_fare_usd
from {{ ref('fact_zone_demand') }}
group by 1,2
