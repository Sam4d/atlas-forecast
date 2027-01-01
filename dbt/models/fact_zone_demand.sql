{{ config(materialized='incremental', incremental_strategy='delete+insert', unique_key='source_month') }}
select '{{ env_var("ATLAS_MONTH") }}' as source_month,
       '{{ env_var("ATLAS_SNAPSHOT") }}' as snapshot,
       zone_id, epoch(window_utc)::bigint as window_s,
       count(*) as pickups, sum(fare_cents) as booked_fare_cents
from {{ ref('stg_trips') }}
group by 1,2,3,4
