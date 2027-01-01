{{ config(materialized='ephemeral') }}
select event_id, zone_id, fare_cents, pickup_local,
       time_bucket(interval '15 minutes', pickup_utc) as window_utc
from read_parquet('{{ env_var("ATLAS_EVENTS") }}')
where strftime(pickup_local, '%Y-%m') = '{{ env_var("ATLAS_MONTH") }}'
