{{ config(materialized='table') }}
select i::integer as zone_id from range(1,264) t(i)
