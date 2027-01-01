with actual as (
  select zone_id,pickups,round(booked_fare_usd*100) as cents from {{ ref('monthly_zone') }}
  where source_month='{{ env_var("ATLAS_MONTH") }}'
), expected as (
  select zone_id,count(*) as pickups,sum(fare_cents) as cents
  from {{ ref('stg_trips') }} group by zone_id
)
(from actual except all from expected) union all (from expected except all from actual)
