with facts as (
  select zone_id,window_s,pickups from {{ ref('fact_zone_demand') }}
  where source_month='{{ env_var("ATLAS_MONTH") }}'
), truth as (from read_parquet('{{ env_var("ATLAS_TRUTH") }}'))
(from facts except all from truth) union all (from truth except all from facts)
