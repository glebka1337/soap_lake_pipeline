{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by=['event_date', 'event_type']
) }}

with events as (
    select * from {{ ref('stg_events') }}
)

select
    event_date,
    event_type,
    platform,
    traffic_source,
    count(distinct session_id) as total_sessions,
    count(*) as total_events
from events
group by 
    event_date,
    event_type,
    platform,
    traffic_source
