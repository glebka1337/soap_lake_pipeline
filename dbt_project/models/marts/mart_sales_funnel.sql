{{ config(
    materialized='table',
    engine='MergeTree()',
    order_by=['event_date']
) }}

with events as (
    select * from {{ ref('stg_events') }}
),

session_funnel as (
    select
        session_id,
        event_date,
        max(case when event_type = 'page_view' then 1 else 0 end) as has_viewed,
        max(case when event_type = 'add_to_cart' then 1 else 0 end) as has_added_to_cart,
        max(case when event_type = 'checkout' then 1 else 0 end) as has_started_checkout,
        max(case when event_type = 'purchase' then 1 else 0 end) as has_purchased,
        sum(case when event_type = 'purchase' then total_value else 0 end) as total_session_revenue
    from events
    group by session_id, event_date
)

select
    event_date,
    count(distinct session_id) as total_sessions,
    sum(has_viewed) as sessions_with_view,
    sum(has_added_to_cart) as sessions_with_cart_add,
    sum(has_started_checkout) as sessions_with_checkout,
    sum(has_purchased) as sessions_with_purchase,
    sum(total_session_revenue) as daily_revenue,
    
    -- Conversion Rates calculations
    if(sum(has_viewed) > 0, round(sum(has_added_to_cart) / sum(has_viewed) * 100, 2), 0) as view_to_cart_pct,
    if(sum(has_added_to_cart) > 0, round(sum(has_started_checkout) / sum(has_added_to_cart) * 100, 2), 0) as cart_to_checkout_pct,
    if(sum(has_started_checkout) > 0, round(sum(has_purchased) / sum(has_started_checkout) * 100, 2), 0) as checkout_to_purchase_pct,
    
    -- Overall Conversion
    if(sum(has_viewed) > 0, round(sum(has_purchased) / sum(has_viewed) * 100, 2), 0) as overall_conversion_pct
from session_funnel
group by event_date
