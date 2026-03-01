with source as (
    select * from {{ source('soap_lake_raw', 'raw_events') }}
),

renamed as (
    select
        event_id,
        session_id,
        user_id,
        -- Extracting a simple date for analytical partitions
        toDate(timestamp) as event_date,
        timestamp as event_timestamp,
        event_type,
        platform,
        traffic_source,
        item_id,
        coalesce(quantity, 0) as quantity,
        coalesce(price, 0.0) as price,
        coalesce(total_value, 0.0) as total_value,
        -- Creating a flag to distinguish bots or distinct user cohorts just in case
        case when user_id is null then true else false end as is_anonymous
    from source
)

select * from renamed
