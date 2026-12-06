
{{ config(materialized='incremental', unique_key='listing_id', incremental_strategy='delete+insert') }}

select
    li.listing_id,
    li.location_id,
    li.property_id,
    li.agent_id,
    ag.broker_id,
    li.year_month,
    li.listed_date,
    li.bedrooms,
    li.bathrooms,
    li.area_value,
    li.price_egp,
    li.price_period,
    p.offering_type,
    li.price_egp / fx.usd_egp as price_usd,
    case
        when p.offering_type = 'sale'
         and li.area_value > 0
        then li.price_egp / li.area_value
    end as sale_price_per_sqm_egp,
    case
        when p.offering_type = 'rent'
         and li.price_period = 'monthly'
         and li.area_value > 0
        then li.price_egp / li.area_value
    end as monthly_rent_per_sqm_egp,
    fx.usd_egp,
    inf.urban_annual_pct,
    inf.urban_mom_pct,
    inf.national_annual_pct,
    inf.core_annual_pct,
    li._silver_processed_at
from {{ source('silver', 'listing') }} li
left join {{ source('silver', 'property') }} p on li.property_id = p.property_id
left join {{ source('silver', 'agent') }} ag on li.agent_id = ag.agent_id
left join {{ source('silver', 'usd_egp_monthly') }} fx on li.year_month = fx.year_month
left join {{ source('silver', 'egypt_inflation_monthly') }} inf on li.year_month = inf.year_month
{% if is_incremental() %}
where li._silver_processed_at > (
    select coalesce(max(_silver_processed_at), '-infinity'::timestamp) from {{ this }}
)
{% endif %}