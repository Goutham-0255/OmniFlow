{% snapshot snap_customers %}

{{
    config(
      target_schema='snapshots',
      unique_key='customer_id',
      strategy='timestamp',
      updated_at='updated_at'
    )
}}

SELECT
    customer_id,
    email,
    city,
    state,
    plan_tier,
    created_at,
    updated_at
FROM {{ source('raw', 'customers') }}

{% endsnapshot %}
