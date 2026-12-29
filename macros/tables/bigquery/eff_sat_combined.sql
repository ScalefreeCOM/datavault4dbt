{%- macro default__eff_sat_combined(source_models, tracked_hashkey, src_ldts, src_rsrc, is_active_alias, inactive_when, lookback_days) -%}

{%- set hk        = datavault4dbt.escape_column_names(tracked_hashkey) -%}
{%- set ldts      = datavault4dbt.escape_column_names(src_ldts) -%}
{%- set rsrc      = datavault4dbt.escape_column_names(src_rsrc) -%}
{%- set is_active = datavault4dbt.escape_column_names(is_active_alias) -%}
{%- set is_active_datatype = var('datavault4dbt.is_active_datatype', 'Bool') -%}

{%- set timestamp_format = datavault4dbt.timestamp_format() -%}
{%- set beginning_of_all_times = datavault4dbt.string_to_timestamp(timestamp_format, datavault4dbt.beginning_of_all_times()) -%}
{%- set end_of_all_times = datavault4dbt.string_to_timestamp(timestamp_format, datavault4dbt.end_of_all_times()) -%}

{#
    The high water mark is queried upfront and used as a literal value, to allow partition pruning in the sources.
    The high water mark is moved back by lookback_days, to catch sources that are loaded late.
#}
{%- set ns = namespace(hwm_ldts=none, use_subquery_hwm=false) -%}
{%- if execute and is_incremental() -%}
    {%- if this is none -%}
        {{ exceptions.raise_compiler_error("datavault4dbt: `this` is not available. If this is a unit test on an incremental model, add the model itself as a `given` input so dbt can populate `this`.") }}
    {%- elif this is string -%}
        {%- set ns.use_subquery_hwm = true -%}
    {%- else -%}
        {%- set hwm_query -%}
            SELECT COALESCE(TIMESTAMP_SUB(MAX({{ ldts }}), INTERVAL {{ lookback_days }} DAY), {{ beginning_of_all_times }})
            FROM {{ this }}
            WHERE {{ ldts }} > {{ beginning_of_all_times }}
                AND {{ ldts }} < {{ end_of_all_times }}
        {%- endset -%}
        {%- set ns.hwm_ldts = run_query(hwm_query).columns[0].values()[0] -%}
    {%- endif -%}
{%- endif -%}

{{ datavault4dbt.prepend_generated_by() }}

WITH


{#
    Incremental runs: only hashkeys with new rows in any source are processed, but their timeline is
    recalculated completely.

    BigQuery does not support the strategy delete+insert, so the result is merged by hashkey and load date.
    A merge can not remove rows. If a late source turns an existing row into one without a status change,
    the row stays in the target and gets the correct status. The timeline is always correct, but it can contain
    such redundant rows until the next full refresh.

    The comparison is >=, because another source can deliver the same ldts in a later run.
#}
{% if is_incremental() %}
{% if ns.use_subquery_hwm %}
high_water_mark AS (

    SELECT
        COALESCE(TIMESTAMP_SUB(MAX({{ ldts }}), INTERVAL {{ lookback_days }} DAY), {{ beginning_of_all_times }}) AS hwm_ldts
    FROM {{ this }}
    WHERE {{ ldts }} > {{ beginning_of_all_times }}
        AND {{ ldts }} < {{ end_of_all_times }}

),
{% endif %}

affected_hashkeys AS (
    {% for source_model in source_models %}
    SELECT {{ hk }}
    FROM {{ ref(source_model) }}
    {%- if ns.use_subquery_hwm %}
    WHERE {{ ldts }} >= (SELECT hwm_ldts FROM high_water_mark)
    {%- else %}
    WHERE {{ ldts }} >= '{{ ns.hwm_ldts }}'
    {%- endif %}
    {% if not loop.last %}
    UNION DISTINCT
    {% endif %}
    {%- endfor %}
),
{% endif %}

{# All source timelines below each other, is_active normalized to 1/0. #}
all_sources AS (
    {% for source_model in source_models %}
    SELECT
        {{ hk }},
        {{ ldts }},
        {{ rsrc }},
        {{ loop.index }} AS source_no,
        CASE WHEN {{ is_active }} = CAST(1 AS {{ is_active_datatype }}) THEN 1 ELSE 0 END AS active_int
    FROM {{ ref(source_model) }}
    {%- if is_incremental() %}
    WHERE {{ hk }} IN (SELECT {{ hk }} FROM affected_hashkeys)
    {%- endif %}
    {% if not loop.last %}
    UNION ALL
    {% endif %}
    {%- endfor %}
),

{#
    Per source: active_change is +1 when the hashkey becomes active, -1 when it becomes inactive, 0 without a change.
    known_change is 1 on the first row of the hashkey in that source, 0 afterwards.
#}
source_changes AS (

    SELECT
        {{ hk }},
        {{ ldts }},
        {{ rsrc }},
        source_no,
        active_int,
        active_int - COALESCE(LAG(active_int) OVER (PARTITION BY {{ hk }}, source_no ORDER BY {{ ldts }}), 0) AS active_change,
        CASE WHEN LAG(active_int) OVER (PARTITION BY {{ hk }}, source_no ORDER BY {{ ldts }}) IS NULL THEN 1 ELSE 0 END AS known_change
    FROM all_sources

),

{# Rank the rows of one load date, so that the row that explains the combined status delivers the rsrc. #}
ranked_changes AS (

    SELECT
        {{ hk }},
        {{ ldts }},
        {{ rsrc }},
        active_change,
        known_change,
        ROW_NUMBER() OVER (
            PARTITION BY {{ hk }}, {{ ldts }}
            ORDER BY active_int {{ 'DESC' if inactive_when == 'all' else 'ASC' }}, ABS(active_change) DESC, source_no
        ) AS rn
    FROM source_changes

),

{# One row per hashkey and load date, so simultaneous changes in several sources are netted. #}
changes_per_ldts AS (

    SELECT
        {{ hk }},
        {{ ldts }},
        MAX(CASE WHEN rn = 1 THEN {{ rsrc }} END) AS {{ rsrc }},
        SUM(active_change) AS active_change,
        SUM(known_change) AS known_change
    FROM ranked_changes
    GROUP BY {{ hk }}, {{ ldts }}

),

{# The running totals are the number of sources that have the hashkey active / know the hashkey at that point in time. #}
active_sources AS (

    SELECT
        {{ hk }},
        {{ ldts }},
        {{ rsrc }},
        SUM(active_change) OVER (
            PARTITION BY {{ hk }}
            ORDER BY {{ ldts }}
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS active_source_count,
        SUM(known_change) OVER (
            PARTITION BY {{ hk }}
            ORDER BY {{ ldts }}
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) AS known_source_count
    FROM changes_per_ldts

),

combined_status AS (

    SELECT
        {{ hk }},
        {{ ldts }},
        {{ rsrc }},
        CASE WHEN active_source_count {{ '> 0' if inactive_when == 'all' else '= known_source_count' }} THEN 1 ELSE 0 END AS active_int
    FROM active_sources

),

status_with_previous AS (

    SELECT
        {{ hk }},
        {{ ldts }},
        {{ rsrc }},
        active_int,
        LAG(active_int) OVER (PARTITION BY {{ hk }} ORDER BY {{ ldts }}) AS previous_active_int
    FROM combined_status

)
{%- if is_incremental() %},

{# Load dates that are already in the target. They are returned in any case, to correct outdated rows. #}
existing_rows AS (

    SELECT
        {{ hk }} AS existing_hashkey,
        {{ ldts }} AS existing_ldts
    FROM {{ this }}
    WHERE {{ hk }} IN (SELECT {{ hk }} FROM affected_hashkeys)

)
{%- endif %}

{# Keep the first row of every hashkey and all status changes. #}
SELECT
    {{ hk }},
    {{ ldts }},
    {{ rsrc }},
    CAST(active_int AS {{ is_active_datatype }}) AS {{ is_active }}
FROM status_with_previous
{%- if is_incremental() %}
LEFT JOIN existing_rows
    ON {{ hk }} = existing_hashkey
    AND {{ ldts }} = existing_ldts
{%- endif %}
WHERE previous_active_int IS NULL
    OR previous_active_int != active_int
    {%- if is_incremental() %}
    OR existing_hashkey IS NOT NULL
    {%- endif %}

{%- endmacro -%}
