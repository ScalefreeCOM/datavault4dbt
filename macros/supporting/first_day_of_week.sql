{%- macro first_day_of_week() %}

    {{ return(adapter.dispatch('first_day_of_week', 'datavault4dbt')()) }}

{%- endmacro -%}

{%- macro default__first_day_of_week() %}

    {%- set global_var = var('datavault4dbt.first_day_of_week', none) -%}

    {%- if global_var is mapping and target.type in global_var.keys()|map('lower') -%}

        {%- set first_day = global_var[target.type] -%}

    {%- elif global_var is not mapping and datavault4dbt.is_something(global_var) -%}

        {%- set first_day = global_var -%}

    {%- else -%}

        {#- Same defaults as the package's dbt_project.yml, which a root project does not inherit. -#}
        {%- set adapter_defaults = {"snowflake": 1, "exasol": 1, "postgres": 1, "databricks": 1, "fabricspark": 1,
                                    "redshift": 1, "bigquery": 2, "synapse": 2, "fabric": 2, "oracle": 2, "sqlserver": 2} -%}
        {%- set first_day = adapter_defaults.get(target.type, 1) -%}

        {%- if execute -%}
            {%- if global_var is mapping -%}
                {%- do exceptions.warn("Warning: Adapter '"~ target.type ~"' not found in 'first_day_of_week' variable. Defaulting to " ~ first_day ~ ".") -%}
            {%- else -%}
                {%- do exceptions.warn("Warning: The global variable 'first_day_of_week' is not set. Defaulting to " ~ first_day ~ " for adapter '" ~ target.type ~ "'.") -%}
            {%- endif -%}
        {%- endif -%}

    {%- endif -%}

    {{ return(first_day|int) }}

{%- endmacro -%}